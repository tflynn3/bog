//go:build linux

package main

import (
	"bufio"
	"cmp"
	"io"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestMixedLoadVisibilityTrace correlates the standalone visibility probe's
// -trace and -v output. Collect this separately from the throughput run.
func TestMixedLoadVisibilityTrace(t *testing.T) {
	path := os.Getenv("BOG_MIXED_TRACE")
	if path == "" {
		t.Skip("set BOG_MIXED_TRACE to the standalone visibility probe trace")
	}
	log, err := os.ReadFile(os.Getenv("BOG_MIXED_TRACE_LOG"))
	if err != nil {
		t.Fatal(err)
	}

	cmd := exec.CommandContext(t.Context(), "go", "tool", "trace", "-d=parsed", path)
	cmd.Stderr = os.Stderr
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	var observation mixedVisibilityTrace
	readErr := observation.read(out)
	if readErr != nil {
		_ = cmd.Process.Kill()
	}
	if err := cmd.Wait(); err != nil || readErr != nil {
		t.Fatalf("read trace: %v (go tool trace: %v)", readErr, err)
	}

	counts := mixedVisibilityCounts.FindSubmatch(log)
	if len(counts) != 3 || observation.clientStop == "" || observation.serverStop == "" {
		t.Fatal("missing standalone visibility totals or terminal tail stages")
	}
	timely, _ := strconv.Atoi(string(counts[1]))
	rows, _ := strconv.Atoi(string(counts[2]))
	if timely > observation.received || observation.received > rows {
		t.Fatalf("inconsistent totals: %d timely, %d received, %d expected", timely, observation.received, rows)
	}
	t.Logf("tail: %d timely, %d late, %d missing\nclient stop %s after last receipt: %s\nserver stop %s after last receipt: %s",
		timely, observation.received-timely, rows-observation.received,
		time.Duration(observation.clientStopAt-observation.lastAck), observation.clientStop,
		time.Duration(observation.serverStopAt-observation.lastAck), observation.serverStop)
	t.Logf("durable head %d, %d published batch ranges, %d full receipts, %d matched ranges; WAL read %d bytes in %d windows, decoded %d bytes, compacted %d bytes; checkpoint decoded %d bytes",
		observation.head, len(observation.published), len(observation.acks), observation.matchedReceipts,
		observation.walRead, observation.walReads, observation.walDecoded, observation.walCompact, observation.checkpointDecoded)
	if len(observation.acks) != len(observation.published) || observation.matchedReceipts != len(observation.acks) || observation.head != observation.start+int64(rows) {
		t.Error("trace did not reconcile complete receipts with the durable batch ranges")
	}
	for _, route := range []string{"/query", "/events"} {
		matches := observation.search[route]
		var during, timely int
		var maxLag time.Duration
		for _, match := range matches {
			lag := time.Duration(match.fields["lag-ns"])
			maxLag = max(maxLag, lag)
			if lag <= time.Second {
				timely++
			}
			if ack, ok := observation.acks[match.fields["batch"]]; ok && ack+int64(lag) < observation.lastAck {
				during++
			}
		}
		t.Logf("%s: %d exact matches, %d timely, %d completed during intake, max lag %v", route, len(matches), timely, during, maxLag)
	}
	for _, stage := range []string{"backfill.first-missing-tail", "backfill.first-late-tail", "wal.live-overflow"} {
		if ordinal, ok := observation.targets[stage]; ok {
			t.Logf("%s ordinal %d", stage, ordinal)
			ack, steps := observation.timeline(ordinal)
			for _, step := range steps {
				if ack != 0 {
					t.Logf("  %s %s from receipt %v", step.stage, time.Duration(step.at-ack), step.fields)
				} else {
					t.Logf("  %s trace time %d ns %v", step.stage, step.at, step.fields)
				}
			}
		}
	}
}

var (
	mixedVisibilityCounts = regexp.MustCompile(`tail delivered (\d+) of (\d+) rows within one second`)
	mixedVisibilityLog    = regexp.MustCompile(`Time=(\d+) Task=(\d+) Category="([^"]+)" Message=("(?:\\.|[^"\\])*")`)
)

type mixedVisibilityStep struct {
	stage  string
	at     int64
	fields map[string]int64
}

type mixedVisibilityTrace struct {
	steps, published                                             []mixedVisibilityStep
	acks                                                         map[int64]int64
	search                                                       map[string][]mixedVisibilityStep
	targets                                                      map[string]int64
	start, head, lastAck                                         int64
	walRead, walReads, walDecoded, walCompact, checkpointDecoded int64
	received, matchedReceipts                                    int
	serverStop, clientStop                                       string
	serverStopAt, clientStopAt                                   int64
}

func (v *mixedVisibilityTrace) read(input io.Reader) error {
	v.acks = make(map[int64]int64)
	v.targets = make(map[string]int64)
	v.search = make(map[string][]mixedVisibilityStep)
	clients, requests := make(map[string]int64), make(map[string]int64)
	var flushStart, flushThrough int64
	scan := bufio.NewScanner(input)
	scan.Buffer(make([]byte, 8192), 1<<20)
	for scan.Scan() {
		log := mixedVisibilityLog.FindStringSubmatch(scan.Text())
		if log == nil {
			continue
		}
		stage, task := log[3], log[2]
		stamp, _ := strconv.ParseInt(log[1], 10, 64)
		message, err := strconv.Unquote(log[4])
		if err != nil {
			return err
		}
		f := make(map[string]int64)
		var peer, route string
		for token := range strings.FieldsSeq(message) {
			key, value, _ := strings.Cut(token, "=")
			switch key {
			case "peer":
				peer = value
			case "route":
				route = value
			default:
				if n, err := strconv.ParseInt(value, 10, 64); err == nil {
					f[key] = n
				}
			}
		}
		switch stage {
		case "backfill.client-ingest":
			clients[peer] = f["batch"]
		case "ingest.request":
			if batch, ok := clients[peer]; ok {
				requests[task] = batch
			}
		case "backfill.client-ack":
			v.acks[f["batch"]] = stamp - f["age-ns"]
			v.lastAck = max(v.lastAck, v.acks[f["batch"]])
		case "wal.committed":
			v.head = max(v.head, f["ordinal"])
		case "wal.live-published":
			if batch, ok := requests[task]; ok {
				f["batch"] = batch
			}
			v.published = append(v.published, mixedVisibilityStep{stage, stamp, f})
		case "backfill.client-search":
			v.search[route] = append(v.search[route], mixedVisibilityStep{stage, stamp, f})
		case "backfill.client-tail-stop":
			v.received, v.clientStop = int(f["received"]), message
			v.clientStopAt = stamp
			if v.received != 0 {
				f["from"], f["through"] = f["ordinal"], f["ordinal"]+1
				v.steps = append(v.steps, mixedVisibilityStep{"last complete client frame", stamp - f["frame-age-ns"], f})
			}
		case "tail.delivery-stop":
			v.serverStop, v.serverStopAt = message, stamp
		case "tail.start":
			v.start = f["ordinal"]
		case "tail.delivery-start":
			flushStart = v.start + f["flushed-rows"]
			flushThrough = flushStart
		case "wal.live-overflow", "backfill.first-late-tail", "backfill.first-missing-tail":
			ordinal := f["ordinal"]
			if stage == "wal.live-overflow" {
				ordinal = f["first-missed"]
			}
			if _, seen := v.targets[stage]; !seen {
				v.targets[stage] = ordinal
			}
			if stage == "backfill.first-late-tail" {
				f["from"], f["through"] = ordinal, ordinal+1
				stamp = v.acks[f["batch"]] + f["lag_ns"]
				v.steps = append(v.steps, mixedVisibilityStep{"complete late client frame", stamp, f})
			}
		case "tail.queued-range", "tail.replay-gap", "tail.replayed-range", "tail.replay-wal-staged",
			"tail.replay-wal-cache", "tail.replay-wal-bytes", "tail.replay-checkpoint-bytes",
			"tail.encoded", "tail.flush-progress", "backfill.client-tail":
			switch stage {
			case "tail.replay-wal-staged":
				v.walRead += f["read"]
				v.walReads++
			case "tail.replay-wal-cache", "tail.replay-wal-bytes":
				// The single-frame implementation logs reads with decode.
				if f["read"] != 0 {
					v.walRead += f["read"]
					v.walReads++
				}
				v.walDecoded += f["decoded"]
				v.walCompact += f["compact"]
				f["through"] = f["from"] + f["emitted"]
			case "tail.replay-checkpoint-bytes":
				v.checkpointDecoded += f["decoded"]
			case "tail.encoded":
				f["through"] = v.start + f["encoded-rows"]
				f["from"] = f["through"] - f["rows"]
			case "tail.flush-progress":
				f["from"], f["through"] = flushThrough, flushStart+f["rows"]
				flushThrough = f["through"]
			case "backfill.client-tail":
				f["from"], f["through"] = f["ordinal"], f["ordinal"]+1
				stamp -= f["age-ns"]
			}
			v.steps = append(v.steps, mixedVisibilityStep{stage, stamp, f})
		}
	}
	batches := make(map[int64]bool)
	next := v.start
	slices.SortFunc(v.published, func(a, b mixedVisibilityStep) int {
		return cmp.Compare(a.fields["from"], b.fields["from"])
	})
	for _, published := range v.published {
		f := published.fields
		batch, ok := f["batch"]
		if ack, acked := v.acks[batch]; ok && acked && !batches[batch] &&
			f["from"] == next && f["through"] > next && published.at <= ack {
			batches[batch] = true
			v.matchedReceipts++
		}
		next = f["through"]
	}
	return scan.Err()
}

func TestMixedLoadVisibilityJoinsReplayToCompleteReceipt(t *testing.T) {
	var trace mixedVisibilityTrace
	err := trace.read(strings.NewReader(`M=0 P=0 G=1 Log Time=10 Task=0 Category="tail.start" Message="ordinal=0"
M=0 P=0 G=1 Log Time=11 Task=0 Category="backfill.client-ingest" Message="peer=127.0.0.1:1010 batch=12 bytes=100"
M=0 P=0 G=1 Log Time=12 Task=4 Category="ingest.request" Message="peer=127.0.0.1:1010 content_length=100"
M=0 P=0 G=1 Log Time=20 Task=4 Category="wal.live-published" Message="from=0 through=2"
M=0 P=0 G=1 Log Time=21 Task=3 Category="tail.replay-gap" Message="from=0 through=2"
M=0 P=0 G=1 Log Time=24 Task=3 Category="tail.replay-wal-staged" Message="from=0 through=2 read=100 frames=1"
M=0 P=0 G=1 Log Time=30 Task=0 Category="backfill.client-ack" Message="batch=12 age-ns=2"
M=0 P=0 G=1 Log Time=31 Task=3 Category="tail.replay-wal-cache" Message="from=0 through=2 decoded=10 compact=40 emitted=2"
M=0 P=0 G=1 Log Time=32 Task=3 Category="tail.encoded" Message="encoded-rows=2 rows=2 wire=64"
M=0 P=0 G=1 Log Time=33 Task=3 Category="tail.delivery-start" Message="flushed-rows=0 rows=2 wire=64"
M=0 P=0 G=1 Log Time=34 Task=3 Category="tail.flush-progress" Message="rows=1 wire=32"
M=0 P=0 G=1 Log Time=35 Task=0 Category="backfill.client-tail" Message="batch=12 row=0 ordinal=0 last=false age-ns=0"
M=0 P=0 G=1 Log Time=40 Task=3 Category="tail.delivery-stop" Message="stage=transport flushed-rows=1 error=EOF"
M=0 P=0 G=1 Log Time=41 Task=0 Category="backfill.client-tail-stop" Message="reason=eof received=1 ordinal=0 batch=12 row=0 frame-age-ns=6 error=EOF"
M=0 P=0 G=1 Log Time=42 Task=0 Category="backfill.first-missing-tail" Message="ordinal=1"
`))
	if err != nil {
		t.Fatal(err)
	}
	ack, path := trace.timeline(trace.targets["backfill.first-missing-tail"])
	var stages []string
	for _, step := range path {
		stages = append(stages, step.stage)
	}
	want := []string{"wal.live-published", "tail.replay-gap", "tail.replay-wal-staged", "complete 204", "tail.replay-wal-cache", "tail.encoded"}
	if ack != 28 || !slices.Equal(stages, want) || trace.matchedReceipts != 1 || trace.received != 1 ||
		trace.walRead != 100 || trace.walDecoded != 10 || trace.walCompact != 40 {
		t.Fatalf("receipt at %d, stages %v, observation %+v", ack, stages, trace)
	}
}

func (v *mixedVisibilityTrace) timeline(ordinal int64) (int64, []mixedVisibilityStep) {
	var ack int64
	var path []mixedVisibilityStep
	for _, published := range v.published {
		fields := published.fields
		if fields["from"] <= ordinal && ordinal < fields["through"] {
			path = append(path, published)
			batch, ok := fields["batch"]
			if receipt, acked := v.acks[batch]; ok && acked {
				ack = receipt
				path = append(path, mixedVisibilityStep{"complete 204", ack, map[string]int64{"batch": batch}})
			}
			break
		}
	}
	for _, step := range v.steps {
		if step.fields["from"] <= ordinal && ordinal < step.fields["through"] {
			path = append(path, step)
		}
	}
	slices.SortStableFunc(path, func(a, b mixedVisibilityStep) int { return cmp.Compare(a.at, b.at) })
	return ack, path
}
