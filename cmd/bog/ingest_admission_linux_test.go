//go:build linux

package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"bog/internal/store"
)

type ingestAdmissionSocket struct {
	conn   net.Conn
	reader *bufio.Reader
}

func openIngestAdmissionSocket(t *testing.T, host string, size int) ingestAdmissionSocket {
	t.Helper()
	conn, err := (&net.Dialer{Timeout: 5 * time.Second}).DialContext(t.Context(), "tcp", host)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Errorf("close ingest socket: %v", err)
		}
	})
	if err := conn.SetDeadline(time.Now().Add(20 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := fmt.Fprintf(conn, "POST /ingest HTTP/1.1\r\nHost: %s\r\nContent-Length: %d\r\nExpect: 100-continue\r\nConnection: close\r\n\r\n", host, size); err != nil {
		t.Fatal(err)
	}
	return ingestAdmissionSocket{conn, bufio.NewReader(conn)}
}

func (s ingestAdmissionSocket) expect(code int, body string) error {
	resp, err := http.ReadResponse(s.reader, nil)
	if err != nil {
		return err
	}
	data, err := io.ReadAll(resp.Body)
	if err := errors.Join(err, resp.Body.Close()); err != nil {
		return err
	}
	if resp.StatusCode != code || string(data) != body {
		return fmt.Errorf("response %d %q, want %d %q", resp.StatusCode, data, code, body)
	}
	return nil
}

func TestStandaloneListenerAdmits32IngestWriters(t *testing.T) {
	t.Setenv("BOG_CAPACITY_CONTROL", "")
	binary := buildVolumeTestBinary(t)
	for _, mode := range []struct {
		name  string
		flags []string
	}{
		{name: "OCSF enabled"},
		{name: "OCSF disabled", flags: []string{"-ocsf=false"}},
	} {
		t.Run(mode.name, func(t *testing.T) {
			dir := privateDataDir(t)
			client, process := startMetricsServer(t, binary, dir, mode.flags...)
			client.waitReady(t, process)

			const writers = 32
			const receipt = "/admission-receipt"
			host := strings.TrimPrefix(client.base, "http://")
			filler := eventTestRow(60, "/bulk-"+strings.Repeat("x", 140))
			bulk := strings.Repeat(volumePayload(t, filler), 1000)
			var sockets [writers]ingestAdmissionSocket
			var bodies [writers]string
			var want []store.Row
			for i := range writers {
				row := eventTestRow(i, receipt)
				want = append(want, row)
				bodies[i] = volumePayload(t, row) + bulk
				if size := len(bodies[i]) + 1; size < 64<<10 || size > 256<<10 {
					t.Fatalf("batch size %d is outside the pooled buffer range", size)
				}
				sockets[i] = openIngestAdmissionSocket(t, host, len(bodies[i]))
				// The server only sends 100 when it starts reading the body.
				// Hold every body here so all 32 requests occupy admission.
				if err := sockets[i].expect(http.StatusContinue, ""); err != nil {
					t.Fatalf("writer %d: %v", i, err)
				}
			}
			extra := volumePayload(t, eventTestRow(writers, receipt))
			overload := openIngestAdmissionSocket(t, host, len(extra))
			if err := overload.expect(http.StatusServiceUnavailable, "busy\n"); err != nil {
				t.Fatalf("writer 33: %v", err)
			}

			var uploads sync.WaitGroup
			for i, socket := range sockets {
				uploads.Go(func() {
					if _, err := io.WriteString(socket.conn, bodies[i]); err != nil {
						t.Errorf("send writer %d: %v", i, err)
						return
					}
					if err := socket.expect(http.StatusNoContent, ""); err != nil {
						t.Errorf("receive writer %d: %v", i, err)
					}
				})
			}
			uploads.Wait()
			if t.Failed() {
				t.FailNow()
			}
			checkReceipts := func(client serviceClient) {
				t.Helper()
				path := metricsQueryBounds + "&contains=" + receipt + "&limit=64"
				body := client.expect(t, http.MethodGet, path, "", http.StatusOK)
				got, err := store.DecodeIngest(body)
				if err != nil || !slices.Equal(got, want) {
					t.Fatalf("query receipts: got %d rows, want %d, decode error %v", len(got), len(want), err)
				}
			}
			checkReceipts(client)
			if body := client.expect(t, http.MethodPost, "/ingest", extra, http.StatusNoContent); len(body) != 0 {
				t.Fatalf("retry response body: %q", body)
			}
			want = append(want, eventTestRow(writers, receipt))

			var exit *exec.ExitError
			if err := process.signalAndWait(t, syscall.SIGKILL, 5*time.Second); !errors.As(err, &exit) ||
				exit.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
				t.Fatalf("kill server: %v", err)
			}
			restarted, child := startMetricsServer(t, binary, dir, mode.flags...)
			restarted.waitReady(t, child)
			checkReceipts(restarted)
		})
	}
}

func TestStandaloneCheckpointCatchesUpDuringStalledRefill(t *testing.T) {
	t.Setenv("BOG_CAPACITY_CONTROL", "")
	binary := os.Getenv("BOG_BACKFILL_BINARY")
	if binary == "" {
		binary = buildVolumeTestBinary(t)
	}
	client, process := startMetricsServer(t, binary, privateDataDir(t), "-ocsf=true")
	client.waitReady(t, process)
	post := func(rows []store.Row) {
		t.Helper()
		if body := client.expect(t, http.MethodPost, "/ingest", string(encodeBackfillBatch(rows)), http.StatusNoContent); len(body) != 0 {
			t.Fatalf("nonempty ingest receipt %q", body)
		}
	}
	wait := func(rows uint64) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		if got := waitForCrashCheckpoint(t, ctx, client, process, rows); got != rows {
			t.Fatalf("checkpoint rows = %d, want %d", got, rows)
		}
	}
	const batchRows = 1000
	batch := make([]store.Row, batchRows)
	for i := range batch {
		batch[i], _ = backfillVisibilityRow(i, false)
	}
	post(batch)
	wait(batchRows)

	// The listener has admitted this request but cannot validate or commit
	// it until the client sends the body. Other writers can still get 204s.
	witness, _ := backfillVisibilityRow(2*batchRows, true)
	wire := encodeBackfillBatch([]store.Row{witness})
	held := openIngestAdmissionSocket(t, strings.TrimPrefix(client.base, "http://"), len(wire))
	requireCheckpointOK(t, held.expect(http.StatusContinue, ""))
	for i := range batch {
		batch[i], _ = backfillVisibilityRow(batchRows+i, i%2 != 0)
	}
	post(batch)
	wait(2 * batchRows)

	// Completing the delayed request after the cutover must append to the
	// new authority. A narrow raw query verifies exact row fidelity.
	if n, err := held.conn.Write(wire); err != nil || n != len(wire) {
		t.Fatalf("write delayed body: %d of %d bytes: %v", n, len(wire), err)
	}
	requireCheckpointOK(t, held.expect(http.StatusNoContent, ""))
	params := url.Values{
		"start": {witness.TS.Format(time.RFC3339Nano)},
		"end":   {witness.TS.Add(time.Microsecond).Format(time.RFC3339Nano)},
		"limit": {"2"},
	}
	body := client.expect(t, http.MethodGet, "/query?"+params.Encode(), "", http.StatusOK)
	rows, err := store.DecodeIngest(body)
	requireCheckpointOK(t, err)
	if len(rows) != 1 || !rows[0].TS.Equal(witness.TS) || rows[0].Line != witness.Line {
		t.Fatalf("query after cutover returned %+v, want %+v", rows, witness)
	}
}

func TestStandaloneListenerIngestByteHandoff(t *testing.T) {
	t.Setenv("BOG_CAPACITY_CONTROL", "")
	client, process := startMetricsServer(t, buildVolumeTestBinary(t), privateDataDir(t))
	client.waitReady(t, process)
	host := strings.TrimPrefix(client.base, "http://")

	// Two maximum bodies fit the byte budget. Hold both at 100 Continue
	// so the third has spare handler slots but cannot reserve its body.
	first := openIngestAdmissionSocket(t, host, store.MaxBatch)
	second := openIngestAdmissionSocket(t, host, store.MaxBatch)
	for _, socket := range []ingestAdmissionSocket{first, second} {
		if err := socket.expect(http.StatusContinue, ""); err != nil {
			t.Fatal(err)
		}
	}
	refused := openIngestAdmissionSocket(t, host, store.MaxBatch)
	if err := refused.expect(http.StatusServiceUnavailable, "busy\n"); err != nil {
		t.Fatalf("aggregate byte limit: %v", err)
	}

	write := func(socket ingestAdmissionSocket, row store.Row) {
		t.Helper()
		wire := volumePayload(t, row)
		if _, err := io.WriteString(socket.conn, strings.Repeat("\n", store.MaxBatch-len(wire))+wire); err != nil {
			t.Fatal(err)
		}
		if err := socket.expect(http.StatusNoContent, ""); err != nil {
			t.Fatal(err)
		}
	}
	third := openIngestAdmissionSocket(t, host, store.MaxBatch)
	const marker = "/admission-byte-handoff"
	want := []store.Row{eventTestRow(0, marker), eventTestRow(1, marker), eventTestRow(2, marker)}
	write(first, want[0])
	if err := third.expect(http.StatusContinue, ""); err != nil {
		t.Fatalf("reservation handoff: %v", err)
	}
	write(second, want[1])
	write(third, want[2])
	path := metricsQueryBounds + "&contains=" + marker + "&limit=3"
	got, err := store.DecodeIngest(client.expect(t, http.MethodGet, path, "", http.StatusOK))
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("query after byte handoff: got %v, want %v, decode error %v", got, want, err)
	}
}
