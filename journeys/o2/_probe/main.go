package main

import (
	"context"
	"crypto/sha256"
	"debug/buildinfo"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"syscall"
	"time"
)

type options struct {
	bog       string
	candidate string
	chromium  string
}

func parseOptions(args []string) (options, error) {
	var opts options
	flags := flag.NewFlagSet("O2 diagnostic", flag.ContinueOnError)
	flags.StringVar(&opts.bog, "bog", "", "path to a clean, VCS-stamped Linux Bog binary")
	flags.StringVar(&opts.candidate, "candidate", "", "full commit SHA for the Bog binary")
	flags.StringVar(&opts.chromium, "chromium", "chromium", "path or name of the Chromium executable")
	if err := flags.Parse(args); err != nil {
		return opts, err
	}
	if opts.bog == "" || flags.NArg() != 0 {
		return opts, errors.New("supply -bog PATH -candidate SHA [-chromium PATH]")
	}
	if _, err := hex.DecodeString(opts.candidate); err != nil || len(opts.candidate) != 40 || strings.ToLower(opts.candidate) != opts.candidate {
		return opts, errors.New("-candidate must be a full lowercase Git SHA-1")
	}
	return opts, nil
}

func main() {
	opts, err := parseOptions(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, actionLimit)
	defer cancel()
	if err := run(ctx, opts); err != nil {
		fmt.Fprintf(os.Stderr, "O2 diagnostic failed: %v\n", err)
		os.Exit(1)
	}
	fmt.Println("PASS bog/0.4/O2/J1 developer diagnostic")
}

// Run the private copy that was hashed and inspected, even if the caller
// later replaces the original path.
func pinBog(source, destination, candidate string) (string, error) {
	input, err := os.Open(source)
	if err != nil {
		return "", err
	}
	info, err := input.Stat()
	if err != nil {
		return "", errors.Join(err, input.Close())
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0111 == 0 {
		return "", errors.Join(errors.New("-bog must be a regular executable file"), input.Close())
	}
	output, err := os.OpenFile(destination, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0700)
	if err != nil {
		return "", errors.Join(err, input.Close())
	}
	digest := sha256.New()
	_, err = io.Copy(io.MultiWriter(output, digest), input)
	if err := errors.Join(err, input.Close(), output.Close()); err != nil {
		return "", err
	}
	build, err := buildinfo.ReadFile(destination)
	if err != nil {
		return "", fmt.Errorf("read Bog build info: %w", err)
	}
	if build.Path != "bog/cmd/bog" {
		return "", fmt.Errorf("expected bog/cmd/bog, got %q", build.Path)
	}
	settings := make(map[string]string, len(build.Settings))
	for _, setting := range build.Settings {
		settings[setting.Key] = setting.Value
	}
	for _, want := range []struct{ key, value string }{
		{"GOOS", "linux"}, {"GOARCH", runtime.GOARCH}, {"vcs", "git"},
		{"vcs.revision", candidate}, {"vcs.modified", "false"},
	} {
		if got := settings[want.key]; got != want.value {
			return "", fmt.Errorf("Bog build %s = %q, expected %q", want.key, got, want.value)
		}
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}

func run(ctx context.Context, opts options) (result error) {
	// Chromium creates a Unix socket below TMPDIR. Keep the path short
	// even when the caller's TMPDIR is deeply nested.
	dir, err := os.MkdirTemp("/tmp", "o2-live-tail-")
	if err != nil {
		return fmt.Errorf("create private workspace: %w", err)
	}
	bogLog := filepath.Join(dir, "bog.stderr")
	chromiumLog := filepath.Join(dir, "chromium.stderr")
	var bog *child
	var chrome *browser
	defer func() {
		if chrome != nil {
			result = errors.Join(result, stageError("Chromium cleanup", chrome.close()))
		}
		if bog != nil {
			result = errors.Join(result, stageError("Bog cleanup", bog.stop(stepLimit, false)))
		}
		if result != nil {
			for _, log := range []string{bogLog, chromiumLog} {
				data, err := logTail(log)
				if errors.Is(err, os.ErrNotExist) {
					continue
				}
				if err != nil {
					result = errors.Join(result, fmt.Errorf("capture %s: %w", filepath.Base(log), err))
					continue
				}
				fmt.Fprintf(os.Stderr, "--- %s (last %d bytes max) ---\n%s\n", filepath.Base(log), logLimit, data)
			}
		}
		result = errors.Join(result, stageError("remove private workspace", os.RemoveAll(dir)))
	}()

	binary := filepath.Join(dir, "bog")
	digest, err := pinBog(opts.bog, binary, opts.candidate)
	if err != nil {
		return stageError("Bog binary identity", err)
	}
	fmt.Printf("candidate=%s bog_sha256=%s linux/%s\n", opts.candidate, digest, runtime.GOARCH)
	dataDir, profile := filepath.Join(dir, "data"), filepath.Join(dir, "profile")
	if err := errors.Join(os.Mkdir(dataDir, 0700), os.Mkdir(profile, 0700)); err != nil {
		return stageError("private data directory and browser profile", err)
	}
	address, err := loopbackAddress()
	if err != nil {
		return stageError("reserve loopback port", err)
	}
	transport := &http.Transport{DisableKeepAlives: true}
	defer transport.CloseIdleConnections()
	probe := httpProbe{
		origin: "http://" + address,
		client: &http.Client{
			Transport: transport,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
	if err := stage(ctx, launchLimit, "Bog startup / HTTP GET /healthz", func(ctx context.Context) error {
		var err error
		bog, err = startChild(exec.Command(binary, "-addr", address, "-data-dir", dataDir), bogLog)
		if err != nil {
			return fmt.Errorf("start Bog: %w", err)
		}
		return probe.health(ctx, bog)
	}); err != nil {
		return err
	}
	if err := stage(ctx, stepLimit, "HTTP GET / embedded page", probe.page); err != nil {
		return err
	}
	seed := fixture("09", "INFO already stored")
	if err := stage(ctx, stepLimit, "HTTP POST /ingest seed", func(ctx context.Context) error {
		return probe.ingest(ctx, []row{seed}, false)
	}); err != nil {
		return err
	}

	if err := stage(ctx, launchLimit, "Chromium launch / DevTools handshake", func(ctx context.Context) error {
		var err error
		chrome, err = startBrowser(opts.chromium, profile, address, chromiumLog)
		if err != nil {
			return err
		}
		version, err := chrome.connect(ctx)
		if err == nil {
			fmt.Printf("browser=%s\n", version)
		}
		return err
	}); err != nil {
		return err
	}
	if err := stage(ctx, stepLimit, "Chromium navigation GET /", func(ctx context.Context) error {
		return chrome.navigate(ctx, probe.origin+"/")
	}); err != nil {
		return err
	}
	if err := stage(ctx, stepLimit, "browser Live tail control", chrome.clickLive); err != nil {
		return err
	}
	if err := stage(ctx, stepLimit, "browser Live with empty rows", func(ctx context.Context) error {
		return chrome.waitRows(ctx, "Live", nil)
	}); err != nil {
		return err
	}

	duplicate := fixture("08", "INFO deploy id=42")
	rejected := fixture("08", "ERR rejected")
	backfill := fixture("07", "GET /ready from 192.0.2.9")
	raw := fixture("06", `  ERR <b>edge</b> "é" & literal  `)
	var want []row
	for _, batch := range []struct {
		name    string
		rows    []row
		invalid bool
	}{
		{"duplicates", []row{duplicate, duplicate}, false},
		{"rejected batch", []row{rejected}, true},
		{"older timestamp", []row{backfill}, false},
		{"literal raw text", []row{raw}, false},
	} {
		if err := stage(ctx, stepLimit, "HTTP POST /ingest "+batch.name, func(ctx context.Context) error {
			return probe.ingest(ctx, batch.rows, batch.invalid)
		}); err != nil {
			return err
		}
		if !batch.invalid {
			want = append(want, batch.rows...)
			if err := stage(ctx, stepLimit, "browser Live rows after "+batch.name, func(ctx context.Context) error {
				return chrome.waitRows(ctx, "Live", want)
			}); err != nil {
				return err
			}
		}
	}

	if err := stage(ctx, stepLimit, "Bog SIGTERM and clean reap", func(ctx context.Context) error {
		deadline, _ := ctx.Deadline() // stage supplies the deadline
		return bog.stop(time.Until(deadline), true)
	}); err != nil {
		return err
	}
	return stage(ctx, stepLimit, "browser Disconnected with exact rows", func(ctx context.Context) error {
		return chrome.waitRows(ctx, "Disconnected", want)
	})
}

func stageError(name string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", name, err)
}

func stage(parent context.Context, limit time.Duration, name string, action func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(parent, limit)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return stageError(name, err)
	}
	if err := action(ctx); err != nil {
		return stageError(name, err)
	}
	fmt.Printf("ok %s\n", name)
	return nil
}

// A check returns done=true for either a success or a terminal error.
// While waiting, its latest observation is included in the timeout.
func poll(ctx context.Context, check func() (bool, error)) error {
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		done, observation := check()
		if done {
			return observation
		}
		select {
		case <-ctx.Done():
			return errors.Join(ctx.Err(), observation)
		case <-ticker.C:
		}
	}
}

func (b *browser) clickLive(ctx context.Context) error {
	var clicked bool
	err := b.evaluate(ctx, `(() => {
		const button = document.querySelector('#live-tail button');
		if (!button || button.textContent !== 'Live tail' || button.disabled) return false;
		button.click();
		return true;
	})()`, &clicked)
	if err == nil && !clicked {
		return errors.New("enabled Live tail button missing")
	}
	return err
}

type liveSnapshot struct {
	Status string
	Rows   []row
	Count  int
	Markup bool
}

func (s liveSnapshot) matches(status string, rows []row) bool {
	return s.Status == status && s.Count == len(rows) && !s.Markup && slices.Equal(s.Rows, rows)
}

func (b *browser) waitRows(ctx context.Context, status string, rows []row) error {
	return poll(ctx, func() (bool, error) {
		var snapshot liveSnapshot
		err := b.evaluate(ctx, `(() => {
			const status = document.querySelector('#live-tail [role="status"]')?.textContent ?? '';
			const rows = document.querySelectorAll('#live-tail tbody tr');
			const cells = Array.from(rows).slice(0, 8).map(tr => Array.from(tr.cells));
			return {
				status, count: rows.length,
				markup: cells.some(row => row.length !== 2 || row.some(td => td.childElementCount !== 0)),
				rows: cells.map(([ts, line]) => ({ts: ts?.textContent, line: line?.textContent})),
			};
		})()`, &snapshot)
		if err != nil {
			return true, err
		}
		if snapshot.matches(status, rows) {
			return true, nil
		}
		return false, fmt.Errorf("expected %q with %v, observed %q with %d rows %+v (non-text cells %t)",
			status, rows, snapshot.Status, snapshot.Count, snapshot.Rows, snapshot.Markup)
	})
}
