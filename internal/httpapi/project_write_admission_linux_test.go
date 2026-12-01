//go:build linux

package httpapi

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"syscall"
	"testing"

	"bog/internal/store"
	"bog/internal/wal"
)

type testProjectWriteGate struct {
	saturated bool
	held      bool
	attempts  int
	releases  int
}

func (g *testProjectWriteGate) TryAcquire() bool {
	g.attempts++
	g.held = !g.saturated
	return g.held
}

func (g *testProjectWriteGate) Release() {
	g.held = false
	g.releases++
}

type projectWriteTestReader func([]byte) (int, error)

func (f projectWriteTestReader) Read(p []byte) (int, error) { return f(p) }

func TestProjectIngestWriteSlotLifetime(t *testing.T) {
	const batch = "{\"ts\":\"2026-01-02T00:00:01Z\",\"line\":\"first\"}\n"
	for _, tc := range []struct {
		name       string
		status     int
		preBody    bool
		appendErr  error
		wantAppend bool
	}{
		{"method", http.StatusMethodNotAllowed, true, nil, false},
		{"project cap before installation", http.StatusTooManyRequests, true, nil, false},
		{"installation slots", http.StatusServiceUnavailable, true, nil, false},
		{"content length", http.StatusRequestEntityTooLarge, true, nil, false},
		{"installation bytes", http.StatusServiceUnavailable, true, nil, false},
		{"body read error", http.StatusBadRequest, false, nil, false},
		{"partial body", http.StatusBadRequest, false, nil, false},
		{"invalid NDJSON", http.StatusBadRequest, false, nil, false},
		{"policy refusal", http.StatusServiceUnavailable, false, nil, false},
		{"disk full", http.StatusServiceUnavailable, false, syscall.ENOSPC, true},
		{"append refusal", http.StatusServiceUnavailable, false, wal.ErrCapacity, true},
		{"uncertain append", 0, false, wal.ErrUncertain, true},
		{"durable append", http.StatusNoContent, false, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var signaled, appended, read bool
			resources := NewProjectQueryResources(QueryResourceLimits{}, 1, func() { signaled = true })
			gate := &testProjectWriteGate{saturated: tc.status == http.StatusTooManyRequests}
			if gate.saturated || tc.name == "installation slots" {
				resources.ingestSlots = make(chan struct{})
			}
			if tc.name == "installation bytes" {
				resources.ingestBytes.limit = 1
			}
			appendBatch := projectAppender(func(payload []byte, rows []store.Row) error {
				appended = true
				if !gate.held || string(payload) != batch || len(rows) != 1 || rows[0].Line != "first" {
					t.Errorf("append with slot held=%t: %q %+v", gate.held, payload, rows)
				}
				return tc.appendErr
			})
			api := &API{wal: appendBatch, fatal: resources.uncertainAppend, slots: resources.ingestSlots, ingestBytes: &resources.ingestBytes}
			req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(batch))
			payload := batch
			switch tc.name {
			case "method":
				req.Method = http.MethodPatch
			case "content length":
				req.ContentLength = store.MaxBatch + 1
			case "partial body":
				payload = batch[:len(batch)-2]
			case "invalid NDJSON":
				payload = "invalid NDJSON"
				req.ContentLength = int64(len(payload))
			}
			reader := strings.NewReader(payload)
			req.Body = io.NopCloser(projectWriteTestReader(func(p []byte) (int, error) {
				read = true
				if !gate.held || len(resources.ingestSlots) != 1 || resources.ingestBytes.used == 0 {
					t.Error("body was read before project and installation admission")
				}
				if tc.name == "body read error" {
					return 0, io.ErrUnexpectedEOF
				}
				return reader.Read(p)
			}))
			out := httptest.NewRecorder()
			abort := func() (caught any) {
				defer func() { caught = recover() }()
				api.ingestBatch(out, req, gate, func(context.Context, []store.Row) error {
					if !gate.held {
						t.Error("policy validation ran without a slot")
					}
					if tc.name == "policy refusal" {
						return errors.New("unavailable")
					}
					return nil
				})
				return nil
			}()
			if tc.status == 0 {
				if abort != http.ErrAbortHandler || !signaled {
					t.Fatalf("uncertain append produced panic %v, signaled=%t", abort, signaled)
				}
			} else if abort != nil || signaled || out.Code != tc.status {
				t.Fatalf("status=%d body=%q panic=%v signaled=%t", out.Code, out.Body, abort, signaled)
			}
			wantAttempts, wantReleases := 1, 1
			if gate.saturated {
				wantReleases = 0
			}
			if req.Method != http.MethodPost {
				wantAttempts, wantReleases = 0, 0
			}
			if gate.attempts != wantAttempts || gate.releases != wantReleases || gate.held ||
				len(resources.ingestSlots) != 0 || resources.ingestBytes.used != 0 || read == tc.preBody || appended != tc.wantAppend {
				t.Fatalf("admission state = %+v, read=%t appended=%t, installation slots=%d bytes=%d",
					gate, read, appended, len(resources.ingestSlots), resources.ingestBytes.used)
			}
			if gate.saturated && (out.Header().Get("Connection") != "close" || out.Header().Get("Content-Type") != "application/problem+json") {
				t.Fatalf("refusal headers = %v", out.Header())
			}
		})
	}
}
