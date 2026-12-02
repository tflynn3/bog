//go:build linux

package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/httpapi"
	"bog/internal/store"
)

type eventAdmissionPreflightSource struct {
	servingSearchSource
	commit func()
}

func (s eventAdmissionPreflightSource) EventScanBytes(req httpapi.EventRequest) uint64 {
	bound := s.servingSearchSource.EventScanBytes(req)
	s.commit()
	return bound
}

type eventAdmissionPinnedSource struct {
	eventAdmissionPreflightSource
	reserveSource httpapi.EventSourceScanReservation
	afterReserve  func()
}

func (s eventAdmissionPinnedSource) OpenEventsWithScanReservation(ctx context.Context, req httpapi.EventRequest, work *store.QueryWork, reserve func(uint64) error) (httpapi.EventCapture, error) {
	s.commit()
	return s.reserveSource.OpenEventsWithScanReservation(ctx, req, work, func(bound uint64) error {
		if err := reserve(bound); err != nil {
			return err
		}
		s.afterReserve()
		return nil
	})
}

func TestEventAdmissionAfterDurableCommit(t *testing.T) {
	for _, layout := range []string{"standalone", "paired volumes"} {
		t.Run(layout, func(t *testing.T) {
			for _, tc := range []struct {
				name, body             string
				status                 int
				legacy, refuse, cancel bool
			}{
				{name: "stale preflight", body: "query scan capacity exhausted\n", status: http.StatusServiceUnavailable, legacy: true},
				{name: "pinned reservation", status: http.StatusOK},
				{name: "insufficient capacity", body: "query scan capacity exhausted\n", status: http.StatusServiceUnavailable, refuse: true},
				{name: "cancelled after reservation", body: "request cancelled\n", status: http.StatusRequestTimeout, cancel: true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					cfg := config{dir: t.TempDir()}
					if layout == "paired volumes" {
						cfg.additionalDir = t.TempDir()
					}
					storage, err := openServingStorage(t.Context(), cfg, nil)
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() {
						ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
						defer cancel()
						if err := storage.close(ctx); err != nil {
							t.Error(err)
						}
					})

					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					row := eventTestRow(1, "/target")
					oldBound := storage.source.EventScanBytes(httpapi.EventRequest{})
					limits := httpapi.DefaultQueryResourceLimits()
					limits.Captures = 1
					if tc.refuse {
						limits.ScanBytes = oldBound
					}
					var commits int
					var api *httpapi.API
					preflight := eventAdmissionPreflightSource{storage.source, func() {
						commits++
						if commits != 1 {
							t.Fatal("event source used the live estimate and pinned admission")
						}
						if w := eventRequest(t, api, http.MethodPost, "/ingest", row); w.Code != http.StatusNoContent {
							t.Fatalf("intervening commit = %d %q", w.Code, w.Body)
						}
						nextBound := storage.source.EventScanBytes(httpapi.EventRequest{})
						if nextBound <= oldBound || !tc.refuse && nextBound > limits.ScanBytes {
							t.Fatalf("live bounds before and after commit = %d, %d, limit = %d", oldBound, nextBound, limits.ScanBytes)
						}
					}}
					var source httpapi.PageSource = preflight
					if !tc.legacy {
						runtime := &patternRuntime{servingSearchSource: storage.source}
						source = eventAdmissionPinnedSource{preflight, runtime, func() {
							want := uint64(1)
							if storage.original != nil {
								want = 2
							}
							if got := storage.active.budget.Usage().InUse[checkpoint.LiveCaptures]; got != want {
								t.Errorf("live storage captures during reservation = %d, want %d", got, want)
							}
							if tc.cancel {
								cancel()
							}
						}}
					}
					api = httpapi.NewWithPageSourceAndQueryResources(source, storage.active, 1<<20, 1, 1<<20, limits)
					t.Cleanup(func() {
						ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
						defer cancel()
						if err := api.Close(ctx); err != nil {
							t.Error(err)
						}
					})

					out := httptest.NewRecorder()
					api.ServeHTTP(out, httptest.NewRequestWithContext(ctx, http.MethodGet, eventURL, nil))
					if tc.status == http.StatusOK {
						requireEvents(t, out, row)
					} else if out.Code != tc.status || out.Body.String() != tc.body || out.Header().Get("Bog-Next-Cursor") != "" {
						t.Fatalf("events = %d %v %q, want %d %q", out.Code, out.Header(), out.Body, tc.status, tc.body)
					}
					if commits != 1 {
						t.Errorf("intervening commits = %d, want 1", commits)
					}
					if got := storage.active.budget.Usage().InUse[checkpoint.LiveCaptures]; got != 0 {
						t.Errorf("live storage captures after response = %d, want 0", got)
					}
				})
			}
		})
	}
}
