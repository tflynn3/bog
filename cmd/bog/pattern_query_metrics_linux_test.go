//go:build linux

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"bog/internal/httpapi"
	"bog/internal/patterns"
	"bog/internal/store"
)

func TestPatternQueryMetricsAcrossRetainedFormats(t *testing.T) {
	for _, tc := range []struct {
		name       string
		rows       int
		checkpoint bool
		packedRows uint64
	}{
		{name: "WAL fallback", rows: 4},
		{name: "raw checkpoint", rows: 4, checkpoint: true},
		{name: "packed restarts", rows: 8192, checkpoint: true, packedRows: 8192},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			owner, err := openRetained(privateDataDir(t))
			requireCheckpointOK(t, err)
			t.Cleanup(func() { requireCheckpointOK(t, owner.close(context.Background())) })

			const (
				ipHit      = "203.0.113.7"
				ipMiss     = "203.0.113.70"
				idHit      = "0xAb12Cd34fF56aB78"
				idCaseMiss = "0xab12cd34ff56ab78"
			)
			rows := make([]store.Row, tc.rows)
			for i := range rows {
				peer := "192.0.2.220"
				if i < 2 {
					peer = ipHit
				}
				trace := fmt.Sprintf("0xFf%014x", i)
				if i == 2 || i == 3 {
					trace = idHit
				}
				rows[i] = store.Row{
					TS:   eventEpoch.Add(time.Duration(i/2) * time.Millisecond),
					Line: fmt.Sprintf("  gateway dispatch completed static_peer=%s peer=%s trace=%s static_trace=%s attempt=%06d \r\n", ipMiss, peer, trace, idCaseMiss, i),
				}
			}
			requireCheckpointOK(t, owner.Append(encodeCheckpointBatch(t, rows), rows))
			if tc.checkpoint {
				requireCheckpointOK(t, owner.compact(ctx, compactionJob{cutoff: uint64(len(rows))}))
			}
			status := owner.checkpointStatus()
			if status.PackedRows != tc.packedRows || tc.checkpoint && status.Rows != uint64(len(rows)) || !tc.checkpoint && status.Rows != 0 {
				t.Fatalf("unexpected checkpoint layout: %+v", status)
			}

			runtime := startPatterns(ctx, owner, nil)
			t.Cleanup(func() {
				runtime.learner.Stop()
				wait, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()
				requireCheckpointOK(t, runtime.learner.Wait(wait))
			})
			api := httpapi.NewWithPageSourceAndQueryResources(runtime, owner, httpapi.DefaultQueryMaxResponseBytes,
				httpapi.DefaultQueryConcurrency, httpapi.DefaultQueryWorkBudget, httpapi.DefaultQueryResourceLimits())
			t.Cleanup(func() { requireCheckpointOK(t, api.Close(context.Background())) })
			gauges := func() httpapi.MetricsGauges { return httpapi.MetricsGauges{} }
			metrics := api.MetricsHandler(gauges)
			scrape := func(handler http.Handler, rawRows int) {
				t.Helper()
				out := httptest.NewRecorder()
				handler.ServeHTTP(out, httptest.NewRequest(http.MethodGet, "/metrics", nil))
				body := out.Body.String()
				if out.Code != http.StatusOK || !strings.Contains(body, fmt.Sprintf("\nbog_pattern_query_raw_rows_total %d\n", rawRows)) ||
					!strings.Contains(body, "\nbog_pattern_query_full_blocks_total 0\n") {
					t.Fatalf("metrics returned %d, want %d row reads and zero full blocks:\n%s", out.Code, rawRows, body)
				}
			}
			scrape(metrics, 0)

			wait, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			model := runtime.learner.Refresh(wait)
			for model.Through() < uint64(len(rows)) {
				if err := wait.Err(); err != nil {
					t.Fatalf("learner reached %d of %d rows: %v", model.Through(), len(rows), err)
				}
				model = runtime.learner.Refresh(wait)
			}
			scrape(metrics, 0)
			catalog := model.Catalog()
			if len(catalog) != 1 {
				t.Fatalf("unexpected learned catalog: %+v", catalog)
			}
			matchReads, missReads := len(rows), len(rows)
			if tc.packedRows != 0 {
				matchReads, missReads = 2, 0
			}
			type search struct {
				label, op, value string
				kind             patterns.Type
				want             []store.Row
				reads            int
			}
			searches := []search{
				{label: "peer", op: "eq", value: ipHit, kind: patterns.IPv4, want: rows[:2], reads: matchReads},
				{label: "peer", op: "eq", value: ipMiss, kind: patterns.IPv4, reads: missReads},
				{label: "trace", op: "eq", value: idHit, kind: patterns.String, want: rows[2:4], reads: matchReads},
				{label: "trace", op: "eq", value: idCaseMiss, kind: patterns.String, reads: missReads},
				{label: "attempt", op: "gte", value: strconv.Itoa(len(rows) - 2), kind: patterns.Integer, want: rows[len(rows)-2:], reads: len(rows)},
			}
			q := url.Values{
				"start": {eventEpoch.Format(time.RFC3339Nano)}, "end": {eventEpoch.Add(5 * time.Second).Format(time.RFC3339Nano)},
				"pattern": {catalog[0].ID},
			}
			total := 0
			run := func(query search) {
				t.Helper()
				field := slices.IndexFunc(catalog[0].Fields, func(f patterns.Field) bool { return f.Label == query.label && f.Type == query.kind })
				if field == -1 {
					t.Fatalf("missing %s (%s): %+v", query.label, query.kind, catalog[0])
				}
				q.Set("field", catalog[0].Fields[field].ID)
				q.Set("op", query.op)
				q.Set("value", query.value)
				out := httptest.NewRecorder()
				api.ServeHTTP(out, httptest.NewRequest(http.MethodGet, "/patterns/rows?"+q.Encode(), nil))
				if out.Code != http.StatusOK {
					t.Fatalf("Patterns search returned %d: %s", out.Code, out.Body)
				}
				var got []store.Row
				for _, line := range strings.Split(strings.TrimSuffix(out.Body.String(), "\n"), "\n") {
					if line != "" {
						var r store.Row
						requireCheckpointOK(t, json.Unmarshal([]byte(line), &r))
						got = append(got, r)
					}
				}
				if !slices.Equal(got, query.want) {
					t.Fatalf("exact rows for %s = %+v, want %+v", query.value, got, query.want)
				}
				total += query.reads
				scrape(metrics, total)
			}
			for _, query := range searches {
				run(query)
			}
			if !tc.checkpoint {
				// The time filter discards half the rows after decoding their
				// shared WAL frame. That work still belongs to this request.
				q.Set("end", eventEpoch.Add(time.Millisecond).Format(time.RFC3339Nano))
				run(searches[0])

				// The budget admits the capture, the time seek and the small
				// frame read, then runs out as the first line is decoded.
				const workBeforeRow = 1 + 2 + 1 + 1
				limited := httpapi.NewWithPageSourceAndQueryResources(runtime, owner, httpapi.DefaultQueryMaxResponseBytes,
					httpapi.DefaultQueryConcurrency, workBeforeRow, httpapi.DefaultQueryResourceLimits())
				t.Cleanup(func() { requireCheckpointOK(t, limited.Close(context.Background())) })
				failed := httptest.NewRecorder()
				limited.ServeHTTP(failed, httptest.NewRequest(http.MethodGet, "/patterns/rows?"+q.Encode(), nil))
				if failed.Code != http.StatusServiceUnavailable || !strings.Contains(failed.Body.String(), store.ErrQueryWorkExhausted.Error()) {
					t.Fatalf("unexpected work rejection: %d, %s", failed.Code, failed.Body)
				}
				scrape(limited.MetricsHandler(gauges), 1)
			}
			out := httptest.NewRecorder()
			api.ServeHTTP(out, httptest.NewRequest(http.MethodPost, "/patterns/rows?"+q.Encode(), nil))
			if out.Code != http.StatusMethodNotAllowed || out.Header().Get("Allow") != http.MethodGet {
				t.Fatalf("unexpected method response: %d, Allow %q", out.Code, out.Header().Get("Allow"))
			}
			scrape(metrics, total)
		})
	}
}
