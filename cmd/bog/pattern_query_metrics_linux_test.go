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
		{name: "packed restart", rows: 256, checkpoint: true, packedRows: 256},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			owner, err := openRetained(privateDataDir(t))
			requireCheckpointOK(t, err)
			t.Cleanup(func() { requireCheckpointOK(t, owner.close(context.Background())) })

			rows := make([]store.Row, tc.rows)
			for i := range rows {
				peer := "192.0.2.220"
				if i < 2 {
					peer = "192.0.2.10"
				}
				rows[i] = store.Row{
					TS:   eventEpoch.Add(time.Duration(i/2) * time.Millisecond),
					Line: fmt.Sprintf("  gateway dispatch completed peer=%s attempt=%06d \r\n", peer, i),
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
			metrics := api.MetricsHandler(func() httpapi.MetricsGauges { return httpapi.MetricsGauges{} })
			scrape := func(rawRows int) {
				t.Helper()
				out := httptest.NewRecorder()
				metrics.ServeHTTP(out, httptest.NewRequest(http.MethodGet, "/metrics", nil))
				body := out.Body.String()
				if out.Code != http.StatusOK || !strings.Contains(body, fmt.Sprintf("\nbog_pattern_query_raw_rows_total %d\n", rawRows)) ||
					!strings.Contains(body, "\nbog_pattern_query_full_blocks_total 0\n") {
					t.Fatalf("metrics returned %d, want %d row reads and zero full blocks:\n%s", out.Code, rawRows, body)
				}
			}
			scrape(0)

			wait, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			model := runtime.learner.Refresh(wait)
			for model.Through() < uint64(len(rows)) {
				if err := wait.Err(); err != nil {
					t.Fatalf("learner reached %d of %d rows: %v", model.Through(), len(rows), err)
				}
				model = runtime.learner.Refresh(wait)
			}
			scrape(0)
			catalog := model.Catalog()
			if len(catalog) != 1 {
				t.Fatalf("unexpected learned catalog: %+v", catalog)
			}
			kind, op := patterns.IPv4, "eq"
			hit, miss, matches := "192.0.2.10", "192.0.2.11", rows[:2]
			if tc.packedRows != 0 {
				// A range predicate exercises the raw fallback even when
				// packed equality predicates use pre-read selection.
				kind, op = patterns.Integer, "gte"
				hit, miss, matches = strconv.Itoa(len(rows)-2), strconv.Itoa(len(rows)), rows[len(rows)-2:]
			}
			field := slices.IndexFunc(catalog[0].Fields, func(f patterns.Field) bool { return f.Type == kind })
			if field == -1 {
				t.Fatalf("missing %s field: %+v", kind, catalog[0])
			}
			q := url.Values{
				"start": {eventEpoch.Format(time.RFC3339Nano)}, "end": {eventEpoch.Add(time.Second).Format(time.RFC3339Nano)},
				"pattern": {catalog[0].ID}, "field": {catalog[0].Fields[field].ID}, "op": {op},
			}
			total := 0
			for _, query := range []struct {
				value string
				want  []store.Row
			}{
				{value: hit, want: matches},
				{value: miss},
			} {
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
				total += len(rows)
				scrape(total)
			}
		})
	}
}
