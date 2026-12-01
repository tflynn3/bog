//go:build linux

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"bog/internal/patterns"
	"bog/internal/store"
)

func TestPatternSourceCatchesUpAcrossPairedCheckpointAndTail(t *testing.T) {
	ctx := t.Context()
	original, additional := privateDataDir(t), privateDataDir(t)
	owner, err := openRetained(original)
	requireCheckpointOK(t, err)
	ownerClosed := false
	t.Cleanup(func() {
		if !ownerClosed {
			requireCheckpointOK(t, owner.close(context.Background()))
		}
	})

	stamp := eventEpoch
	fromOriginal := []store.Row{
		{TS: stamp.Add(time.Second), Line: "dispatch job=Alpha attempt=-2"},
		{TS: stamp, Line: "dispatch job=Bravo attempt=+003"},
		{TS: stamp.Add(time.Second), Line: "dispatch job=Charlie attempt=9"},
	}
	requireCheckpointOK(t, owner.Append(encodeCheckpointBatch(t, fromOriginal[:2]), fromOriginal[:2]))
	requireCheckpointOK(t, owner.Append(encodeCheckpointBatch(t, fromOriginal[2:]), fromOriginal[2:]))
	requireCheckpointOK(t, owner.compact(ctx, compactionJob{cutoff: 2}))
	requireCheckpointOK(t, owner.close(ctx))
	ownerClosed = true

	storage, err := openExpandedStorage(ctx, original, additional, nil)
	requireCheckpointOK(t, err)
	t.Cleanup(func() { requireCheckpointOK(t, storage.close(context.Background())) })

	runtime := startPatterns(ctx, storage.source, nil)
	t.Cleanup(func() {
		runtime.learner.Stop()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		requireCheckpointOK(t, runtime.learner.Wait(ctx))
	})
	waitThrough := func(through uint64) *patterns.Model {
		t.Helper()
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for runtime.PatternModel().Through() < through {
			select {
			case <-tick.C:
			case <-ctx.Done():
				t.Fatalf("learner stopped at %d, want %d", runtime.PatternModel().Through(), through)
			}
		}
		return runtime.PatternModel()
	}
	originalModel := waitThrough(3)
	if catalog := originalModel.Catalog(); len(catalog) != 1 {
		t.Fatalf("original catalog: %+v", catalog)
	}

	fromAdditional := []store.Row{
		{TS: stamp, Line: "dispatch job=Delta attempt=+010"},
		{TS: stamp, Line: "dispatch job=Echo attempt=11"},
	}
	requireCheckpointOK(t, storage.active.Append(encodeCheckpointBatch(t, fromAdditional[:1]), fromAdditional[:1]))
	requireCheckpointOK(t, storage.active.Append(encodeCheckpointBatch(t, fromAdditional[1:]), fromAdditional[1:]))
	requireCheckpointOK(t, storage.active.compact(ctx, compactionJob{cutoff: 1}))

	model := waitThrough(5)
	if got := model.Catalog(); len(got) != 1 || got[0].ID != originalModel.Catalog()[0].ID || got[0].Fields[1].Type != patterns.Integer {
		t.Fatalf("merged catalog: %+v", got)
	}
	capture, err := runtime.OpenPatternRows(ctx, store.NewQueryWork(ctx, 100))
	requireCheckpointOK(t, err)
	seen := make(map[uint64]store.Row)
	err = capture.Visit(ctx, stamp, stamp.Add(time.Second), 1, 5, store.NewQueryWork(ctx, 1<<20), func(ordinal uint64, row store.Row) error {
		if _, exists := seen[ordinal]; exists {
			return fmt.Errorf("repeated ordinal %d", ordinal)
		}
		seen[ordinal] = row
		return nil
	})
	requireCheckpointOK(t, capture.Close())
	requireCheckpointOK(t, err)
	if len(seen) != 3 || seen[1] != fromOriginal[1] || seen[3] != fromAdditional[0] || seen[4] != fromAdditional[1] {
		t.Fatalf("paired half-open visit: %+v", seen)
	}

}

func TestScopedPatternsAndOCSFOnShippedListener(t *testing.T) {
	const configuration = `{"projects":["alpha","beta"],"accounts":{
		"writer":{"password":"writer","grants":{"alpha":["send"],"beta":["send"]}},
		"reader":{"password":"reader","grants":{"alpha":["search"]}}
	}}`
	binary, dir := buildVolumeTestBinary(t), privateDataDir(t)
	conf := writeProjectFixture(t, configuration, 0600)
	addr, client := startupTestAddress(t)
	t.Cleanup(client.http.CloseIdleConnections)
	child := startChild(t, binary, dir, addr.String(), "", "-project-config", conf)
	startup, cancelStartup := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancelStartup()
	waitForCrashTestHealth(t, startup, client, child, addr.Port)
	var want store.Row
	const ssh = "Jan  2 03:04:05 example sshd[42]: Accepted publickey for ana from 192.0.2.10 port 4242 ssh2"
	for _, project := range []string{"alpha", "beta"} {
		rows := make([]store.Row, 32)
		for i := range rows {
			rows[i] = store.Row{TS: eventEpoch.Add(time.Duration(i+1) * time.Millisecond), Line: fmt.Sprintf("dispatch job=%s-%d attempt=%d", project, i+1, i+1)}
		}
		if project == "alpha" {
			want = rows[22]
			rows = append(rows, store.Row{TS: eventEpoch.Add(33 * time.Millisecond), Line: ssh})
		}
		ingestSharedTimelineRows(t, client, project, rows...)
	}

	for _, route := range []string{"/patterns", "/patterns/rows"} {
		sharedTimelineResponse(t, client, http.MethodGet, "/projects/alpha"+route, "", "", http.StatusUnauthorized)
		sharedTimelineResponse(t, client, http.MethodGet, "/projects/beta"+route, "reader", "", http.StatusForbidden)
	}
	base := "/projects/alpha/patterns"
	const bounds = "start=2026-01-02T00:00:00Z&end=2026-01-02T00:00:01Z"
	home := sharedTimelineResponse(t, client, http.MethodGet, "/projects/alpha/", "reader", "", http.StatusOK)
	if !strings.Contains(home, `href="/projects/alpha/patterns"`) {
		t.Fatal("scoped homepage has no Patterns link")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	tick := time.NewTicker(25 * time.Millisecond)
	defer tick.Stop()
	var page string
	for {
		page = sharedTimelineResponse(t, client, http.MethodGet, base, "reader", "", http.StatusOK)
		if strings.Contains(page, `action="/projects/alpha/patterns"`) && strings.Contains(page, `name="field"`) {
			break
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatal("scoped page never offered an inferred field form")
		}
	}

	type match struct {
		store.Row
		Pattern string
		Fields  []patterns.Value
	}
	var patternID, fieldID string
	raw := sharedTimelineResponse(t, client, http.MethodGet, base+"/rows?"+bounds, "reader", "", http.StatusOK)
	for _, line := range strings.Split(strings.TrimSuffix(raw, "\n"), "\n") {
		if line == "" {
			continue
		}
		var row match
		requireCheckpointOK(t, json.Unmarshal([]byte(line), &row))
		if row.Row == want {
			for _, field := range row.Fields {
				if field.Type == patterns.Integer && field.Value == float64(23) {
					patternID, fieldID = row.Pattern, field.ID
					break
				}
			}
		}
	}
	if patternID == "" || fieldID == "" {
		t.Fatalf("first rows response after form appeared is missing exact alpha row 23 with integer value 23: %q", raw)
	}
	if !strings.Contains(page, `data-pattern="`+patternID+`"`) ||
		!strings.Contains(page, `value="`+fieldID+`" data-type="integer"`) {
		t.Fatal("scoped form did not offer row 23's inferred integer field")
	}
	query := bounds + "&" + url.Values{"pattern": {patternID}, "field": {fieldID}, "op": {"eq"}, "value": {"23"}}.Encode()
	raw = sharedTimelineResponse(t, client, http.MethodGet, base+"/rows?"+query, "reader", "", http.StatusOK)
	var result match
	requireCheckpointOK(t, json.Unmarshal([]byte(raw), &result))
	if result.Row != want || result.Pattern != patternID {
		t.Fatalf("filtered row = %+v, want %+v for pattern %s", result, want, patternID)
	}
	event := sharedTimelineResponse(t, client, http.MethodGet, "/projects/alpha/events?"+bounds+"&class_uid=3002&user.name=ana", "reader", "", http.StatusOK)
	var rawEvent store.Row
	requireCheckpointOK(t, json.Unmarshal([]byte(event), &rawEvent))
	if rawEvent.Line != ssh || !rawEvent.TS.Equal(eventEpoch.Add(33*time.Millisecond)) {
		t.Fatalf("OCSF row = %+v", rawEvent)
	}
	sharedTimelineResponse(t, client, http.MethodPost, "/projects/alpha/query", "reader", "", http.StatusMethodNotAllowed)
	child.stop(t)
}
