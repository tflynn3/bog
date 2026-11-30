package httpapi

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"bog/internal/store"
)

const watchTestQuery = "?start=2026-01-02T00:00:00Z&end=2026-01-03T00:00:00Z&key=request&value=r-7"

var watchTestStart = time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)

type watchTestSource struct {
	mu        sync.Mutex
	rows      []TimelineWatchRow
	pins      int
	maxDelta  uint64
	deltaGate chan struct{}
}

func (s *watchTestSource) append(second int, line string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	pos := TimelineWatchPosition{Time: watchTestStart.Add(time.Duration(second) * time.Second), Ordinal: uint64(len(s.rows))}
	s.rows = append(s.rows, TimelineWatchRow{Position: pos, Line: line})
}

func (*watchTestSource) Page(context.Context, PageRequest, *store.QueryWork) (PageResult, error) {
	return PageResult{}, errors.New("unexpected ordinary page")
}
func (*watchTestSource) Release(string) error { return errors.New("unexpected ordinary capture") }

func (s *watchTestSource) OpenTimelineWatch(ctx context.Context, work *store.QueryWork) (TimelineWatchCapture, error) {
	if err := work.Charge(1); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pins++
	return &watchTestCapture{source: s, rows: slices.Clone(s.rows)}, nil
}

func (s *watchTestSource) pinned() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pins
}

type watchTestCapture struct {
	source *watchTestSource
	rows   []TimelineWatchRow
}

func (c *watchTestCapture) NextOrdinal() uint64 { return uint64(len(c.rows)) }
func (*watchTestCapture) ScanBytes(bool) uint64 { return 1024 }

func (c *watchTestCapture) Close() error {
	c.source.mu.Lock()
	defer c.source.mu.Unlock()
	c.source.pins--
	return nil
}

func watchTestInRange(row TimelineWatchRow, q PageFilter) bool {
	return !row.Position.Time.Before(q.Start) && row.Position.Time.Before(q.End)
}

func (c *watchTestCapture) Baseline(ctx context.Context, q PageFilter, work *store.QueryWork, visit func(TimelineWatchRow) error) error {
	ordered := slices.Clone(c.rows)
	slices.SortFunc(ordered, func(a, b TimelineWatchRow) int { return a.Position.Compare(b.Position) })
	for _, row := range ordered {
		if watchTestInRange(row, q) {
			if err := work.Charge(uint64(len(row.Line))); err != nil {
				return err
			}
			if err := visit(row); err != nil {
				return err
			}
		}
	}
	return ctx.Err()
}

func (c *watchTestCapture) Delta(ctx context.Context, q PageFilter, from, through, limit uint64, work *store.QueryWork, visit func(TimelineWatchRow) error) (uint64, error) {
	if c.source.deltaGate != nil {
		close(c.source.deltaGate)
		<-ctx.Done()
		return from, ctx.Err()
	}
	end := from + min(through-from, limit)
	for i, row := range c.rows[from:end] {
		if watchTestInRange(row, q) {
			if err := visit(row); err != nil {
				return from, err
			}
		}
		if c.source.maxDelta != 0 && uint64(i) >= c.source.maxDelta {
			return from, store.ErrQueryWorkExhausted
		}
	}
	return end, nil
}

func (c *watchTestCapture) Neighbors(ctx context.Context, q PageFilter, through uint64, p TimelineWatchPosition, work *store.QueryWork) (TimelineWatchNeighbors, error) {
	var neighbors TimelineWatchNeighbors
	for _, row := range c.rows[:through] {
		if !watchTestInRange(row, q) {
			continue
		}
		switch row.Position.Compare(p) {
		case -1:
			if !neighbors.HasPrevious || row.Position.Compare(neighbors.Previous.Position) > 0 {
				neighbors.Previous, neighbors.HasPrevious = row, true
			}
		case 1:
			if !neighbors.HasNext || row.Position.Compare(neighbors.Next.Position) < 0 {
				neighbors.Next, neighbors.HasNext = row, true
			}
		}
	}
	return neighbors, ctx.Err()
}

func watchTestRequest(a *API, ctx context.Context, method, path, id, revision string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, nil).WithContext(ctx)
	if id != "" {
		r.Header.Set(timelineWatchToken, id)
		r.Header.Set(timelineWatchRevision, revision)
	}
	w := httptest.NewRecorder()
	a.ServeHTTP(w, r)
	return w
}

func watchTestSession(a *API, id string) *timelineWatchSession {
	a.watch.mu.Lock()
	defer a.watch.mu.Unlock()
	return a.watch.live[id]
}

func TestTimelineWatchAuthenticatesProjectScope(t *testing.T) {
	issuer := newAPIForSource(nil, nil, DefaultQueryMaxResponseBytes, DefaultQueryWorkBudget)
	otherIssuer := newAPIForSource(nil, nil, DefaultQueryMaxResponseBytes, DefaultQueryWorkBudget)
	scope := projectCursorScope{account: "reader", project: "a"}
	token, err := issuer.newWatchToken(scope)
	if err != nil {
		t.Fatal(err)
	}
	if !issuer.validWatchToken(token, scope) {
		t.Fatal("issuer rejected its own token")
	}
	if otherIssuer.validWatchToken(token, scope) {
		t.Fatal("token survived an issuer change")
	}
	for _, tc := range []struct {
		name  string
		scope projectCursorScope
	}{
		{"other account", projectCursorScope{account: "other", project: scope.project}},
		{"other project", projectCursorScope{account: scope.account, project: "b"}},
		{"standalone", projectCursorScope{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if issuer.validWatchToken(token, tc.scope) {
				t.Fatal("token authenticated outside its issuing scope")
			}
		})
	}
	replacement := "A"
	if strings.HasPrefix(token, replacement) {
		replacement = "B"
	}
	if issuer.validWatchToken(replacement+token[1:], scope) {
		t.Fatal("tampered token authenticated")
	}
}

func TestTimelineWatchStagesAndReplaysPublication(t *testing.T) {
	source := &watchTestSource{maxDelta: 2}
	source.append(1, "request_id=r-7 phase=queued")
	a := NewWithPageSourceAndQueryResources(source, nil, DefaultQueryMaxResponseBytes, 2, DefaultQueryWorkBudget, DefaultQueryResourceLimits())
	closeRetirementTestAPI(t, a)
	ctx := t.Context()
	path := timelineWatchPath + watchTestQuery
	request := func(id, rev string) *httptest.ResponseRecorder {
		t.Helper()
		w := watchTestRequest(a, ctx, http.MethodGet, path, id, rev)
		if source.pinned() != 0 || len(a.captures.live) != 0 || a.initResources().scan.used != 0 {
			t.Fatal("request left a storage capture or scan charged")
		}
		return w
	}
	initial := watchTestRequest(a, ctx, http.MethodGet, "/timeline"+watchTestQuery, "", "")
	id := initial.Header().Get(timelineWatchToken)
	if initial.Code != http.StatusOK || id == "" || !strings.Contains(initial.Header().Get("Server-Timing"), id) {
		t.Fatalf("missing initial baseline: %d %v", initial.Code, initial.Header())
	}
	if w := request(id, "0"); w.Code != http.StatusNoContent || w.Body.Len() != 0 {
		t.Fatalf("unchanged baseline returned %d: %s", w.Code, w.Body)
	}
	// The narrow fake meter refuses after visitation, so the stage must
	// discard those partial mutations and retry a smaller ordinal window.
	for _, row := range []struct {
		second int
		line   string
	}{
		{5, "request_id=r-7 phase=done"},
		{3, "request_id=r-77"},
		{1, "request_id=r-7 phase=tied"},
		{-1, "request_id=r-7 before-start"},
		{86400, "request_id=r-7 at-end"},
	} {
		source.append(row.second, row.line)
	}
	s := watchTestSession(a, id)
	for i := 0; i < 20; i++ {
		if p := s.pending; p != nil && p.from == p.through && p.repair == len(p.window.matches) {
			break
		}
		w := request(id, "0")
		if w.Code != http.StatusAccepted || w.Body.Len() != 0 || w.Header().Get(timelineWatchRevision) != "0" || s.next != 1 {
			t.Fatalf("partial request published state: status=%d revision=%q watermark=%d body=%s", w.Code, w.Header().Get(timelineWatchRevision), s.next, w.Body)
		}
	}
	a.maxResponseBytes = 1
	if w := request(id, "0"); w.Code != http.StatusServiceUnavailable || s.next != 1 || s.revision != 0 {
		t.Fatalf("render refusal published: %d watermark=%d revision=%d", w.Code, s.next, s.revision)
	}
	a.maxResponseBytes = DefaultQueryMaxResponseBytes
	w := request(id, "0")
	if w.Code != http.StatusOK || w.Header().Get(timelineWatchRevision) != "1" || s.next != 6 || s.pending != nil {
		t.Fatalf("missing publication: %d %v watermark=%d pending=%+v", w.Code, w.Header(), s.next, s.pending)
	}
	replay := request(id, "0")
	if replay.Code != http.StatusOK || replay.Body.String() != w.Body.String() || replay.Header().Get(timelineWatchRevision) != "1" {
		t.Fatal("a client behind the current revision could not replay the committed result")
	}
	got := s.window.matches
	if len(got) != 3 || got[0].position.Ordinal != 0 || got[1].position.Ordinal != 3 || got[2].position.Ordinal != 1 ||
		got[0].Next != got[1].Row.Line || got[1].Previous != got[0].Row.Line || got[1].Next != "request_id=r-77" ||
		got[2].Previous != "request_id=r-77" || got[2].HasNext {
		t.Fatalf("ordered results or context incorrect: %+v", got)
	}
	wrong := strings.Replace(path, "r-7", "r-77", 1)
	if w := watchTestRequest(a, ctx, http.MethodGet, wrong, id, "1"); w.Code != http.StatusBadRequest {
		t.Fatalf("accepted session for another filter: %d", w.Code)
	}
	for i := 0; i < 2; i++ {
		if w := watchTestRequest(a, ctx, http.MethodDelete, path, id, ""); w.Code != http.StatusNoContent {
			t.Fatalf("retirement returned %d: %s", w.Code, w.Body)
		}
	}
	if w := request(id, "1"); w.Code != http.StatusGone || a.initResources().response.used != 0 {
		t.Fatalf("retired state remains available or charged: %d", w.Code)
	}
}

func TestTimelineWatchCancellationAndIdleExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		source := &watchTestSource{deltaGate: make(chan struct{})}
		source.append(1, "request_id=r-7 phase=queued")
		a := NewWithPageSourceAndQueryResources(source, nil, DefaultQueryMaxResponseBytes, 2, DefaultQueryWorkBudget, DefaultQueryResourceLimits())
		closeRetirementTestAPI(t, a)
		const path = timelineWatchPath + watchTestQuery
		open := watchTestRequest(a, t.Context(), http.MethodGet, "/timeline"+watchTestQuery, "", "")
		id := open.Header().Get(timelineWatchToken)
		if open.Code != http.StatusOK || id == "" {
			t.Fatalf("watch open: %d %s", open.Code, open.Body)
		}
		session := watchTestSession(a, id)
		source.append(2, "request_id=r-7 phase=done")
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		result := make(chan *httptest.ResponseRecorder, 1)
		go func() { result <- watchTestRequest(a, ctx, http.MethodGet, path, id, "0") }()
		<-source.deltaGate
		if source.pinned() != 1 {
			t.Fatal("delta did not hold a storage capture")
		}
		if w := watchTestRequest(a, t.Context(), http.MethodGet, path, id, "0"); w.Code != http.StatusServiceUnavailable {
			t.Fatalf("concurrent session request returned %d", w.Code)
		}
		cancel()
		if w := <-result; w.Code != http.StatusRequestTimeout || source.pinned() != 0 || session.next != 1 {
			t.Fatalf("canceled delta: status %d pinned %d next %d", w.Code, source.pinned(), session.next)
		}
		time.Sleep(queryCaptureLifetime + time.Second)
		synctest.Wait()
		if w := watchTestRequest(a, t.Context(), http.MethodGet, path, id, "0"); w.Code != http.StatusGone || a.initResources().response.used != 0 {
			t.Fatalf("expired session remained available or charged: %d", w.Code)
		}
	})
}

func TestTimelineWatchRebuildAfterExpiry(t *testing.T) {
	for _, rows := range []int{0, 125} {
		t.Run(fmt.Sprint(rows), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const budget = 80_000
				const query = "?start=2026-01-02T00:00:00Z&key=request&value=r-7"
				source := &watchTestSource{maxDelta: 9}
				a := NewWithPageSourceAndQueryResources(source, nil, DefaultQueryMaxResponseBytes, 2, budget, DefaultQueryResourceLimits())
				closeRetirementTestAPI(t, a)
				request := func(method, id, rev string) *httptest.ResponseRecorder {
					t.Helper()
					w := watchTestRequest(a, t.Context(), method, timelineWatchPath+query, id, rev)
					if source.pinned() != 0 || a.initResources().scan.used != 0 {
						t.Fatal("request left a storage capture or scan reserved")
					}
					return w
				}
				initial := watchTestRequest(a, t.Context(), http.MethodGet, "/timeline"+query, "", "")
				oldID := initial.Header().Get(timelineWatchToken)
				if initial.Code != http.StatusOK || oldID == "" {
					t.Fatalf("initial timeline: %d %s", initial.Code, initial.Body)
				}
				for i := 0; i < rows; i++ {
					source.append(i%2, fmt.Sprintf("request_id=r-7 seq=%d", i))
					source.append(0, "request_id=r-70 "+strings.Repeat("x", 720))
				}
				time.Sleep(queryCaptureLifetime + time.Second)
				synctest.Wait()
				if w := request(http.MethodGet, oldID, "0"); w.Code != http.StatusGone {
					t.Fatalf("expired Watch: %d %s", w.Code, w.Body)
				}
				if rows > 0 {
					w := watchTestRequest(a, t.Context(), http.MethodGet, "/timeline"+query, "", "")
					assertQueryRejection(t, w, http.StatusServiceUnavailable, store.ErrQueryWorkExhausted.Error())
				}
				opened := request(http.MethodGet, "", "")
				id := opened.Header().Get(timelineWatchToken)
				if opened.Code != http.StatusAccepted || id == "" || id == oldID || opened.Header().Get(timelineWatchRevision) != "0" || opened.Body.Len() != 0 {
					t.Fatalf("rebuild open: %d %v %s", opened.Code, opened.Header(), opened.Body)
				}
				// Commits after the rebuild opens belong to the next refresh.
				source.append(2, "request_id=r-7 after-open")
				if w := request(http.MethodDelete, oldID, ""); w.Code != http.StatusNoContent {
					t.Fatalf("re-retiring old token returned %d", w.Code)
				}
				finish := func(rev, nextRev string) string {
					t.Helper()
					for range 128 {
						w := request(http.MethodGet, id, rev)
						if w.Code == http.StatusOK && w.Header().Get(timelineWatchRevision) == nextRev {
							return w.Body.String()
						}
						if w.Code != http.StatusAccepted || w.Header().Get(timelineWatchRevision) != rev || w.Body.Len() != 0 {
							t.Fatalf("rebuild progress: %d %v %s", w.Code, w.Header(), w.Body)
						}
					}
					t.Fatal("Watch never published the rebuilt window")
					return ""
				}
				body := finish("0", "1")
				if count := strings.Count(body, "data-row-id="); count != min(rows, timelineMatchLimit) ||
					strings.Contains(body, "Older matches omitted") != (rows > timelineMatchLimit) || strings.Contains(body, "after-open") ||
					strings.Contains(body, "No matches") != (rows == 0) {
					t.Fatalf("rebuilt snapshot has %d rows or incorrect content", count)
				}
				if replay := request(http.MethodGet, id, "0"); replay.Code != http.StatusOK || replay.Body.String() != body {
					t.Fatal("the completed rebuild was not replayable")
				}
				if body := finish("1", "2"); !strings.Contains(body, "after-open") {
					t.Fatal("commit after rebuild was not delivered on refresh")
				}
				if w := request(http.MethodDelete, id, ""); w.Code != http.StatusNoContent || a.initResources().response.used != 0 {
					t.Fatalf("rebuilt session failed to retire or release memory: %d", w.Code)
				}
			})
		})
	}
}

func TestTimelineWatchWindowMatchesFreshSnapshot(t *testing.T) {
	source := &watchTestSource{}
	for i := 0; i < 400; i++ {
		line := fmt.Sprintf("request_id=r-%d seq=%d", 6+i%2, i)
		source.append(i*11%73, line)
	}
	q := PageFilter{Start: watchTestStart, End: watchTestStart.Add(72 * time.Second)}
	v := timelineView{Key: "request", Value: "r-7"}
	work := store.NewQueryWork(t.Context(), DefaultQueryWorkBudget)
	capture := &watchTestCapture{rows: source.rows}
	build := func(n int) *timelineWatchWindow {
		t.Helper()
		w := &timelineWatchWindow{memory: queryReservation{budget: &queryByteBudget{limit: 16 << 20}}}
		prior := &watchTestCapture{rows: source.rows[:n]}
		if err := w.baseline(t.Context(), prior, q, v, work); err != nil {
			t.Fatal(err)
		}
		return w
	}
	for _, baseline := range []int{0, 7, 180, 230, 399, 400} {
		t.Run(fmt.Sprint(baseline), func(t *testing.T) {
			w := build(baseline)
			defer w.close()
			pending := &timelineWatchPending{window: w, from: uint64(baseline), through: uint64(len(source.rows))}
			s := timelineWatchSession{next: uint64(baseline), pending: pending}
			for _, row := range source.rows[baseline:] {
				if watchTestInRange(row, q) {
					if _, err := w.addDelta(row, s.next, v, work); err != nil {
						t.Fatal(err)
					}
				}
			}
			for pending.repair < len(w.matches) {
				if err := s.repairNeighbors(t.Context(), capture, q, work); err != nil {
					t.Fatal(err)
				}
			}
			fresh := build(len(source.rows))
			defer fresh.close()
			if w.omitted != fresh.omitted || !reflect.DeepEqual(w.matches, fresh.matches) {
				for i := range min(len(w.matches), len(fresh.matches)) {
					if !reflect.DeepEqual(w.matches[i], fresh.matches[i]) {
						t.Errorf("match %d delta=%+v fresh=%+v", i, w.matches[i], fresh.matches[i])
						break
					}
				}
				t.Fatalf("delta and fresh windows differ: matches %d/%d omission %t/%t", len(w.matches), len(fresh.matches), w.omitted, fresh.omitted)
			}
		})
	}
}
