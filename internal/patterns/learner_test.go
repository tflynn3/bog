package patterns

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"bog/internal/store"
)

type testRows struct {
	head          uint64
	from, through uint64
	closeErr      error
	visitErr      error
	closed        bool
	beforeVisit   func()
}

func (r *testRows) NextOrdinal() uint64 { return r.head }

func (r *testRows) Close() error {
	if r.closed {
		panic("capture closed twice")
	}
	r.closed = true
	return r.closeErr
}

func (r *testRows) Visit(ctx context.Context, _, _ time.Time, from, through uint64, work *store.QueryWork, visit Visitor) error {
	r.from, r.through = from, through
	if r.beforeVisit != nil {
		r.beforeVisit()
	}
	for ordinal := through; ordinal > from; ordinal-- {
		if err := work.Charge(1); err != nil {
			return err
		}
		if err := visit(ordinal-1, store.Row{Line: fmt.Sprintf("dispatch attempt=%d", ordinal)}); err != nil {
			return err
		}
	}
	return r.visitErr
}

func TestLearnerPublishesOnlySuccessfullyClosedSlices(t *testing.T) {
	failure := errors.New("capture failure")
	first := &testRows{head: learnSliceRows + 3}
	failedScan := &testRows{head: first.head, visitErr: failure}
	failedClose := &testRows{head: first.head, closeErr: failure}
	retry := &testRows{head: first.head}
	l := &Learner{}
	l.model.Store(newModel())
	for _, tc := range []struct {
		capture              *testRows
		from, through, model uint64
		more                 bool
		err                  error
	}{
		{first, 0, learnSliceRows, learnSliceRows, true, nil},
		{failedScan, learnSliceRows, first.head, learnSliceRows, false, failure},
		{failedClose, learnSliceRows, first.head, learnSliceRows, false, failure},
		{retry, learnSliceRows, first.head, first.head, false, nil},
	} {
		snapshot := l.Model()
		l.open = func(context.Context, *store.QueryWork) (CommittedRows, error) { return tc.capture, nil }
		more, err := l.learn(t.Context())
		if more != tc.more || !errors.Is(err, tc.err) {
			t.Fatalf("learn returned %v, %v, want %v, %v", more, err, tc.more, tc.err)
		}
		if tc.capture.from != tc.from || tc.capture.through != tc.through || !tc.capture.closed {
			t.Fatalf("incorrect capture visit: %+v", tc.capture)
		}
		if got := l.Model().Through(); got != tc.model || l.Lag() != first.head-tc.model {
			t.Fatalf("model through %d, lag %d, want %d, %d", got, l.Lag(), tc.model, first.head-tc.model)
		}
		if err != nil && l.Model() != snapshot {
			t.Fatal("published a failed slice")
		}
	}
}

type pacedRows struct {
	testRows
	deliver func(Visitor) error
}

func (r *pacedRows) Visit(_ context.Context, _, _ time.Time, from, through uint64, _ *store.QueryWork, visit Visitor) error {
	r.from, r.through = from, through
	return r.deliver(visit)
}

func TestLearnerPacesWithinCapture(t *testing.T) {
	for _, tc := range []struct {
		name    string
		wantErr error
		through uint64
	}{
		{name: "publish after pauses", through: 2},
		{name: "cancel at pacing point", wantErr: context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			rows := &pacedRows{testRows: testRows{head: 2}}
			l := &Learner{slots: make(chan struct{}, 1)}
			l.open = func(context.Context, *store.QueryWork) (CommittedRows, error) { return rows, nil }
			l.model.Store(newModel())
			rows.deliver = func(visit Visitor) error {
				for ordinal := range rows.head {
					// Let the next row arrive after a quantum has elapsed.
					time.Sleep(learnQuantum)
					var wantErr error
					if ordinal == rows.head-1 && tc.wantErr != nil {
						wantErr = tc.wantErr
						cancel()
					}
					started := time.Now()
					err := visit(ordinal, store.Row{Line: "dispatch attempt=1"})
					if !errors.Is(err, wantErr) {
						t.Errorf("paced callback returned %v, want %v", err, wantErr)
					}
					if wantErr == nil && time.Since(started) < learnPause {
						t.Error("learner consumed a row after its quantum without pausing")
					}
					if l.Model().Through() != 0 || rows.closed || len(l.slots) != 1 {
						t.Error("learner published or released its capture during the visit")
					}
					if err != nil {
						return err
					}
				}
				return nil
			}
			if more, err := l.learn(ctx); more || !errors.Is(err, tc.wantErr) {
				t.Errorf("learn returned %v, %v, want false, %v", more, err, tc.wantErr)
			}
			if rows.from != 0 || rows.through != rows.head || !rows.closed || len(l.slots) != 0 || l.Model().Through() != tc.through {
				t.Errorf("range [%d,%d), closed=%v, slots held=%d, published through=%d",
					rows.from, rows.through, rows.closed, len(l.slots), l.Model().Through())
			}
		})
	}
}

func TestLearnerShutdownClosesActiveCapture(t *testing.T) {
	entered := make(chan struct{})
	capture := &testRows{head: 2}
	l := Start(t.Context(), func(ctx context.Context, _ *store.QueryWork) (CommittedRows, error) {
		capture.beforeVisit = func() {
			close(entered)
			<-ctx.Done()
		}
		return capture, nil
	}, nil)
	defer l.Stop()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("learner never opened the capture")
	}
	l.Stop()
	if err := l.Wait(ctx); err != nil || !capture.closed || l.Model().Through() != 0 {
		t.Fatalf("shutdown: %v, closed=%v, published=%d", err, capture.closed, l.Model().Through())
	}
}

func TestLearnerRefreshIncludesArrivalsAfterCapture(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var head atomic.Uint64
	head.Store(learnSliceRows)
	entered, resume := make(chan struct{}), make(chan struct{})
	var first *testRows
	slots := make(chan struct{}, 1)
	l := Start(ctx, func(ctx context.Context, _ *store.QueryWork) (CommittedRows, error) {
		r := &testRows{head: head.Load()}
		if first == nil {
			first = r
			r.beforeVisit = func() {
				close(entered)
				select {
				case <-resume:
				case <-ctx.Done():
				}
			}
		} else if !first.closed || len(slots) != 1 {
			return nil, errors.New("another capture opened before the first was closed")
		}
		return r, nil
	}, slots)
	t.Cleanup(func() {
		l.Stop()
		shutdown, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := l.Wait(shutdown); err != nil {
			t.Error(err)
		}
	})
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("learner did not open the first capture")
	}
	old := l.Model()
	head.Add(3)
	const readers = 8
	results := make(chan *Model, readers)
	for range readers {
		go func() { results <- l.Refresh(ctx) }()
	}
	close(resume)
	for range readers {
		select {
		case model := <-results:
			if model.Through() != head.Load() {
				t.Fatalf("refresh through %d, want %d", model.Through(), head.Load())
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if old.Through() != 0 || len(old.Catalog()) != 0 {
		t.Fatal("the previously published model changed")
	}
	l.Stop()
	if err := l.Wait(ctx); err != nil || len(slots) != 0 {
		t.Fatalf("shutdown: %v, slots held: %d", err, len(slots))
	}
	if first.from != 0 || first.through != learnSliceRows {
		t.Fatalf("first capture grew to include arrivals: %+v", first)
	}
}

func TestLearnerRefreshDeadlineWhileCaptureSlotIsBusy(t *testing.T) {
	slots := make(chan struct{}, 1)
	slots <- struct{}{}
	l := Start(t.Context(), func(context.Context, *store.QueryWork) (CommittedRows, error) {
		t.Error("learner acquired an occupied slot")
		return nil, errors.New("unexpected capture")
	}, slots)
	defer l.Stop()
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Millisecond)
	defer cancel()
	if snapshot := l.Refresh(ctx); ctx.Err() != context.DeadlineExceeded || snapshot.Through() != 0 {
		t.Fatalf("refresh: context %v, model through %d", ctx.Err(), snapshot.Through())
	}
	l.Stop()
	shutdown, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if err := l.Wait(shutdown); err != nil {
		t.Fatal(err)
	}
	if len(slots) != 1 {
		t.Fatal("learner released a slot it never acquired")
	}
}
