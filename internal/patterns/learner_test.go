package patterns

import (
	"context"
	"errors"
	"fmt"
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
