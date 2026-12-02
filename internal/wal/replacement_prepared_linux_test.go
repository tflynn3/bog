package wal

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"bog/internal/ingest"
	"bog/internal/store"
)

func TestPreparedReplacementReconcilesAppends(t *testing.T) {
	for _, extra := range []int{1, replacementDeltaFrames + 1} {
		t.Run(fmt.Sprintf("delta_%d", extra), func(t *testing.T) {
			dir := t.TempDir()
			l := openFrameSearchTestLog(t, dir, recoverOrdinarySearchTest)
			if err := l.EnableEventSearch(t.Context()); err != nil {
				t.Fatal(err)
			}
			payload, rows := testBatch(t, "Jan 2 00:00:00 host sshd[42]: Failed password for ana from 192.0.2.10 port 4242 ssh2")
			appendOne := func() {
				t.Helper()
				if err := l.Append(payload, rows); err != nil {
					t.Fatal(err)
				}
			}
			appendOne()
			cutoff := mustCapture(t, l)
			appendOne()
			old := mustCapture(t, l)
			p, err := l.PrepareReplacement(t.Context(), emptySuccessor(cutoff), "")
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := p.Close(); err != nil {
					t.Error(err)
				}
			}()
			// The prepared tail already contains one frame beyond the cutoff.
			// These acknowledged appends use the predecessor and its spool.
			for range extra {
				appendOne()
			}
			selectTail := func() (RetiredTail, error) {
				r := l.BeginReplacement()
				defer r.Close()
				return r.SelectPrepared(t.Context(), p, nil, nil)
			}
			if extra > replacementDeltaFrames {
				if retired, err := selectTail(); !errors.Is(err, ErrReplacementDelta) || retired.Drained != nil {
					t.Fatalf("large delta selected an authority: %+v %v", retired, err)
				}
				if _, err := l.ReadAuthority(); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("refusal changed the predecessor: %v", err)
				}
				if err := p.CatchUp(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			retired, err := selectTail()
			if err != nil {
				t.Fatal(err)
			}
			fresh := mustCapture(t, l)
			if fresh.Identity() == old.Identity() || fresh.NextOrdinal() != uint64(2+extra) || old.NextOrdinal() != 2 {
				t.Fatal("replacement changed a pin or missed acknowledged rows")
			}
			key := (ingest.EventFilter{ClassUID: ingest.Authentication, User: "ana", Status: ingest.Failure}).IndexKey()
			checkEvents := func(c *Capture, want []uint64) {
				t.Helper()
				var got []uint64
				start := rows[0].TS
				err := c.EventRuns(start, start.Add(time.Second), nil, func(run ingest.EventRun) error {
					for i := 0; i < run.Count; i++ {
						post, err := run.Read(i, nil)
						if err != nil {
							return err
						}
						if post.Key == key {
							row, err := run.Load(post, nil)
							if err != nil {
								return err
							}
							if row != rows[0] {
								return fmt.Errorf("indexed row = %+v, want %+v", row, rows[0])
							}
							got = append(got, post.Ordinal)
						}
					}
					return nil
				})
				if err != nil || !slices.Equal(got, want) {
					t.Fatalf("event ordinals = %v, want %v: %v", got, want, err)
				}
			}
			want := make([]uint64, 1+extra)
			for i := range want {
				want[i] = uint64(i + 1)
			}
			checkEvents(old, []uint64{0, 1})
			checkEvents(fresh, want)
			select {
			case <-retired.Drained:
				t.Fatal("publication drained an outstanding predecessor pin")
			default:
			}
			if err := errors.Join(p.Close(), old.Release(), cutoff.Release(), fresh.Release()); err != nil {
				t.Fatal(err)
			}
			await(t, retired.Drained)
			if err := l.Close(); err != nil {
				t.Fatal(err)
			}
			reopened := openFrameSearchTestLog(t, dir, func(l *Log) error {
				a, err := l.ReadAuthority()
				if err != nil {
					return err
				}
				return l.OpenSelected(a, func(*Capture) error { return nil })
			})
			if c := mustCapture(t, reopened); c.NextOrdinal() != uint64(2+extra) || c.FrameCount() != extra+1 {
				t.Fatal("recovery lost the selected suffix")
			}
		})
	}
}

func TestPreparedReplacementFailedSelectorFences(t *testing.T) {
	l := openFrameSearchTestLog(t, t.TempDir(), recoverOrdinarySearchTest)
	payload, rows := testBatch(t, "one")
	if err := l.Append(payload, rows); err != nil {
		t.Fatal(err)
	}
	cutoff := mustCapture(t, l)
	p, err := l.PrepareReplacement(t.Context(), emptySuccessor(cutoff), "")
	if err != nil {
		t.Fatal(err)
	}
	name := p.a.Tail
	l.syncDir = func() error { return syscall.EIO }
	r := l.BeginReplacement()
	retired, err := r.SelectPrepared(t.Context(), p, nil, func() { t.Error("published after failed sync") })
	r.Close()
	if !errors.Is(err, ErrUncertain) || retired.Drained != nil {
		t.Fatalf("selection = %+v %v", retired, err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if f, err := l.ReadArtifact(name); err != nil {
		t.Fatalf("discarded a possibly selected tail: %v", err)
	} else if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if err := l.Append(payload, rows); !errors.Is(err, ErrUncertain) {
		t.Fatalf("append after uncertainty = %v", err)
	}
}

func TestPreparedReplacementCloseWaitsForStaging(t *testing.T) {
	l := openFrameSearchTestLog(t, t.TempDir(), recoverOrdinarySearchTest)
	payload, rows := testBatch(t, "first")
	if err := l.Append(payload, rows); err != nil {
		t.Fatal(err)
	}
	c := mustCapture(t, l)
	r := l.BeginReplacement()
	// The staging work itself is independent of the writer fence.
	p, err := l.PrepareReplacement(t.Context(), emptySuccessor(c), "")
	r.Close()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := p.Close(); err != nil {
			t.Error(err)
		}
	}()
	closed := make(chan error, 1)
	go func() { closed <- l.Close() }()
	l.mu.Lock()
	for !l.closed {
		l.cond.Wait()
	}
	l.mu.Unlock()
	select {
	case err := <-closed:
		t.Fatalf("close completed with active staging: %v", err)
	default:
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if err := await(t, closed); err != nil {
		t.Fatal(err)
	}
}

func emptySuccessor(c *Capture) Authority {
	return Authority{
		Sequence: 1, Generation: strings.Repeat("a", 64),
		CoveredOffset: c.CommittedEnd(), NextOrdinal: c.NextOrdinal(),
		CommittedEnd: c.CommittedEnd(), CommittedOrdinal: c.NextOrdinal(),
		SuffixSHA256: fmt.Sprintf("%x", sha256.Sum256(nil)),
	}
}

func TestGramChunkPreparationMatchesFullLines(t *testing.T) {
	tier := store.RetainedByteGramsThroughNine
	full, chunked := store.NewRetainedByteGramFilter(tier), &frameSearchSummary{filter: store.NewRetainedByteGramFilter(tier)}
	var cache gramChunkCache
	for _, line := range []string{
		"short",
		"abcdefghijklmnopqrstuvwxyzABCDEF",
		"abcdefghijklmnopqrstuvwxyzABCDEF-middle-café",
		"abcdefghijklmnopqrstuvwxyzABCDEF-middle-café and a long line; \x00 suffix",
	} {
		full.AddLine([]byte(line))
		cache.add(chunked, line)
		cache.add(chunked, line)
	}
	for _, line := range []string{
		"abcdefghijklmnopqrstuvwxyzABCDEF-middle-café and a long line; \x00 suffix",
		"missingabcdefghijklmnopqrstuvwxyzABCDEF-middle-café or a long leaf; \x00 needle",
	} {
		for i := range len(line) {
			for end := i + 1; end <= min(i+20, len(line)); end++ {
				literal := line[i:end]
				probes := store.PrepareRetainedByteGramProbes(nil, literal)
				if full.MayContain(probes) != chunked.filter.MayContain(probes) {
					t.Fatalf("chunking changed a probe for %q", literal)
				}
			}
		}
	}
}
