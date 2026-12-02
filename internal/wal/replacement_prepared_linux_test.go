package wal

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"bog/internal/ingest"
	"bog/internal/store"
)

func TestPreparedReplacementCopiesWholeFrameRuns(t *testing.T) {
	log := new(Log)
	var encoded []byte
	var frames []Frame
	for _, line := range []string{
		strings.Repeat("a", replacementCopyBytes/2),
		strings.Repeat("b", replacementCopyBytes/3),
		strings.Repeat("c", replacementCopyBytes+1),
		"after the oversized frame",
	} {
		payload, rows := testBatch(t, line)
		b, err := log.prepareBatch(payload, rows, prepareOptions{})
		if err != nil {
			t.Fatal(err)
		}
		f := b.frame
		f.Start, f.End = int64(len(encoded)), int64(len(encoded))+f.End
		f.FirstOrdinal, f.NextOrdinal = uint64(len(frames)), uint64(len(frames)+1)
		encoded = append(encoded, b.header[:]...)
		encoded = append(encoded, b.payload...)
		frames = append(frames, f)
	}
	for _, tc := range []struct {
		name   string
		mutate func([]byte) []byte
		want   string
	}{
		{name: "exact bytes"},
		{name: "short read", mutate: func(b []byte) []byte { return b[:len(b)-1] }, want: "EOF"},
		{name: "bad header", mutate: func(b []byte) []byte { b[0] ^= 1; return b }, want: "header checksum"},
		{name: "payload changed despite valid CRC", mutate: func(b []byte) []byte {
			b[frameHeader] ^= 1
			binary.LittleEndian.PutUint32(b[8:], crc32.Checksum(b[frameHeader:frames[0].End], table))
			binary.LittleEndian.PutUint32(b[12:], crc32.Checksum(b[:12], table))
			return b
		}, want: "differs from committed frame"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, err := os.Create(filepath.Join(t.TempDir(), "tail"))
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := f.Close(); err != nil {
					t.Error(err)
				}
			}()
			p := PreparedReplacement{writer: f, sum: sha256.New().(hash.Cloner), buffer: make([]byte, replacementCopyBytes)}
			input := encoded
			if tc.mutate != nil {
				input = tc.mutate(bytes.Clone(encoded))
			}
			err = p.copyFrames(t.Context(), bytes.NewReader(input), frames, 0, 0, int64(len(encoded)), uint64(len(frames)))
			if tc.want != "" {
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("copy returned %v, want %q", err, tc.want)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			got, err := os.ReadFile(f.Name())
			if err != nil {
				t.Fatal(err)
			}
			digest := sha256.Sum256(encoded)
			if !bytes.Equal(got, encoded) || !bytes.Equal(p.sum.Sum(nil), digest[:]) {
				t.Fatal("replacement changed the framed bytes or their digest")
			}
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			if err := p.copyFrames(ctx, bytes.NewReader(input), frames, 0, 0, int64(len(encoded)), uint64(len(frames))); !errors.Is(err, context.Canceled) {
				t.Fatalf("canceled copy: %v", err)
			}
		})
	}
}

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

func TestPreparedReplacementStagesLargeByteDeltaWithoutFence(t *testing.T) {
	l := openFrameSearchTestLog(t, t.TempDir(), recoverOrdinarySearchTest)
	payload, rows := testBatch(t, "checkpointed")
	if err := l.Append(payload, rows); err != nil {
		t.Fatal(err)
	}
	cutoff := mustCapture(t, l)
	prepared, err := l.PrepareReplacement(t.Context(), emptySuccessor(cutoff), "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := prepared.Close(); err != nil {
			t.Error(err)
		}
	})
	payload, rows = testBatch(t, strings.Repeat("x", replacementDeltaBytes/2))
	for range 2 {
		if err := l.Append(payload, rows); err != nil {
			t.Fatal(err)
		}
	}
	selectTail := func() (RetiredTail, error) {
		r := l.BeginReplacement()
		defer r.Close()
		return r.SelectPrepared(t.Context(), prepared, nil, nil)
	}
	if retired, err := selectTail(); retired.Drained != nil || !errors.Is(err, ErrReplacementDelta) {
		t.Fatalf("fenced copy of oversized byte delta: %+v %v", retired, err)
	}
	if prepared.a.CommittedEnd != cutoff.CommittedEnd() || len(prepared.frames) != 0 {
		t.Fatal("oversized delta changed the staged tail inside the fence")
	}
	if err := prepared.CatchUp(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := selectTail(); err != nil {
		t.Fatal(err)
	}
	a, err := l.ReadAuthority()
	if err != nil || a.NextOrdinal != 1 || a.CommittedOrdinal != 3 || a.CommittedEnd-a.CoveredOffset != 2*int64(len(payload)+frameHeader) {
		t.Fatalf("selected authority after catch-up: %+v %v", a, err)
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
