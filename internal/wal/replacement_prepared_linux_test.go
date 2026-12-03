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

func TestCapturedCheckpointVerifiesBothSidesOfCutoff(t *testing.T) {
	for _, tc := range []struct {
		name    string
		corrupt int
	}{
		{name: "intact", corrupt: -1},
		{name: "covered frame changed", corrupt: 0},
		{name: "suffix frame changed", corrupt: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			l := openFrameSearchTestLog(t, t.TempDir(), recoverOrdinarySearchTest)
			payload, rows := testBatch(t, "before")
			for range 2 {
				if err := l.Append(payload, rows); err != nil {
					t.Fatal(err)
				}
			}
			capture := mustCapture(t, l)
			cutoff, ok := capture.Cutoff(1)
			if !ok {
				t.Fatal("missing first whole-frame boundary")
			}
			start := int64(len(magic))
			original := make([]byte, cutoff-start)
			if _, err := capture.ReadAt(original, start); err != nil {
				t.Fatal(err)
			}
			if tc.corrupt >= 0 {
				// A valid length and CRC cannot replace the committed digest.
				mutated := bytes.Clone(original)
				line := bytes.Index(mutated, []byte("before"))
				if line < frameHeader {
					t.Fatal("missing fixture line")
				}
				copy(mutated[line:], "forged")
				binary.LittleEndian.PutUint32(mutated[8:], crc32.Checksum(mutated[frameHeader:], table))
				binary.LittleEndian.PutUint32(mutated[12:], crc32.Checksum(mutated[:12], table))
				if _, err := l.f.(*os.File).WriteAt(mutated, start+int64(tc.corrupt)*int64(len(mutated))); err != nil {
					t.Fatal(err)
				}
			}
			var visited int
			visit := func(first uint64, got []store.Row) error {
				if first != 0 || !slices.Equal(got, rows) {
					t.Errorf("prefix at %d: %+v", first, got)
				}
				visited++
				return nil
			}
			if _, err := capture.ScanCheckpointPrefix(ctx, start, cutoff-1, 0, 1, visit); err == nil || visited != 0 {
				t.Fatalf("accepted split frame: %v, %d visits", err, visited)
			}
			digest, err := capture.ScanCheckpointPrefix(ctx, start, cutoff, 0, 1, visit)
			if tc.corrupt == 0 {
				if err == nil || !strings.Contains(err.Error(), "differs from committed frame") || visited != 0 {
					t.Fatalf("accepted changed prefix: %v, %d visits", err, visited)
				}
				return
			}
			if err != nil || digest != sha256.Sum256(original) || visited != 1 {
				t.Fatalf("prefix digest=%x visits=%d err=%v", digest, visited, err)
			}
			a := Authority{
				Sequence: 1, Generation: strings.Repeat("a", 64),
				CoveredOffset: cutoff, NextOrdinal: 1,
				CommittedEnd: capture.CommittedEnd(), CommittedOrdinal: capture.NextOrdinal(),
			}
			p, err := l.PrepareCapturedReplacement(ctx, a, "", capture, false)
			if tc.corrupt == 1 {
				if err == nil || !strings.Contains(err.Error(), "differs from committed frame") || p != nil {
					t.Fatalf("accepted changed suffix: %v, %v", p, err)
				}
				if _, err := l.ReadAuthority(); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("refusal changed authority: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := p.Close(); err != nil {
					t.Error(err)
				}
			}()
			r := l.BeginReplacement()
			_, err = r.SelectPrepared(ctx, p, nil, nil)
			r.Close()
			if err := errors.Join(err, p.Close()); err != nil {
				t.Fatal(err)
			}
			a.Sequence++
			if rejected, err := l.PrepareCapturedReplacement(ctx, a, a.Generation, capture, false); !errors.Is(err, ErrReplacementStale) {
				if rejected != nil {
					err = errors.Join(err, rejected.Close())
				}
				t.Fatalf("accepted superseded capture: %v", err)
			}
			selected, err := l.ReadAuthority()
			if err != nil || selected.SuffixSHA256 != fmt.Sprintf("%x", sha256.Sum256(original)) ||
				selected.NextOrdinal != 1 || selected.CommittedOrdinal != 2 {
				t.Fatalf("selected authority = %+v, %v", selected, err)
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
			a := emptySuccessor(cutoff)
			generation := a.Generation
			a.Generation = ""
			a.CommittedEnd, a.CommittedOrdinal = old.CommittedEnd(), old.NextOrdinal()
			p, err := l.PrepareCapturedReplacement(t.Context(), a, "", old, false)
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
			if retired, err := selectTail(); !errors.Is(err, os.ErrInvalid) || retired.Drained != nil {
				t.Fatalf("unbound tail selected: %+v %v", retired, err)
			}
			if err := p.BindGeneration("invalid"); !errors.Is(err, os.ErrInvalid) {
				t.Fatalf("invalid manifest binding: %v", err)
			}
			if err := p.BindGeneration(generation); err != nil {
				t.Fatal(err)
			}
			if err := p.BindGeneration(generation); !errors.Is(err, os.ErrInvalid) {
				t.Fatalf("rebound prepared tail: %v", err)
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
			key := (ingest.OCSFFilter{EventFilter: ingest.EventFilter{ClassUID: ingest.Authentication, User: "ana", Status: ingest.Failure}}).TailIndexKey()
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
	const extra = 3
	payload, rows = testBatch(t, strings.Repeat("x", replacementDeltaBytes/extra))
	for range extra {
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
	if err != nil || a.NextOrdinal != 1 || a.CommittedOrdinal != 1+extra || a.CommittedEnd-a.CoveredOffset != extra*int64(len(payload)+frameHeader) {
		t.Fatalf("selected authority after catch-up: %+v %v", a, err)
	}
}

func TestPreparedReplacementStagesSelectorWithoutChangingAuthority(t *testing.T) {
	for _, tc := range []struct {
		name, late string
		catchUp    bool
	}{
		{name: "unchanged"},
		{name: "small late append", late: "acknowledged after staging"},
		{name: "large late append", late: strings.Repeat("x", replacementCopyBytes), catchUp: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			dir := t.TempDir()
			l := openFrameSearchTestLog(t, dir, recoverOrdinarySearchTest)
			appendBatch := func(line string) {
				t.Helper()
				payload, rows := testBatch(t, line)
				if err := l.Append(payload, rows); err != nil {
					t.Fatal(err)
				}
			}
			selectTail := func(p *PreparedReplacement) error {
				r := l.BeginReplacement()
				defer r.Close()
				_, err := r.SelectPrepared(ctx, p, nil, nil)
				return err
			}
			appendBatch("first checkpoint")
			first, err := l.PrepareReplacement(ctx, emptySuccessor(mustCapture(t, l)), "")
			if err != nil {
				t.Fatal(err)
			}
			if err := errors.Join(selectTail(first), first.Close()); err != nil {
				t.Fatal(err)
			}
			appendBatch("second checkpoint")
			old, err := l.ReadAuthority()
			if err != nil {
				t.Fatal(err)
			}
			next := emptySuccessor(mustCapture(t, l))
			next.Sequence, next.Generation = old.Sequence+1, strings.Repeat("b", 64)
			p, err := l.PrepareReplacement(ctx, next, old.Generation)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := p.Close(); err != nil {
					t.Error(err)
				}
			})
			// The staged record can become durable while the writer fence
			// is occupied. It must leave the predecessor selected.
			fence := l.BeginReplacement()
			err = p.CatchUp(ctx)
			fence.Close()
			if err != nil || p.marker == "" {
				t.Fatalf("marker = %q, stage error = %v", p.marker, err)
			}
			stage := filepath.Join(dir, p.marker)
			wire, err := os.ReadFile(stage)
			if err != nil {
				t.Fatal(err)
			}
			staged, err := decodeAuthority(wire)
			if err != nil || staged != p.a {
				t.Fatalf("staged authority = %+v, error = %v", staged, err)
			}
			if a, err := l.ReadAuthority(); err != nil || a != old {
				t.Fatalf("staging changed the predecessor: %+v, %v", a, err)
			}
			if tc.late != "" {
				appendBatch(tc.late)
			}
			if tc.catchUp {
				if err := selectTail(p); !errors.Is(err, ErrReplacementDelta) {
					t.Fatalf("selection with a large late delta = %v", err)
				}
				if p.marker == "" || p.a.CommittedEnd != staged.CommittedEnd {
					t.Fatal("selection refusal changed private preparation")
				}
				if err := p.CatchUp(ctx); err != nil {
					t.Fatal(err)
				}
			}
			before := mustCapture(t, l)
			syncDir := l.syncDir
			l.syncDir = func() error {
				view, err := l.Capture(ctx)
				if err != nil {
					return err
				}
				err = view.Release()
				if view.Identity() != before.Identity() || view.NextOrdinal() != before.NextOrdinal() {
					err = errors.Join(err, errors.New("successor was published before the directory sync"))
				}
				return errors.Join(err, syncDir())
			}
			err = selectTail(p)
			l.syncDir = syncDir
			if err := errors.Join(err, p.Close()); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(stage); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("private selector still exists: %v", err)
			}
			want := before.NextOrdinal()
			if a, err := l.ReadAuthority(); err != nil || a.Generation != next.Generation || a.CommittedOrdinal != want {
				t.Fatalf("selected authority = %+v, error = %v, want ordinal %d", a, err, want)
			}
			closeLog(t, l)
			reopened := openFrameSearchTestLog(t, dir, func(l *Log) error {
				a, err := l.ReadAuthority()
				if err != nil {
					return err
				}
				return l.OpenSelected(a, func(*Capture) error { return nil })
			})
			after := mustCapture(t, reopened)
			if after.NextOrdinal() != want || after.FrameCount() != int(want-next.NextOrdinal) {
				t.Fatalf("restart = %d rows and %d suffix frames, want %d and %d",
					after.NextOrdinal(), after.FrameCount(), want, want-next.NextOrdinal)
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

func TestPreparedReplacementGuardStaysPrivateUntilSelection(t *testing.T) {
	for _, install := range []bool{false, true} {
		t.Run(fmt.Sprintf("install=%t", install), func(t *testing.T) {
			dir := t.TempDir()
			l := openFrameSearchTestLog(t, dir, recoverOrdinarySearchTest)
			payload, rows := testBatch(t, "one")
			if err := l.Append(payload, rows); err != nil {
				t.Fatal(err)
			}
			p, err := l.PrepareReplacement(t.Context(), emptySuccessor(mustCapture(t, l)), "")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := p.Close(); err != nil {
					t.Error(err)
				}
			})
			stagedGuard := filepath.Join(dir, p.guard)
			guard := filepath.Join(dir, authorityRequired)
			if data, err := os.ReadFile(stagedGuard); err != nil || string(data) != authorityGuard {
				t.Fatalf("staged guard = %q, %v", data, err)
			}
			if _, err := os.Stat(guard); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("guard became authoritative during preparation: %v", err)
			}
			ctx := t.Context()
			fence := l.BeginReplacement()
			err = p.CatchUp(ctx)
			fence.Close()
			if err != nil || p.marker == "" {
				t.Fatalf("first authority stage = %q, %v", p.marker, err)
			}
			stagedAuthority := filepath.Join(dir, p.marker)
			if _, err := os.Stat(filepath.Join(dir, AuthorityName)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("authority became visible during preparation: %v", err)
			}
			if install {
				syncDir := l.syncDir
				l.syncDir = func() error {
					if _, err := os.Stat(guard); !errors.Is(err, os.ErrNotExist) {
						t.Errorf("guard visible before first authority directory sync: %v", err)
					}
					return syncDir()
				}
				r := l.BeginReplacement()
				_, err := r.SelectPrepared(ctx, p, nil, nil)
				r.Close()
				l.syncDir = syncDir
				if err != nil {
					t.Fatal(err)
				}
				if data, err := os.ReadFile(guard); err != nil || string(data) != authorityGuard {
					t.Fatalf("installed guard = %q, %v", data, err)
				}
			}
			if err := p.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(stagedGuard); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("staged guard survived close: %v", err)
			}
			if _, err := os.Stat(stagedAuthority); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("staged authority survived close: %v", err)
			}
			if !install {
				if _, err := os.Stat(guard); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("unselected guard became authoritative: %v", err)
				}
			}
		})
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
	cache := gramChunkCache{yieldBytes: 32}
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
