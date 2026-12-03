package checkpoint

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"

	"bog/internal/store"
)

type testRecoveryView struct {
	point    RecoveryPoint
	root     *os.Root
	manifest string
	suffix   []byte
	open     func() (io.ReadCloser, error)
}

func (v testRecoveryView) Point() RecoveryPoint { return v.point }
func (v testRecoveryView) OpenManifest() (io.ReadCloser, error) {
	return v.root.Open(v.manifest)
}
func (v testRecoveryView) OpenSegment(name string) (io.ReadCloser, error) {
	return v.root.Open(name)
}
func (v testRecoveryView) OpenSuffix() (io.ReadCloser, error) {
	if v.open != nil {
		return v.open()
	}
	return io.NopCloser(bytes.NewReader(v.suffix)), nil
}

type preparedTestView struct{ testRecoveryView }

func (v preparedTestView) ScanCheckpointPrefix(ctx context.Context, cutoff int64, ordinal uint64,
	visit func(uint64, []store.Row) error,
) ([32]byte, error) {
	consumed, _, err := scanView(ctx, v, v.point, cutoff, ordinal, visit)
	return consumed, err
}

func newRecoveryFixture(t *testing.T, budget Limits) (string, *Legacy, *Publisher, testRecoveryView) {
	t.Helper()
	dir, l, wal := capturedPublicationFixture(t)
	_, err := l.Publish()
	requirePublicationOK(t, err)
	envelope := readFixture(t, dir, manifestName)
	m, id, err := DecodeManifest(envelope)
	requirePublicationOK(t, err)
	frame := wal[8:]
	tail := slices.Concat(frame, frame)
	point := RecoveryPoint{Generation: id, CoveredOffset: m.CoveredOffset, NextOrdinal: m.NextOrdinal,
		CommittedEnd: m.CoveredOffset + int64(len(tail)), CommittedOrdinal: m.NextOrdinal * 3, SuffixSHA256: sha256.Sum256(tail)}
	return dir, l, NewPublisher(l.root, l.dir, NewBudget(budget)), testRecoveryView{point, l.root, manifestName, tail, nil}
}

func TestRecoveryViewRejectsInvalidCapture(t *testing.T) {
	const stagingBytes = 1 << 20
	for _, tc := range []struct {
		name     string
		limit    uint64
		change   func(*testRecoveryView, *int64, *uint64)
		expected error
	}{
		{"split frame", 1 << 20, func(_ *testRecoveryView, cutoff *int64, _ *uint64) { *cutoff-- }, ErrIntegrity},
		{"cutoff ordinal", 1 << 20, func(_ *testRecoveryView, _ *int64, ordinal *uint64) { *ordinal++ }, ErrIntegrity},
		{"committed ordinal", 1 << 20, func(v *testRecoveryView, _ *int64, _ *uint64) { v.point.CommittedOrdinal++ }, ErrIntegrity},
		{"digest", 1 << 20, func(v *testRecoveryView, _ *int64, _ *uint64) { v.point.SuffixSHA256[0] ^= 1 }, ErrIntegrity},
		{"short retained remainder", 1 << 20, func(v *testRecoveryView, _ *int64, _ *uint64) { v.suffix = v.suffix[:len(v.suffix)-1] }, io.ErrUnexpectedEOF},
		{"extra byte", 1 << 20, func(v *testRecoveryView, _ *int64, _ *uint64) { v.suffix = append(v.suffix, 1) }, ErrIntegrity},
		{"suffix limit", 1, func(v *testRecoveryView, _ *int64, _ *uint64) {
			v.open = func() (io.ReadCloser, error) {
				t.Error("suffix opened before admission")
				return nil, errors.New("unexpected open")
			}
		}, ErrExhausted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir, l, pub, view := newRecoveryFixture(t, Limits{StagingBytes: stagingBytes, ReplayTailBytes: tc.limit})
			before := checkpointNames(t, dir)
			cutoff, ordinal := view.point.CoveredOffset+int64(len(view.suffix)/2), view.point.NextOrdinal*2
			tc.change(&view, &cutoff, &ordinal)
			m, err := pub.PublishRecoveryView(t.Context(), view, cutoff, ordinal, func(context.Context, RecoveryPoint) error {
				t.Error("selected an invalid capture")
				return nil
			})
			if m != nil || !errors.Is(err, tc.expected) {
				t.Fatalf("publish = %v, %v, want %v", m, err, tc.expected)
			}
			if got := checkpointNames(t, dir); !slices.Equal(got, before) {
				t.Fatalf("failed publication changed files: %v", got)
			}
			requirePublicationOK(t, CheckPublication(l.dir))
			if used := pub.stage.budget.Usage().InUse[StagingBytes]; used != 0 {
				t.Fatalf("failed publication kept %d staged bytes charged", used)
			}
		})
	}
}

func TestRecoveryViewInterruptedCleanup(t *testing.T) {
	t.Run("legacy", func(t *testing.T) { testRecoveryViewInterruptedCleanup(t, false) })
	t.Run("archives", func(t *testing.T) { testRecoveryViewInterruptedCleanup(t, true) })
}

func testRecoveryViewInterruptedCleanup(t *testing.T, archives bool) {
	for _, successorWon := range []bool{false, true} {
		name := "predecessor selected"
		if successorWon {
			name = "successor selected"
		}
		t.Run(name, func(t *testing.T) {
			dir, l, pub, initial := newRecoveryFixture(t, Limits{StagingBytes: 1 << 20, ReplayTailBytes: 1 << 20})
			if archives {
				pub = NewArchivePublisher(l.root, l.dir, pub.stage.budget)
			}
			originalName := initial.manifest
			original := readFixture(t, dir, originalName)
			before := checkpointNames(t, dir)
			view := initial
			cutoff := view.point.CoveredOffset + int64(len(view.suffix)/2)
			ordinal := view.point.NextOrdinal * 2
			interrupted := errors.New("interrupted")
			m, err := pub.PublishRecoveryView(t.Context(), view, cutoff, ordinal, func(_ context.Context, candidate RecoveryPoint) error {
				if successorWon {
					view.point = candidate
					view.manifest = GenerationManifestName(candidate.Generation)
					view.suffix = view.suffix[len(view.suffix)/2:]
				}
				return interrupted
			})
			if m != nil || !errors.Is(err, ErrPublicationUncertain) || !errors.Is(err, interrupted) {
				t.Fatalf("publication = %v, %v", m, err)
			}
			want := readFixture(t, dir, view.manifest)
			after := checkpointNames(t, dir)
			if len(after) <= len(before) {
				t.Fatal("uncertain publication reclaimed outputs")
			}
			load := func() (RecoveryView, error) { return view, nil }
			// Interrupt after one losing final unlink. The previous authority
			// must survive and the remaining owned names must still be known.
			if !successorWon {
				unlinks := 0
				ctx := context.WithValue(t.Context(), stagingFaultKey{}, func(step stagingStep) error {
					if step == removeFinal {
						unlinks++
						if unlinks == 2 {
							return interrupted
						}
					}
					return nil
				})
				err := pub.RecoverRecoveryView(ctx, load)
				if !errors.Is(err, interrupted) || !errors.Is(err, ErrPublicationUncertain) {
					t.Fatalf("interrupted final cleanup = %v", err)
				}
				if got := checkpointNames(t, dir); len(got) != len(after)-1 {
					t.Fatalf("wanted one completed removal, got %v", got)
				}
			}
			ctx := context.WithValue(t.Context(), stagingFaultKey{}, func(step stagingStep) error {
				if step == removeStageEntry {
					return interrupted
				}
				return nil
			})
			if err := pub.RecoverRecoveryView(ctx, load); !errors.Is(err, interrupted) {
				t.Fatalf("interrupted staging cleanup = %v", err)
			}
			if used := pub.stage.budget.Usage().InUse[StagingBytes]; used == 0 {
				t.Fatal("uncertain cleanup released staging charges")
			}
			for range 2 {
				requirePublicationOK(t, pub.RecoverRecoveryView(t.Context(), load))
				requirePublicationOK(t, CheckPublication(l.dir))
				if got := readFixture(t, dir, view.manifest); !bytes.Equal(got, want) {
					t.Fatal("recovery changed selected manifest")
				}
				if got := readFixture(t, dir, originalName); !bytes.Equal(got, original) {
					t.Fatal("recovery changed original held manifest")
				}
				if used := pub.stage.budget.Usage().InUse[StagingBytes]; used != 0 {
					t.Fatalf("recovery kept %d bytes charged", used)
				}
			}
			if got := checkpointNames(t, dir); !successorWon && !slices.Equal(got, before) {
				t.Fatalf("owned leftovers: %v, want %v", got, before)
			}
		})
	}
}

func TestRecoveryViewSelectorRefusalCleansUp(t *testing.T) {
	for _, prepared := range []bool{false, true} {
		name := "recovery"
		if prepared {
			name = "live prepared"
		}
		t.Run(name, func(t *testing.T) {
			dir, l, pub, view := newRecoveryFixture(t, Limits{StagingBytes: 1 << 20, ReplayTailBytes: 1 << 20})
			pub.packed = prepared
			before := checkpointNames(t, dir)
			predecessor := readFixture(t, dir, view.manifest)
			publish := func(ctx context.Context, selectGeneration func([32]byte) error) (*Manifest, error) {
				if prepared {
					return pub.PublishPreparedRecoveryView(ctx, preparedTestView{view}, view.point.CommittedEnd, view.point.CommittedOrdinal,
						func(_ context.Context, g PreparedGeneration) error { return selectGeneration(g.ID()) })
				}
				return pub.PublishRecoveryView(ctx, view, view.point.CommittedEnd, view.point.CommittedOrdinal,
					func(_ context.Context, point RecoveryPoint) error { return selectGeneration(point.Generation) })
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			m, err := publish(ctx, func(id [32]byte) error {
				if _, err := l.root.Stat(GenerationManifestName(id)); err != nil {
					t.Errorf("successor manifest at selection: %v", err)
				}
				if used := pub.stage.budget.Usage().InUse[StagingBytes]; used == 0 {
					t.Error("selection ran without a staging reservation")
				}
				cancel()
				return errors.Join(ErrSelectionUnchanged, syscall.ENOSPC)
			})
			if m != nil || !errors.Is(err, ErrSelectionUnchanged) || !errors.Is(err, syscall.ENOSPC) || errors.Is(err, ErrPublicationUncertain) {
				t.Fatalf("publication = %v, %v", m, err)
			}
			requirePublicationOK(t, CheckPublication(l.dir))
			if got := checkpointNames(t, dir); !slices.Equal(got, before) {
				t.Fatalf("refused selection left files: %v, want %v", got, before)
			}
			if got := readFixture(t, dir, view.manifest); !bytes.Equal(got, predecessor) {
				t.Fatal("refused selection changed the predecessor manifest")
			}
			if _, err := l.OpenPublished(); err != nil {
				t.Fatalf("predecessor no longer valid: %v", err)
			}
			if used := pub.stage.budget.Usage().InUse[StagingBytes]; used != 0 {
				t.Fatalf("refused selection kept %d bytes charged", used)
			}
			m, err = publish(t.Context(), func([32]byte) error { return nil })
			requirePublicationOK(t, err)
			if m == nil || m.NextOrdinal != view.point.CommittedOrdinal {
				t.Fatalf("retry published unexpected manifest: %+v", m)
			}
		})
	}
}

func TestPreparedGenerationVerifiesInstalledManifest(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func([]byte) []byte
	}{
		{name: "as staged"},
		{name: "damaged", change: func(b []byte) []byte {
			b[len(b)/2] ^= 1
			return b
		}},
		{name: "shortened", change: func(b []byte) []byte { return b[:len(b)-1] }},
		{name: "extended", change: func(b []byte) []byte { return append(b, 0) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir, l, pub, view := newRecoveryFixture(t, Limits{StagingBytes: 1 << 20, ReplayTailBytes: 1 << 20})
			pub.archives = true
			before := checkpointNames(t, dir)
			checked := false
			_, err := pub.PublishPreparedRecoveryView(t.Context(), preparedTestView{view}, view.point.CommittedEnd, view.point.CommittedOrdinal,
				func(ctx context.Context, g PreparedGeneration) error {
					checked = true
					name := GenerationManifestName(g.ID())
					original := readFixture(t, dir, name)
					if tc.change != nil {
						requirePublicationOK(t, os.WriteFile(filepath.Join(dir, name), tc.change(bytes.Clone(original)), 0600))
					}
					got, err := g.VerifyInstalled(ctx, l.dir)
					if tc.change != nil {
						// Restore the owned bytes so the refused attempt can clean up.
						requirePublicationOK(t, os.WriteFile(filepath.Join(dir, name), original, 0600))
						if !errors.Is(err, ErrIntegrity) {
							t.Errorf("verification returned %v, want an integrity error", err)
						}
					} else {
						requirePublicationOK(t, err)
						want, id, err := DecodeManifest(original)
						requirePublicationOK(t, err)
						if g.ID() != id || got.Version != 3 || got.NextOrdinal != want.NextOrdinal || !slices.Equal(got.Segments, want.Segments) {
							t.Errorf("verified manifest differs from installed archive: %+v, want %+v", got, want)
						}
					}
					return ErrSelectionUnchanged
				})
			if !checked || !errors.Is(err, ErrSelectionUnchanged) || errors.Is(err, ErrPublicationUncertain) {
				t.Fatalf("selection checked=%t, returned %v", checked, err)
			}
			if got := checkpointNames(t, dir); !slices.Equal(got, before) {
				t.Fatalf("refused selection left files: %v, want %v", got, before)
			}
		})
	}
}

func TestRecoveryViewConsumesEntireSuffix(t *testing.T) {
	_, _, pub, view := newRecoveryFixture(t, Limits{StagingBytes: 1 << 20, ReplayTailBytes: 1 << 20})
	var selected RecoveryPoint
	m, err := pub.PublishRecoveryView(t.Context(), view, view.point.CommittedEnd, view.point.CommittedOrdinal,
		func(_ context.Context, point RecoveryPoint) error { selected = point; return nil })
	requirePublicationOK(t, err)
	if m == nil || selected.CommittedEnd != selected.CoveredOffset ||
		selected.CommittedOrdinal != selected.NextOrdinal || selected.SuffixSHA256 != sha256.Sum256(nil) {
		t.Fatalf("wrong empty suffix: %+v, %+v", m, selected)
	}
}

func TestScanPreparedPrefixJoinsReader(t *testing.T) {
	rejected := errors.New("declined batch")
	for _, tc := range []struct {
		name    string
		visit   error
		corrupt bool
		close   error
		wantErr error
	}{
		{name: "ordered digest"},
		{name: "visitor refusal", visit: rejected, wantErr: rejected},
		{name: "captured digest changed", corrupt: true, wantErr: ErrIntegrity},
		{name: "suffix close failed", close: io.ErrClosedPipe, wantErr: io.ErrClosedPipe},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, _, view := newRecoveryFixture(t, Limits{})
			frame := view.suffix[:len(view.suffix)/2]
			// Multiple frames force the producer to stop when its
			// bounded queue fills after a visitor refusal.
			view.suffix = bytes.Repeat(frame, 12)
			point := view.point
			point.CommittedEnd = point.CoveredOffset + int64(len(view.suffix))
			point.CommittedOrdinal = point.NextOrdinal * 13
			point.SuffixSHA256 = sha256.Sum256(view.suffix)
			if tc.corrupt {
				point.SuffixSHA256[0] ^= 1
			}
			input := &preparedTestReader{Reader: bytes.NewReader(view.suffix), err: tc.close}
			view.open = func() (io.ReadCloser, error) { return input, nil }
			cutoff := point.CoveredOffset + int64(len(frame))*10
			ordinal := point.NextOrdinal * 11
			visited := point.NextOrdinal
			scan := func(ctx context.Context, visit func(uint64, []store.Row) error) ([32]byte, error) {
				consumed, _, err := scanView(ctx, view, point, cutoff, ordinal, visit)
				return consumed, err
			}
			consumed, err := scanPreparedPrefix(t.Context(), scan, func(first uint64, rows []store.Row) error {
				if first != visited || uint64(len(rows)) != point.NextOrdinal {
					t.Errorf("batch at %d has %d rows, expected next ordinal %d", first, len(rows), visited)
				}
				visited += uint64(len(rows))
				return tc.visit
			})
			if !errors.Is(err, tc.wantErr) || !input.closed {
				t.Fatalf("scan error = %v, want %v; reader closed=%t", err, tc.wantErr, input.closed)
			}
			if err == nil && (visited != ordinal || consumed != sha256.Sum256(view.suffix[:len(frame)*10])) {
				t.Fatalf("wrong consumed extent at ordinal %d", visited)
			}
		})
	}
}

type preparedTestReader struct {
	*bytes.Reader
	closed bool
	err    error
}

func (r *preparedTestReader) Close() error {
	r.closed = true
	return r.err
}
