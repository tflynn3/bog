package backup

import (
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestSharedBundleIntegrity(t *testing.T) {
	ctx := t.Context()
	parent := t.TempDir()
	f := newFixture(t)
	legacy := filepath.Join(parent, "legacy")
	must(t, Export(ctx, f, legacy))
	legacyRoot, err := os.OpenRoot(legacy)
	must(t, err)
	defer func() { must(t, legacyRoot.Close()) }()
	point := RecoveryPoint{
		Generation:       f.point.Generation,
		CoveredOffset:    f.point.CoveredOffset,
		NextOrdinal:      f.point.NextOrdinal,
		CommittedEnd:     f.point.CommittedEnd,
		CommittedOrdinal: uint64(len(f.rows)),
		SuffixSHA256:     sha256.Sum256(f.wal[f.point.CoveredOffset:f.point.CommittedEnd]),
	}
	view := fixturePin(t, legacyRoot, fixtureAuthority{point, manifestName, tailName})
	volumes := []SharedVolume{{Path: "/fixture/primary", Inode: 1}, {Path: "/fixture/extra", Inode: 2}}
	projects := []SharedProject{{ID: "a", Views: []RecoveryView{view, view}}, {ID: "b", Views: []RecoveryView{view, view}}}
	settings := SharedSettings{
		Config:   []byte(`{"projects":["a","b"]}`),
		Mappings: map[string][]byte{"b": []byte("{\"mappings\":[]}\n")},
	}

	for _, tc := range []struct {
		name, changedFile string
		privateMode       os.FileMode
		wantOpenError     bool
	}{
		{name: "complete"},
		{name: "config digest", changedFile: sharedConfig, wantOpenError: true},
		{name: "mapping digest", changedFile: mappingName("b"), wantOpenError: true},
		{name: "mapping permissions", changedFile: mappingName("b"), privateMode: 0644, wantOpenError: true},
		{name: "child suffix", changedFile: filepath.Join(sharedImageName("b", 1), tailName)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			destination := filepath.Join(parent, "shared")
			if err := os.RemoveAll(destination); err != nil {
				t.Fatal(err)
			}
			receipt, err := ExportShared(ctx, destination, volumes, projects, settings, 1<<20)
			must(t, err)
			if receipt.Rows != 4*point.CommittedOrdinal {
				t.Fatalf("shared rows = %d", receipt.Rows)
			}
			path := filepath.Join(destination, tc.changedFile)
			if tc.privateMode != 0 {
				must(t, os.Chmod(path, tc.privateMode))
			} else if tc.changedFile != "" {
				must(t, os.WriteFile(path, []byte("corrupted"), 0600))
			}
			b, err := OpenShared(destination)
			if tc.wantOpenError {
				if !errors.Is(err, ErrIntegrity) {
					t.Fatalf("open should reject modified shared settings: %v", err)
				}
				return
			}
			must(t, err)
			defer func() { must(t, b.Close()) }()
			if b.Receipt() != receipt || b.VolumeCount() != 2 {
				t.Fatalf("manifest receipt or volume count differs: %+v", b.Receipt())
			}
			if err := b.Verify(ctx); tc.changedFile == "" && err != nil || tc.changedFile != "" && !errors.Is(err, ErrIntegrity) {
				t.Fatalf("verify result for %q: %v", tc.changedFile, err)
			}
			namespace, err := os.OpenRoot(t.TempDir())
			must(t, err)
			defer func() { must(t, namespace.Close()) }()
			cutoffs, err := b.MaterializeVolume(ctx, 1, namespace)
			if tc.changedFile != "" {
				if !errors.Is(err, ErrIntegrity) {
					t.Fatalf("materialize accepted a corrupt child: %v", err)
				}
				return
			}
			must(t, err)
			if cutoffs["a"] != point.CommittedOrdinal || cutoffs["b"] != point.CommittedOrdinal {
				t.Fatalf("materialized cutoffs = %v", cutoffs)
			}
		})
	}
}
