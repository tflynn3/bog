//go:build linux

package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestStartupReceiptReader(t *testing.T) {
	exe, err := os.Open("/proc/self/exe")
	if err != nil {
		t.Fatal(err)
	}
	info, err := exe.Stat()
	if err != nil {
		t.Fatal(err)
	}
	sum, err := rangeDigest(exe, 0, info.Size())
	if err != nil {
		t.Fatal(err)
	}
	if err := exe.Close(); err != nil {
		t.Fatal(err)
	}
	hash := strings.Repeat("a", 64)
	receipt := map[string]any{"version": 2, "rows": 0, "recovery_point": hash, "settings_sha256": hash, "candidate_sha256": fmt.Sprintf("%x", sum), "source_volumes": []any{map[string]any{"path": "/tmp/data", "filesystem": []int{1, 2}, "inode": 1}}}
	for _, tc := range []struct {
		name   string
		change func(map[string]any)
		valid  bool
	}{
		{"valid", func(map[string]any) {}, true},
		{"version", func(m map[string]any) { m["version"] = 1 }, false},
		{"missing rows", func(m map[string]any) { delete(m, "rows") }, false},
		{"unknown", func(m map[string]any) { m["extra"] = 1 }, false},
		{"candidate", func(m map[string]any) { m["candidate_sha256"] = hash }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := make(map[string]any)
			for k, v := range receipt {
				m[k] = v
			}
			tc.change(m)
			b, err := json.Marshal(m)
			if err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(t.TempDir(), "receipt")
			if err := os.WriteFile(path, b, 0600); err != nil {
				t.Fatal(err)
			}
			_, err = readStartupReceipt(path)
			if (err == nil) != tc.valid {
				t.Fatalf("error = %v", err)
			}
		})
	}
}

func TestUpgradeReceiptFlags(t *testing.T) {
	for _, args := range [][]string{{"-upgrade-receipt="}, {"-upgrade-receipt=x"}, {"-project-config=x", "-upgrade-receipt=x", "-export-stopped"}} {
		if _, err := parseFlags(args, io.Discard); err == nil {
			t.Fatalf("accepted %v", args)
		}
	}
	if _, err := parseFlags([]string{"-project-config=x", "-upgrade-receipt=x"}, io.Discard); err != nil {
		t.Fatal(err)
	}
}
