package main

import (
	"bufio"
	"context"
	"encoding/json"
	strictjson "encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"

	"bog/internal/backup"
	"bog/internal/checkpoint"
	"bog/internal/history"
	"bog/internal/store"
	"bog/internal/wal"
)

type upgradeFlags struct {
	exportStopped bool
	reference     string
	backupDir     string
	receipt       string
}

func (u *upgradeFlags) register(fs *flag.FlagSet) {
	fs.StringVar(&u.receipt, "upgrade-receipt", "", "shared upgrade receipt")
	fs.BoolVar(&u.exportStopped, "export-stopped", false, "export committed history from a stopped database as NDJSON and exit")
	fs.StringVar(&u.reference, "verify-upgrade-from", "", "verify a stopped database copy against an NDJSON file before listening")
	fs.StringVar(&u.backupDir, "backup-dir", "", "existing directory for live backup publication on a trusted HTTP listener")
}

func (u upgradeFlags) validate(fs *flag.FlagSet, checkStorage bool) error {
	var verifySet, receiptSet bool
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "upgrade-receipt" {
			receiptSet = true
		}
		if f.Name == "verify-upgrade-from" {
			verifySet = true
		}
	})
	if receiptSet && u.receipt == "" {
		return errors.New("upgrade-receipt requires a receipt file")
	}
	if receiptSet && (checkStorage || u.exportStopped || verifySet) {
		return errors.New("upgrade-receipt is incompatible with stopped operations")
	}
	if verifySet && u.reference == "" {
		return errors.New("verify-upgrade-from requires a reference file")
	}
	if (u.exportStopped && verifySet) || (checkStorage && (u.exportStopped || verifySet)) {
		return errors.New("export-stopped, verify-upgrade-from, and check-storage are mutually exclusive")
	}
	return nil
}

func exportStopped(ctx context.Context, path string, out io.Writer) error {
	return exportStoppedWithVolumes(ctx, path, "", out)
}

func exportStoppedWithVolumes(ctx context.Context, path, additional string, out io.Writer) error {
	output := bufio.NewWriterSize(out, 64<<10)
	enc := json.NewEncoder(output)
	enc.SetEscapeHTML(false)
	err := wal.WithStoppedDirectory(path, func(d wal.StoppedDirectory) error {
		if err := fenceVolumeOperation(d.Root(), path, additional, "stopped export"); err != nil {
			return err
		}
		err := walkStopped(ctx, d, func(row backup.Row) error {
			return enc.Encode(row.Row)
		})
		if err != nil {
			return err
		}
		return output.Flush()
	})
	if err != nil {
		return fmt.Errorf("export stopped database %q: %w", path, err)
	}
	return nil
}

func walkStopped(ctx context.Context, d wal.StoppedDirectory, visit func(backup.Row) error) (err error) {
	dir := d.Directory()
	lock, err := checkpoint.LockExistingPublication(dir)
	switch {
	case err == nil:
		defer func() { err = errors.Join(err, lock.Close()) }()
	case !errors.Is(err, os.ErrNotExist):
		return err
	}

	var selected *history.GenerationID
	a, err := d.ReadAuthority()
	switch {
	case err == nil:
		p, err := checkpointPoint(a)
		if err != nil {
			return err
		}
		id := history.GenerationID(p.Generation)
		selected = &id
	case !errors.Is(err, os.ErrNotExist):
		return err
	}
	boundary, scan, err := history.LoadPinnedWalk(ctx, dir, selected)
	if err != nil && !(selected == nil && errors.Is(err, os.ErrNotExist)) {
		return err
	}
	var prefix backup.PositionedWalk
	if scan != nil {
		prefix = checkpointRows(scan)
	}
	if selected != nil {
		if boundary.CoveredOffset != a.CoveredOffset || boundary.NextOrdinal != a.NextOrdinal {
			return errors.New("selected checkpoint and WAL boundaries differ")
		}
		return walkUpgradeRows(ctx, dir, prefix, func(ctx context.Context, visit func(backup.Row) error) error {
			return d.WalkSelected(ctx, a, walRows(visit))
		}, visit)
	}

	f, end, err := d.OpenOrdinary()
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	if scan == nil {
		boundary.CoveredOffset = 8 // WAL magic
	} else if err := validateOrdinaryBoundary(ctx, f, end, boundary); err != nil {
		return err
	}
	return walkUpgradeRows(ctx, dir, prefix, committedRows(f, boundary, end, nil), visit)
}

func validateOrdinaryBoundary(ctx context.Context, f io.ReaderAt, end int64, b history.Boundary) error {
	if b.CoveredOffset > end {
		return errors.New("ordinary checkpoint exceeds validated WAL boundary")
	}
	next, err := wal.WalkCommittedRows(ctx, f, 8, b.CoveredOffset, 0, nil)
	if err != nil {
		return err
	}
	if next != b.NextOrdinal {
		return errors.New("checkpoint WAL prefix ordinal mismatch")
	}
	sum, err := rangeDigest(f, 0, b.CoveredOffset)
	if err != nil {
		return err
	}
	if sum != b.SourceSHA256 {
		return errors.New("ordinary checkpoint WAL prefix checksum mismatch")
	}
	return nil
}

func checkpointRows(scan func(context.Context, func(checkpoint.BlockRow) error) error) backup.PositionedWalk {
	return func(ctx context.Context, visit func(backup.Row) error) error {
		return scan(ctx, func(row checkpoint.BlockRow) error {
			return visit(backup.Row{Row: row.Row, Ordinal: row.Ordinal})
		})
	}
}

func walRows(visit func(backup.Row) error) func(uint64, store.Row) error {
	return func(ordinal uint64, row store.Row) error {
		return visit(backup.Row{Row: row, Ordinal: ordinal})
	}
}

func committedRows(input io.ReaderAt, b history.Boundary, end int64, expected *uint64) backup.PositionedWalk {
	return func(ctx context.Context, visit func(backup.Row) error) error {
		next, err := wal.WalkCommittedRows(ctx, input, b.CoveredOffset, end, b.NextOrdinal, walRows(visit))
		if err != nil {
			return err
		}
		if expected != nil && next != *expected {
			return errors.New("recovered WAL suffix ordinal mismatch")
		}
		return nil
	}
}

func walkUpgradeRows(ctx context.Context, dir *os.File, prefix, suffix backup.PositionedWalk, visit func(backup.Row) error) error {
	parent, err := upgradeScratchParent(dir)
	if err != nil {
		return err
	}
	return backup.WalkOrdered(ctx, parent, prefix, suffix, visit)
}

// Resolve symlinks and compare directory identities so TMPDIR cannot put
// scratch data in the stopped database, including through an alias.
func upgradeScratchParent(dir *os.File) (string, error) {
	owner, err := dir.Stat()
	if err != nil {
		return "", err
	}
	for _, candidate := range []string{os.TempDir(), "/tmp"} {
		abs, err := filepath.Abs(candidate)
		if err != nil {
			return "", err
		}
		path, err := filepath.EvalSymlinks(abs)
		if err != nil {
			return "", err
		}
		inside := false
		for ancestor := path; ; ancestor = filepath.Dir(ancestor) {
			info, err := os.Stat(ancestor)
			if err != nil {
				return "", err
			}
			if os.SameFile(owner, info) {
				inside = true
				break
			}
			if ancestor == filepath.Dir(ancestor) {
				break
			}
		}
		if !inside {
			return path, nil
		}
	}
	return "", errors.New("no scratch directory outside the data directory")
}

func verifyRecovered(ctx context.Context, s *retained, reference string) (count uint64, err error) {
	// Refuse special files so startup cannot hang opening or reading a pipe.
	f, err := os.OpenFile(reference, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return 0, fmt.Errorf("open upgrade reference: %w", err)
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	info, err := f.Stat()
	if err != nil {
		return 0, err
	}
	if !info.Mode().IsRegular() {
		return 0, errors.New("upgrade reference must be a regular NDJSON file")
	}

	s.mu.Lock()
	view, err := s.pinLocked(ctx)
	s.mu.Unlock()
	if err != nil {
		return 0, err
	}
	defer func() { err = errors.Join(err, view.close()) }()
	point := view.point
	return compareUpgradeRows(ctx, f, func(visit func(backup.Row) error) error {
		return walkUpgradeRows(ctx, s.dir, checkpointRows(view.reader.Walk),
			committedRows(view.tail, view.reader.Generation().Boundary, point.CommittedEnd, &point.CommittedOrdinal), visit)
	})
}

func compareUpgradeRows(ctx context.Context, input io.Reader, walk func(func(backup.Row) error) error) (uint64, error) {
	scan := bufio.NewScanner(input)
	// JSON may escape each decoded byte as six bytes. Bound one record even
	// when the reference uses a different JSON spelling from our export.
	scan.Buffer(make([]byte, 64<<10), 6*store.MaxBatch+256)
	var count uint64
	next := func() (store.Row, bool, error) {
		if err := ctx.Err(); err != nil {
			return store.Row{}, false, err
		}
		if !scan.Scan() {
			if err := scan.Err(); err != nil {
				return store.Row{}, false, fmt.Errorf("verification reference row %d: %w", count+1, err)
			}
			return store.Row{}, false, nil
		}
		row, err := decodeUpgradeRow(scan.Bytes())
		if err != nil {
			return store.Row{}, false, fmt.Errorf("verification mismatch at row %d: malformed reference row: %w", count+1, errors.Join(err, scan.Err()))
		}
		return row, true, nil
	}
	if err := walk(func(actual backup.Row) error {
		want, found, err := next()
		if err != nil {
			return err
		}
		switch {
		case !found:
			return fmt.Errorf("verification mismatch at row %d: reference ended before recovered history", count+1)
		case !want.TS.Equal(actual.TS):
			return fmt.Errorf("verification mismatch at row %d: timestamps differ", count+1)
		case want.Line != actual.Line:
			return fmt.Errorf("verification mismatch at row %d: lines differ", count+1)
		}
		count++
		return nil
	}); err != nil {
		return 0, err
	}
	if _, extra, err := next(); err != nil {
		return 0, err
	} else if extra {
		return 0, fmt.Errorf("verification mismatch at row %d: reference has an extra row", count+1)
	}
	return count, nil
}

func decodeUpgradeRow(line []byte) (store.Row, error) {
	var fields struct {
		TS   *string `json:"ts"`
		Line *string `json:"line"`
	}
	if err := strictjson.Unmarshal(line, &fields, strictjson.RejectUnknownMembers(true)); err != nil {
		return store.Row{}, errors.New("expected a JSON object with one ts and one line string")
	}
	if fields.TS == nil || fields.Line == nil {
		return store.Row{}, errors.New("missing or null ts or line")
	}
	ts, err := store.ParseTime(*fields.TS)
	if err != nil {
		return store.Row{}, err
	}
	return store.Row{TS: ts, Line: *fields.Line}, nil
}

func writeUpgradeResult(out io.Writer, count uint64) error {
	result := struct {
		VerifiedRows uint64 `json:"verified_rows"`
	}{count}
	if err := json.NewEncoder(out).Encode(result); err != nil {
		return fmt.Errorf("write upgrade verification result: %w", err)
	}
	return nil
}
