package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"bog/internal/backup"
)

func runPrepareUpgrade(ctx context.Context, args []string, stdout, stderr io.Writer) (int, error) {
	fs := flag.NewFlagSet("bog prepare-upgrade", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	bundle := fs.String("backup", "", "shared backup bundle directory")
	work := fs.String("work-dir", "", "existing empty private rehearsal directory")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fs.SetOutput(stderr)
			fs.Usage()
			return 0, nil
		}
		return 2, err
	}
	if fs.NArg() != 0 {
		return 2, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	if *bundle == "" || *work == "" {
		return 2, errors.New("-backup and -work-dir are required")
	}

	receipt, err := prepareUpgrade(ctx, *bundle, *work)
	if err != nil {
		return 1, err
	}
	if err := ctx.Err(); err != nil {
		return 1, err
	}
	if err := json.NewEncoder(stdout).Encode(receipt); err != nil {
		return 1, fmt.Errorf("write upgrade receipt: %w", err)
	}
	return 0, nil
}

type preparedUpgradeReceipt struct {
	upgradeReceipt
	CandidateSHA256 string `json:"candidate_sha256"`
}

func prepareUpgrade(ctx context.Context, bundlePath, workPath string) (_ preparedUpgradeReceipt, err error) {
	if err := ctx.Err(); err != nil {
		return preparedUpgradeReceipt{}, err
	}
	// Hash the running executable through a pinned descriptor, not its pathname.
	executable, err := os.Open("/proc/self/exe")
	if err != nil {
		return preparedUpgradeReceipt{}, fmt.Errorf("open candidate executable: %w", err)
	}
	defer func() { err = errors.Join(err, executable.Close()) }()
	info, err := executable.Stat()
	if err != nil {
		return preparedUpgradeReceipt{}, fmt.Errorf("stat candidate executable: %w", err)
	}
	if !info.Mode().IsRegular() {
		return preparedUpgradeReceipt{}, errors.New("candidate executable is not a regular file")
	}
	candidate, err := rangeDigest(executable, 0, info.Size())
	if err != nil {
		return preparedUpgradeReceipt{}, fmt.Errorf("hash candidate executable: %w", err)
	}
	// Pin the bundle we checked for overlap and use that same directory for
	// verified materialization even if its supplied pathname is retargeted.
	dir, err := os.OpenFile(bundlePath, os.O_RDONLY|syscall.O_DIRECTORY, 0)
	if err != nil {
		return preparedUpgradeReceipt{}, fmt.Errorf("open shared backup: %w", err)
	}
	defer func() { err = errors.Join(err, dir.Close()) }()
	bundleSource := pinnedFollowerDirectory(dir)
	bundleCanonical, err := canonicalVolumePath(bundleSource)
	if err != nil {
		return preparedUpgradeReceipt{}, fmt.Errorf("resolve shared backup: %w", err)
	}
	bundle, err := backup.OpenShared(bundleSource)
	if err != nil {
		return preparedUpgradeReceipt{}, fmt.Errorf("validate shared backup: %w", err)
	}
	if bundle == nil {
		return preparedUpgradeReceipt{}, errors.New("prepare-upgrade requires a shared backup bundle")
	}
	defer func() { err = errors.Join(err, bundle.Close()) }()
	file, err := validateSharedSettings(bundle)
	if err != nil {
		return preparedUpgradeReceipt{}, fmt.Errorf("validate shared backup settings: %w", err)
	}

	// Keep O_NOFOLLOW effective with a trailing slash and preserve the
	// kernel's resolution of parent components through symlinks.
	if trimmed := strings.TrimRight(workPath, "/"); trimmed != "" {
		workPath = trimmed
	}
	work, err := os.OpenFile(workPath, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return preparedUpgradeReceipt{}, fmt.Errorf("open -work-dir: %w", err)
	}
	defer func() { err = errors.Join(err, work.Close()) }()
	volumes := bundle.SourceVolumes()
	if err := checkUpgradeWorkDirectory(work, bundleCanonical, volumes); err != nil {
		return preparedUpgradeReceipt{}, fmt.Errorf("validate -work-dir: %w", err)
	}
	root, err := os.OpenRoot(pinnedFollowerDirectory(work))
	if err != nil {
		return preparedUpgradeReceipt{}, fmt.Errorf("pin -work-dir: %w", err)
	}
	defer func() { err = errors.Join(err, root.Close()) }()
	if err := ctx.Err(); err != nil {
		return preparedUpgradeReceipt{}, err
	}

	scratch, err := os.MkdirTemp(pinnedFollowerDirectory(work), "bog-prepare-upgrade-")
	if err != nil {
		return preparedUpgradeReceipt{}, fmt.Errorf("create upgrade scratch: %w", err)
	}
	name := filepath.Base(scratch)
	defer func() {
		if cleanupErr := root.RemoveAll(name); cleanupErr != nil {
			err = errors.Join(err, fmt.Errorf("remove upgrade scratch: %w", cleanupErr))
		}
	}()
	if err := root.Chmod(name, 0700); err != nil {
		return preparedUpgradeReceipt{}, fmt.Errorf("set upgrade scratch permissions: %w", err)
	}
	primary, extra := filepath.Join(scratch, "primary"), ""
	if len(volumes) == 2 {
		extra = filepath.Join(scratch, "additional")
	}
	if err := restoreShared(ctx, bundle, file, bundleCanonical, primary, extra, nil); err != nil {
		return preparedUpgradeReceipt{}, fmt.Errorf("restore upgrade rehearsal: %w", err)
	}
	digest, err := rehearseSharedUpgrade(ctx, bundle, primary, extra)
	if err != nil {
		return preparedUpgradeReceipt{}, fmt.Errorf("recover upgrade rehearsal: %w", err)
	}
	return preparedUpgradeReceipt{
		upgradeReceipt: upgradeReceipt{
			Version:        2,
			Receipt:        bundle.Receipt(),
			SourceVolumes:  volumes,
			SettingsSHA256: digest,
		},
		CandidateSHA256: fmt.Sprintf("%x", candidate),
	}, nil
}

func checkUpgradeWorkDirectory(work *os.File, bundlePath string, volumes []backup.SharedVolume) error {
	info, err := work.Stat()
	if err != nil {
		return err
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || stat.Uid != uint32(os.Geteuid()) || info.Mode() != os.ModeDir|0700 {
		return errors.New("work directory must be service-owned and mode 0700")
	}
	workPath, err := canonicalVolumePath(pinnedFollowerDirectory(work))
	if err != nil {
		return err
	}
	mounts, err := readUpgradeMounts()
	if err != nil {
		return fmt.Errorf("read mount topology: %w", err)
	}
	if err := checkUpgradeTree(workPath, bundlePath, mounts); err != nil {
		return fmt.Errorf("backup bundle: %w", err)
	}
	for _, volume := range volumes {
		if err := checkUpgradeTree(workPath, volume.Path, mounts); err != nil {
			return fmt.Errorf("source volume: %w", err)
		}
	}
	// The recorded source paths can be absent or retargeted. Compare the
	// captured identities with the work directory and each of its ancestors.
	for path := workPath; ; path = filepath.Dir(path) {
		var st syscall.Stat_t
		if err := syscall.Stat(path, &st); err != nil {
			return err
		}
		for _, volume := range volumes {
			if st.Ino != volume.Inode {
				continue
			}
			var fs syscall.Statfs_t
			if err := syscall.Statfs(path, &fs); err != nil {
				return err
			}
			if fs.Fsid.X__val == volume.Filesystem {
				return errors.New("work directory overlaps a recorded source volume")
			}
		}
		if path == filepath.Dir(path) {
			break
		}
	}
	names, err := work.Readdirnames(1)
	if err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	if len(names) != 0 {
		return errors.New("work directory must be empty")
	}
	return nil
}

func checkUpgradeTree(work, target string, mounts []upgradeMount) error {
	overlap := errors.New("work directory must be in a separate directory tree")
	if !separateProjectVolumes(work, target) || upgradeMountOverlap(work, target, mounts) {
		return overlap
	}
	resolved, err := canonicalVolumePath(target)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !separateProjectVolumes(work, resolved) || upgradeMountOverlap(work, resolved, mounts) {
		return overlap
	}
	return nil
}

type upgradeMount struct {
	device, root, point string
}

func readUpgradeMounts() (_ []upgradeMount, err error) {
	f, err := os.Open("/proc/self/mountinfo")
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	return parseUpgradeMounts(f)
}

func parseUpgradeMounts(r io.Reader) ([]upgradeMount, error) {
	unescape := strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 4096), 1<<20)
	var mounts []upgradeMount
	for scanner.Scan() {
		fields := strings.Split(scanner.Text(), " ")
		if len(fields) < 10 || !filepath.IsAbs(fields[3]) || !filepath.IsAbs(fields[4]) {
			return nil, errors.New("invalid mountinfo entry")
		}
		mounts = append(mounts, upgradeMount{fields[2], unescape.Replace(fields[3]), unescape.Replace(fields[4])})
	}
	return mounts, scanner.Err()
}

// Mount roots locate directories relative to a filesystem's root. Compare
// those paths as well as the namespace paths to catch bind-mounted subtrees.
func upgradeMountOverlap(work, protected string, mounts []upgradeMount) bool {
	workMounts := upgradeTreeMounts(work, mounts)
	for _, protectedMount := range upgradeTreeMounts(protected, mounts) {
		for _, workMount := range workMounts {
			if workMount.device == protectedMount.device && !separateProjectVolumes(workMount.root, protectedMount.root) {
				return true
			}
		}
	}
	return false
}

func upgradeTreeMounts(tree string, mounts []upgradeMount) []upgradeMount {
	var locations []upgradeMount
	var covering upgradeMount
	for _, mount := range mounts {
		switch {
		case tree == mount.point || strings.HasPrefix(tree, strings.TrimRight(mount.point, "/")+"/"):
			if len(mount.point) >= len(covering.point) {
				covering = mount
			}
		case strings.HasPrefix(mount.point, strings.TrimRight(tree, "/")+"/"):
			locations = append(locations, mount)
		}
	}
	if covering.point != "" {
		suffix := strings.TrimPrefix(tree, covering.point)
		covering.root = filepath.Join(covering.root, suffix)
		locations = append(locations, covering)
	}
	return locations
}

func rehearseSharedUpgrade(ctx context.Context, bundle *backup.SharedBundle, primary, extra string) (_ string, err error) {
	cfg, err := loadProjectConfig(filepath.Join(primary, restoredConfig))
	if err != nil {
		return "", err
	}
	projectors, _, err := loadProjectProjectors(cfg)
	if err != nil {
		return "", err
	}
	storage, err := openProjectVolumes(ctx, primary, extra, cfg.ids, projectors)
	if err != nil {
		return "", err
	}
	defer func() {
		// No maintenance, requests or followers were started. Drain using
		// a fresh context even if the rehearsal was canceled.
		err = errors.Join(err, closeUpgradeRehearsal(storage))
	}()
	for i, id := range cfg.ids {
		project := storage.projects[i]
		owners := []*retained{project.active}
		if project.original != nil {
			owners = []*retained{project.original, project.active}
		}
		if len(owners) != bundle.VolumeCount() {
			return "", fmt.Errorf("project %q: recovered volume count differs from backup", id)
		}
		for volume, owner := range owners {
			if err := ctx.Err(); err != nil {
				return "", err
			}
			want, ok := bundle.ProjectRows(id, volume)
			got, err := retainedNextOrdinal(ctx, owner)
			if err != nil {
				return "", fmt.Errorf("project %q volume %d: read recovered ordinal: %w", id, volume, err)
			}
			if !ok || got != want {
				return "", fmt.Errorf("project %q volume %d: recovered %d rows, backup records %d", id, volume, got, want)
			}
		}
	}
	return upgradeSettingsDigest(cfg.data, projectors)
}

func closeUpgradeRehearsal(storage *projectStorage) error {
	err := storage.close(context.Background())
	if err == nil {
		return nil
	}
	// Runtime drain retains locks after an error. This private rehearsal
	// has no serving users and owns disposable copies, so release them.
	for _, project := range storage.projects {
		for _, owner := range []*retained{project.original, project.active} {
			if owner != nil {
				err = errors.Join(err, owner.catalog.Close(), owner.closeHistoricalEventCache(), owner.wal.Close())
			}
		}
	}
	if storage.additional != nil {
		err = errors.Join(err, storage.additional.owner.Close())
	}
	return errors.Join(err, storage.primary.owner.Close())
}
