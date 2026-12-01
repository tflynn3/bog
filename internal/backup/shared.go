package backup

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	strictjson "encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"syscall"
)

const (
	sharedManifest = "bog.shared-backup"
	sharedConfig   = "projects.json"
	maxProjects    = 8
	maxConfigBytes = 256 << 10
	maxMapping     = 1 << 20
	maxSharedMeta  = 64 << 10
)

// SharedVolume records the source volume identity at capture. Volumes are
// ordered with the original (or only) volume first and additional second.
type SharedVolume struct {
	Path       string   `json:"path"`
	Filesystem [2]int32 `json:"filesystem"`
	Inode      uint64   `json:"inode"`
}

// SharedProject holds caller-owned recovery views in volume order.
type SharedProject struct {
	ID    string
	Views []RecoveryView
}

// SharedSettings holds the private startup configuration and exact mapping
// files, keyed by project ID.
type SharedSettings struct {
	Config   []byte
	Mappings map[string][]byte
}

type sharedProjectRecord struct {
	ID      string    `json:"id"`
	Images  []Receipt `json:"images"`
	Mapping string    `json:"mapping_sha256,omitempty"`
}

type sharedRecord struct {
	Version  int                   `json:"version"`
	Volumes  []SharedVolume        `json:"volumes"`
	Projects []sharedProjectRecord `json:"projects"`
	Config   string                `json:"config_sha256"`
	Rows     uint64                `json:"rows"`
}

// ExportShared publishes one private bundle. The caller holds every view
// until export returns. The projects must be ordered by ascending ID.
func ExportShared(ctx context.Context, destination string, volumes []SharedVolume, projects []SharedProject, settings SharedSettings, maxSuffixBytes uint64) (Receipt, error) {
	record := sharedRecord{Version: 1, Volumes: volumes, Config: digestHex(settings.Config)}
	if len(settings.Config) == 0 || len(settings.Config) > maxConfigBytes || len(projects) == 0 || len(projects) > maxProjects ||
		len(volumes) == 0 || len(volumes) > 2 {
		return Receipt{}, corrupt("invalid shared backup inputs")
	}
	metadataByProject := make([][]metadata, len(projects))
	mappings := 0
	for i, project := range projects {
		if len(project.Views) != len(volumes) {
			return Receipt{}, corrupt("shared backup volume count differs for project")
		}
		entry := sharedProjectRecord{ID: project.ID}
		if mapping, ok := settings.Mappings[project.ID]; ok {
			if len(mapping) == 0 || len(mapping) > maxMapping {
				return Receipt{}, corrupt("invalid shared backup mapping size")
			}
			entry.Mapping = digestHex(mapping)
			mappings++
		}
		for _, view := range project.Views {
			m, err := recoveryViewMetadata(ctx, view, maxSuffixBytes)
			if err != nil {
				return Receipt{}, err
			}
			metadataByProject[i] = append(metadataByProject[i], m)
			entry.Images = append(entry.Images, newReceipt(m.committedOrdinal, sha256.Sum256(m.encode())))
			if m.committedOrdinal > ^uint64(0)-record.Rows {
				return Receipt{}, corrupt("shared backup row count overflow")
			}
			record.Rows += m.committedOrdinal
		}
		record.Projects = append(record.Projects, entry)
	}
	if err := record.validate(); err != nil {
		return Receipt{}, err
	}
	if mappings != len(settings.Mappings) {
		return Receipt{}, corrupt("mapping references an unknown project")
	}
	manifest, err := json.Marshal(record)
	if err != nil {
		return Receipt{}, err
	}
	if len(manifest) > maxSharedMeta {
		return Receipt{}, corrupt("shared backup manifest exceeds size limit")
	}
	err = publish(ctx, destination, func(stage *os.Root) error {
		if err := writeBytes(stage, sharedConfig, settings.Config); err != nil {
			return err
		}
		for i, project := range projects {
			if mapping, ok := settings.Mappings[project.ID]; ok {
				if err := writeBytes(stage, mappingName(project.ID), mapping); err != nil {
					return err
				}
			}
			for v, view := range project.Views {
				err := makeSharedDirectory(stage, sharedImageName(project.ID, v), func(dir *os.Root) error {
					return stageRecoveryView(ctx, dir, view, metadataByProject[i][v])
				})
				if err != nil {
					return fmt.Errorf("backup project %q volume %d: %w", project.ID, v, err)
				}
			}
		}
		return writeBytes(stage, sharedManifest, manifest)
	})
	if err != nil {
		return Receipt{}, err
	}
	return newReceipt(record.Rows, sha256.Sum256(manifest)), nil
}

func digestHex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func makeSharedDirectory(parent *os.Root, name string, fill func(*os.Root) error) (err error) {
	if err := parent.Mkdir(name, 0700); err != nil {
		return destinationError(err)
	}
	if err := parent.Chmod(name, 0700); err != nil {
		return destinationError(err)
	}
	dir, err := openSharedDirectory(parent, name)
	if err != nil {
		return destinationError(err)
	}
	defer func() { err = errors.Join(err, destinationError(dir.Close())) }()
	if err := fill(dir); err != nil {
		return err
	}
	return destinationError(syncDirectory(dir))
}

func openSharedDirectory(parent *os.Root, name string) (*os.Root, error) {
	info, err := parent.Lstat(name)
	if err != nil {
		return nil, err
	}
	if info.Mode() != os.ModeDir|0700 {
		return nil, corrupt("unsafe shared backup directory %q", name)
	}
	dir, err := parent.OpenRoot(name)
	if err != nil {
		return nil, err
	}
	opened, err := dir.Stat(".")
	if err != nil || !os.SameFile(info, opened) || info.Mode() != opened.Mode() {
		return nil, errors.Join(corrupt("shared backup directory changed during open"), err, dir.Close())
	}
	return dir, nil
}

func sharedImageName(id string, volume int) string {
	return fmt.Sprintf("image-%d-%s", volume, id)
}

func mappingName(id string) string { return "mappings-" + id + ".json" }

func (m sharedRecord) validate() error {
	if m.Version != 1 || len(m.Volumes) == 0 || len(m.Volumes) > 2 ||
		len(m.Projects) == 0 || len(m.Projects) > maxProjects || !lowerHex(m.Config, 64) {
		return corrupt("invalid shared backup manifest")
	}
	for _, volume := range m.Volumes {
		if !filepath.IsAbs(volume.Path) || filepath.Clean(volume.Path) != volume.Path || volume.Inode == 0 {
			return corrupt("invalid shared backup volume identity")
		}
	}
	if a := m.Volumes[0]; len(m.Volumes) == 2 {
		b := m.Volumes[1]
		if a.Path == b.Path || a.Filesystem == b.Filesystem && a.Inode == b.Inode {
			return corrupt("duplicate shared backup volume")
		}
	}
	var previous string
	var rows uint64
	for _, p := range m.Projects {
		if !validSharedProjectID(p.ID) || p.ID <= previous || len(p.Images) != len(m.Volumes) ||
			p.Mapping != "" && !lowerHex(p.Mapping, 64) {
			return corrupt("invalid shared backup project record")
		}
		previous = p.ID
		for _, image := range p.Images {
			if !lowerHex(image.RecoveryPoint, 64) || image.Rows > ^uint64(0)-rows {
				return corrupt("invalid shared backup image receipt")
			}
			rows += image.Rows
		}
	}
	if rows != m.Rows {
		return corrupt("shared backup row count differs from image receipts")
	}
	return nil
}

func validSharedProjectID(id string) bool {
	if len(id) == 0 || len(id) > 64 {
		return false
	}
	for i, c := range id {
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || i > 0 && (c == '-' || c == '_')) {
			return false
		}
	}
	return true
}

// SharedBundle pins a private shared bundle directory for verification or
// materialization. The bundle must remain immutable while open.
type SharedBundle struct {
	root     *os.Root
	record   sharedRecord
	receipt  Receipt
	settings SharedSettings
}

// OpenShared returns nil for a legacy bundle. A shared bundle's manifest,
// directory layout, and private settings are verified before it is returned.
func OpenShared(path string) (_ *SharedBundle, err error) {
	root, err := os.OpenRoot(path)
	if err != nil {
		return nil, err
	}
	keep := false
	defer func() {
		if !keep {
			err = errors.Join(err, root.Close())
		}
	}()
	if _, err := root.Lstat(sharedManifest); errors.Is(err, os.ErrNotExist) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	info, err := root.Stat(".")
	if err != nil {
		return nil, err
	}
	if info.Mode() != os.ModeDir|0700 {
		return nil, corrupt("shared backup directory must have mode 0700")
	}
	data, err := readSharedFile(root, sharedManifest, maxSharedMeta)
	if err != nil {
		return nil, err
	}
	var record sharedRecord
	if err := strictjson.Unmarshal(data, &record, strictjson.RejectUnknownMembers(true)); err != nil {
		return nil, corrupt("invalid shared backup manifest JSON")
	}
	if err := record.validate(); err != nil {
		return nil, err
	}
	canonical, err := json.Marshal(record)
	if err != nil {
		return nil, err
	}
	if !slices.Equal(data, canonical) {
		return nil, corrupt("noncanonical shared backup manifest")
	}
	settings := SharedSettings{Mappings: make(map[string][]byte)}
	settings.Config, err = readSharedFile(root, sharedConfig, maxConfigBytes)
	if err != nil {
		return nil, err
	}
	if digestHex(settings.Config) != record.Config {
		return nil, corrupt("shared backup configuration digest differs")
	}
	files := 2
	for _, p := range record.Projects {
		files += len(p.Images)
		if p.Mapping == "" {
			continue
		}
		mapping, err := readSharedFile(root, mappingName(p.ID), maxMapping)
		if err != nil {
			return nil, err
		}
		if digestHex(mapping) != p.Mapping {
			return nil, corrupt("shared backup mapping digest differs")
		}
		settings.Mappings[p.ID] = mapping
		files++
	}
	dir, err := root.Open(".")
	if err != nil {
		return nil, err
	}
	names, readErr := dir.Readdirnames(files + 1)
	if err := errors.Join(unexpectedDirRead(readErr), dir.Close()); err != nil {
		return nil, err
	}
	if len(names) != files {
		return nil, corrupt("unexpected shared backup entry count")
	}
	keep = true
	return &SharedBundle{root, record, newReceipt(record.Rows, sha256.Sum256(data)), settings}, nil
}

func readSharedFile(root *os.Root, name string, limit int64) ([]byte, error) {
	f, err := root.OpenFile(name, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	if info.Mode() != 0600 {
		return nil, errors.Join(corrupt("unsafe shared backup file %q", name), f.Close())
	}
	return readLimited(f, limit)
}

func (b *SharedBundle) Close() error             { return b.root.Close() }
func (b *SharedBundle) Settings() SharedSettings { return b.settings }
func (b *SharedBundle) VolumeCount() int         { return len(b.record.Volumes) }
func (b *SharedBundle) Receipt() Receipt         { return b.receipt }

// SourceVolumes returns a copy of the source identities in manifest order.
func (b *SharedBundle) SourceVolumes() []SharedVolume { return slices.Clone(b.record.Volumes) }

// ProjectRows returns the manifest's local committed ordinal for an image.
// Verify or materialize the image before relying on this count.
func (b *SharedBundle) ProjectRows(id string, volume int) (uint64, bool) {
	if volume >= 0 && volume < b.VolumeCount() {
		for _, p := range b.record.Projects {
			if p.ID == id {
				return p.Images[volume].Rows, true
			}
		}
	}
	return 0, false
}

func (b *SharedBundle) Projects() []string {
	ids := make([]string, 0, len(b.record.Projects))
	for _, p := range b.record.Projects {
		ids = append(ids, p.ID)
	}
	return ids
}

func (b *SharedBundle) Verify(ctx context.Context) error {
	for _, p := range b.record.Projects {
		for v := range p.Images {
			if _, err := b.verifyOrCopyImage(ctx, p, v, nil); err != nil {
				return err
			}
		}
	}
	return ctx.Err()
}

// MaterializeVolume fills an empty namespace with verified images in private
// project subdirectories. The returned counts are the local ordinal cutoffs.
func (b *SharedBundle) MaterializeVolume(ctx context.Context, volume int, namespace *os.Root) (map[string]uint64, error) {
	if volume < 0 || volume >= b.VolumeCount() {
		return nil, errors.New("unknown shared backup volume")
	}
	cutoffs := make(map[string]uint64, len(b.record.Projects))
	for _, p := range b.record.Projects {
		err := makeSharedDirectory(namespace, p.ID, func(dst *os.Root) error {
			rows, err := b.verifyOrCopyImage(ctx, p, volume, dst)
			if err == nil {
				cutoffs[p.ID] = rows
			}
			return err
		})
		if err != nil {
			return nil, fmt.Errorf("materialize project %q volume %d: %w", p.ID, volume, err)
		}
	}
	return cutoffs, nil
}

func (b *SharedBundle) verifyOrCopyImage(ctx context.Context, p sharedProjectRecord, volume int, dst *os.Root) (_ uint64, err error) {
	src, err := openSharedDirectory(b.root, sharedImageName(p.ID, volume))
	if err != nil {
		return 0, err
	}
	defer func() { err = errors.Join(err, src.Close()) }()
	if dst == nil {
		return verifySharedImage(ctx, src, p.Images[volume])
	}
	img, err := copyVerifiedImage(ctx, src, dst)
	if err != nil {
		return 0, err
	}
	if !img.v2 || img.receipt() != p.Images[volume] {
		return 0, corrupt("shared backup image does not match its receipt")
	}
	return img.recoveredOrdinal, nil
}

// VerifyMaterializedVolume checks staged or installed images during retry.
func (b *SharedBundle) VerifyMaterializedVolume(ctx context.Context, volume int, namespace *os.Root) (map[string]uint64, error) {
	if volume < 0 || volume >= b.VolumeCount() {
		return nil, errors.New("unknown shared backup volume")
	}
	dir, err := namespace.Open(".")
	if err != nil {
		return nil, err
	}
	names, readErr := dir.Readdirnames(len(b.record.Projects) + 1)
	if err := errors.Join(unexpectedDirRead(readErr), dir.Close()); err != nil {
		return nil, err
	}
	if len(names) != len(b.record.Projects) {
		return nil, corrupt("unexpected restored project namespace entry count")
	}
	cutoffs := make(map[string]uint64, len(b.record.Projects))
	for _, p := range b.record.Projects {
		rows, err := verifyMaterializedImage(ctx, namespace, p.ID, p.Images[volume])
		if err != nil {
			return nil, err
		}
		cutoffs[p.ID] = rows
	}
	return cutoffs, nil
}

func verifyMaterializedImage(ctx context.Context, namespace *os.Root, id string, want Receipt) (_ uint64, err error) {
	dir, err := openSharedDirectory(namespace, id)
	if err != nil {
		return 0, err
	}
	defer func() { err = errors.Join(err, dir.Close()) }()
	return verifySharedImage(ctx, dir, want)
}

func verifySharedImage(ctx context.Context, root *os.Root, want Receipt) (uint64, error) {
	img, _, err := verifyImage(ctx, root)
	if err != nil {
		return 0, err
	}
	if !img.v2 || img.receipt() != want {
		return 0, corrupt("shared backup image does not match its receipt")
	}
	return img.recoveredOrdinal, nil
}
