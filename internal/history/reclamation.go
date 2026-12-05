package history

import (
	"context"
	"errors"
	"os"
	"syscall"

	"bog/internal/checkpoint"
)

type retiredDirectory struct {
	info     os.FileInfo
	segments map[string]os.FileInfo
}

// ArchiveRetirementsMayBePending lets a caller schedule reclamation after
// releasing a reader without waiting for catalog replacement or reclamation.
// If a pass is already in flight it may have observed the released pin, so
// allow the caller to schedule another pass.
func (c *Catalog) ArchiveRetirementsMayBePending() bool {
	if !c.replace.TryLock() {
		return true
	}
	defer c.replace.Unlock()
	return c.archive != nil && len(c.retired) != 0
}

func (c *Catalog) trackRetired(g *generation) {
	c.trackSuperseded(g, nil)
}

// A shared file will become a retirement candidate when the generation
// that stops referencing it is installed. Keep only disappeared names
// here, so an append-only replacement at the ceiling does not fill the
// candidate table with the entire still-live manifest.
func (c *Catalog) trackSuperseded(g, successor *generation) {
	if len(g.segments) == 0 {
		return
	}
	var retained map[string]struct{}
	if successor != nil && os.SameFile(g.dirInfo, successor.dirInfo) {
		retained = make(map[string]struct{}, len(successor.segments))
		for _, s := range successor.segments {
			if s.remote == nil {
				retained[s.name] = struct{}{}
			}
		}
	}
	i := c.retiredIndex(g.dirInfo)
	for _, s := range g.segments {
		if s.remote != nil {
			continue
		}
		if _, shared := retained[s.name]; shared {
			continue
		}
		if i < 0 {
			i = len(c.retired)
			c.retired = append(c.retired, retiredDirectory{info: g.dirInfo, segments: make(map[string]os.FileInfo)})
		}
		c.retired[i].segments[s.name] = s.stat
	}
}

func (c *Catalog) retiredIndex(info os.FileInfo) int {
	for i, d := range c.retired {
		if os.SameFile(d.info, info) {
			return i
		}
	}
	return -1
}

// Reclaim removes retired segments previously observed by this catalog after
// validating the authoritative checkpoint under the exclusive publication lock.
// A shared segment or one with live readers remains eligible for a later call.
// It is safe to call after Close, including while retired readers are draining.
func (c *Catalog) Reclaim(ctx context.Context, path string) error {
	return c.reclaim(ctx, manifestName, func() (*os.File, os.FileInfo, error) { return openDirectory(path) })
}

// ReclaimPinned is Reclaim using the caller's pinned directory.
func (c *Catalog) ReclaimPinned(ctx context.Context, dir *os.File) error {
	return c.reclaim(ctx, manifestName, func() (*os.File, os.FileInfo, error) { return openPinnedDirectory(dir) })
}

// ReclaimSelected protects the generation named by the live selector.
func (c *Catalog) ReclaimSelected(ctx context.Context, dir *os.File, id GenerationID) error {
	return c.reclaim(ctx, checkpoint.GenerationManifestName(id), func() (*os.File, os.FileInfo, error) {
		return openPinnedDirectory(dir)
	})
}

// RegisterRetired reconstructs the cleanup inventory for a predecessor named
// by a selected generation. A missing segment can be a completed unlink from
// an interrupted cleanup. A present segment must still match the manifest.
func (c *Catalog) RegisterRetired(ctx context.Context, dir *os.File, id GenerationID) error {
	c.replace.Lock()
	defer c.replace.Unlock()
	if c.current == nil {
		return os.ErrClosed
	}
	info, err := dir.Stat()
	if err != nil {
		return err
	}
	m, _, err := readManifest(dir, checkpoint.GenerationManifestName(id))
	if err != nil {
		return err
	}
	current := make(map[string]bool, len(c.current.segments))
	for _, s := range c.current.segments {
		current[s.name] = true
	}
	index := c.retiredIndex(info)
	var buf []byte
	for _, entry := range m.Segments {
		if err := ctx.Err(); err != nil {
			return err
		}
		if current[entry.Name] {
			continue
		}
		f, stat, err := openRegular(dir, entry.Name)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if err := f.Close(); err != nil {
			return err
		}
		if cap(buf) < int(entry.Size) {
			buf = make([]byte, entry.Size)
		}
		sum, _ := parseDigest(entry.SHA256)
		s := segment{name: entry.Name, digest: sum, stat: stat}
		if err := s.readVerified(dir, buf[:entry.Size]); err != nil {
			return err
		}
		if index < 0 {
			index = len(c.retired)
			c.retired = append(c.retired, retiredDirectory{info: info, segments: make(map[string]os.FileInfo)})
		}
		c.retired[index].segments[s.name] = s.stat
	}
	return nil
}

func (c *Catalog) reclaim(ctx context.Context, selected string, open directoryOpener) (err error) {
	c.replace.Lock()
	defer c.replace.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	dir, info, err := open()
	if err != nil {
		return err
	}
	i := c.retiredIndex(info)
	var finished []string
	defer func() {
		err = errors.Join(err, dir.Close())
		if err == nil && len(finished) != 0 {
			c.finishReclamation(i, finished)
		}
	}()
	if i < 0 {
		return nil
	}
	candidates := c.retired[i].segments
	lock, err := checkpoint.LockPublication(dir, true)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, lock.Close()) }()
	if err := checkpoint.CheckPublication(dir); err != nil {
		return err
	}
	m, id, err := readManifest(dir, selected)
	if err != nil {
		return err
	}
	protected := make(map[string]bool, len(candidates))
	dirty, err := protectPinned(ctx, dir, candidates, protected)
	defer func() {
		if dirty {
			err = errors.Join(err, dir.Sync())
		}
	}()
	if err != nil || c.archive != nil && len(protected) == len(candidates) {
		return err
	}
	// Archive publication can leave a cursor pinning every candidate.
	// Validate selected data when at least one such candidate can drain.
	current, err := validateGeneration(ctx, dir, m, id, validationOptions{archive: c.archive})
	if err != nil {
		return err
	}
	defer current.releaseRequestIndexes()
	if c.archive != nil && current.remoteRows != c.archive.rows {
		return corrupt(selected, "placement references runs outside the selected checkpoint")
	}
	for _, s := range current.segments {
		if _, retired := candidates[s.name]; retired && s.remote == nil {
			protected[s.name] = true
		}
	}
	for name, expected := range candidates {
		if err := ctx.Err(); err != nil {
			return err
		}
		if protected[name] {
			continue
		}
		complete, err := reclaimSegment(dir, name, expected)
		if complete {
			finished = append(finished, name)
			// Sync even an already absent candidate. A preceding pass may
			// have removed it and failed before making the unlink durable.
			dirty = true
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// Keep the inventory after a partial failure so the next pass can finish
// before the owner prunes sidecars.
func (c *Catalog) finishReclamation(i int, finished []string) {
	candidates := c.retired[i].segments
	for _, name := range finished {
		delete(candidates, name)
	}
	if len(candidates) == 0 {
		last := len(c.retired) - 1
		c.retired[i] = c.retired[last]
		c.retired[last] = retiredDirectory{}
		c.retired = c.retired[:last]
	}
}

func reclaimSegment(dir *os.File, name string, expected os.FileInfo) (complete bool, err error) {
	f, info, err := openRegular(dir, name)
	if errors.Is(err, os.ErrNotExist) {
		// The retired file has already been removed.
		return true, nil
	}
	if err != nil {
		return false, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	if !sameSegment(expected, info) {
		return true, nil
	}
	// Older readers pin segment inodes directly.
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return false, nil
		}
		return false, err
	}
	if err := unlinkat(int(dir.Fd()), name); err != nil {
		return false, err
	}
	return true, nil
}
