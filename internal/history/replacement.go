package history

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"syscall"

	"bog/internal/checkpoint"
)

type directoryOpener func() (*os.File, os.FileInfo, error)

// Replacement owns a reserved generation slot until Close or successful
// installation. A failed installation leaves the reservation available for retry.
type Replacement struct {
	mu      sync.Mutex
	catalog *Catalog
	charge  *checkpoint.Reservation
}

// ReserveReplacement admits a successor before its manifest is published.
// The owner serializes publication and catalog activation under its own lock.
func (c *Catalog) ReserveReplacement(ctx context.Context) (*Replacement, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, os.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ticket := &Replacement{catalog: c}
	if c.budget != nil {
		var err error
		ticket.charge, err = c.budget.Reserve(ctx, checkpoint.PinnedGenerations, 1)
		if err != nil {
			return nil, err
		}
	}
	return ticket, nil
}

// Close releases an unused slot. It is safe to call more than once.
func (r *Replacement) Close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.charge != nil {
		r.charge.Release()
	}
	r.catalog, r.charge = nil, nil
}

// ReplacePinned validates the durable successor, pins it and installs it for
// new captures. A populated Generation means installation succeeded even if
// releasing the previous generation or closing the lock reports an error.
func (r *Replacement) ReplacePinned(ctx context.Context, dir *os.File) (Generation, error) {
	return r.replace(ctx, manifestName, func() (*os.File, os.FileInfo, error) { return openPinnedDirectory(dir) })
}

// ReplaceSelected installs the generation named by the durable runtime selector.
func (r *Replacement) ReplaceSelected(ctx context.Context, dir *os.File, id GenerationID) (Generation, error) {
	return r.replace(ctx, checkpoint.GenerationManifestName(id), func() (*os.File, os.FileInfo, error) {
		return openPinnedDirectory(dir)
	})
}

func (r *Replacement) replace(ctx context.Context, name string, open directoryOpener) (Generation, error) {
	g, _, err := r.install(ctx, name, open, nil)
	return g, err
}

// InstallStartup installs the generation selected and validated by the caller
// during WAL recovery. On a clean pin allocation failure due to ENOSPC, it
// transfers the exclusive publication lock to the generation and returns
// lockPinned=true. The caller must defer publication and reclamation until
// PromoteStartupPin completes. Closing the catalog retires the generation,
// and the last reference releases either kind of pin.
func (c *Catalog) InstallStartup(ctx context.Context, dir *os.File, id GenerationID, ordinary bool) (Generation, bool, error) {
	r, err := c.ReserveReplacement(ctx)
	if err != nil {
		return Generation{}, false, err
	}
	defer r.Close()
	name := checkpoint.GenerationManifestName(id)
	if ordinary {
		name = manifestName
	}
	return r.install(ctx, name, func() (*os.File, os.FileInfo, error) { return openPinnedDirectory(dir) }, &id)
}

func (r *Replacement) install(ctx context.Context, name string, open directoryOpener, startupID *GenerationID) (_ Generation, _ bool, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	c := r.catalog
	if c == nil {
		return Generation{}, false, os.ErrClosed
	}
	c.replace.Lock()
	defer c.replace.Unlock()
	if c.closed {
		return Generation{}, false, os.ErrClosed
	}
	if c.current != nil && c.current.publicationLock != nil {
		return Generation{}, false, syscall.EWOULDBLOCK
	}
	if startupID != nil && c.current != nil {
		return Generation{}, false, errors.New("startup generation already installed")
	}
	if err := ctx.Err(); err != nil {
		return Generation{}, false, err
	}
	dir, info, err := open()
	if err != nil {
		return Generation{}, false, err
	}
	installed := false
	defer func() {
		if !installed {
			err = errors.Join(err, dir.Close())
		}
	}()
	lock, err := checkpoint.LockPublication(dir, c.events || startupID != nil)
	if err != nil {
		return Generation{}, false, err
	}
	defer func() {
		if lock != nil {
			err = errors.Join(err, lock.Close())
		}
	}()
	if err := checkpoint.CheckPublication(dir); err != nil {
		return Generation{}, false, err
	}
	options := validationOptions{
		search: true, events: c.events, projector: c.projector, eventCache: c.eventCache,
	}
	if cache := c.mapping.cache; cache != nil {
		options.eventDir, options.eventCache = cache.dir, nil
	}
	next, _, err := loadGeneration(ctx, dir, name, options)
	if err != nil {
		return Generation{}, false, err
	}
	defer func() {
		if !installed {
			next.releaseRequestIndexes()
		}
	}()
	if startupID != nil && next.info.ID != *startupID {
		return Generation{}, false, fmt.Errorf("%w: startup manifest identity changed", ErrIntegrity)
	}
	next.dirInfo = info
	noSpace, pinErr := next.registerPin(ctx)
	if pinErr != nil && (startupID == nil || !noSpace) {
		return Generation{}, false, pinErr
	}
	c.mu.Lock()
	if err := ctx.Err(); err != nil {
		c.mu.Unlock()
		if next.pin != nil {
			err = errors.Join(err, unlinkPin(dir, next.pin.Name()), next.pin.Close())
		}
		return Generation{}, false, err
	}
	if noSpace {
		next.publicationLock, lock = lock, nil
	}
	next.refs.Store(1)
	next.charge = r.charge
	r.catalog, r.charge = nil, nil
	prev := c.current
	c.current = next
	if c.mapping.cache != nil {
		c.mapping.segments = nil // The successor's sidecars were loaded during validation.
		c.mapping.count = next.info.EventSegments
	}
	installed = true
	c.mu.Unlock()
	if prev != nil {
		c.trackSuperseded(prev, next)
		err = prev.release()
	}
	return next.info, noSpace, err
}
