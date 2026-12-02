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
	g, _, err := r.install(ctx, checkpoint.GenerationManifestName(id), func() (*os.File, os.FileInfo, error) {
		return openPinnedDirectory(dir)
	}, &id, false, nil)
	return g, err
}

func (r *Replacement) replace(ctx context.Context, name string, open directoryOpener) (Generation, error) {
	g, _, err := r.install(ctx, name, open, nil, false, nil)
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
	return r.install(ctx, name, func() (*os.File, os.FileInfo, error) { return openPinnedDirectory(dir) }, &id, true, nil)
}

// WithPreparedSelected verifies the successor under the caller's checkpoint
// publication lock. The caller pins it before selecting the WAL authority,
// then installs it once selection is durable, while excluding paired captures.
// A refusal releases any unused pin.
func (r *Replacement) WithPreparedSelected(ctx context.Context, dir *os.File, id GenerationID,
	selectAndInstall func(pin func() error, install func() Generation) error,
) error {
	_, _, err := r.install(ctx, checkpoint.GenerationManifestName(id), func() (*os.File, os.FileInfo, error) {
		return openPinnedDirectory(dir)
	}, &id, false, selectAndInstall)
	return err
}

func (r *Replacement) install(ctx context.Context, name string, open directoryOpener, expectedID *GenerationID, startup bool,
	selectAndInstall func(func() error, func() Generation) error,
) (_ Generation, _ bool, err error) {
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
	if startup && c.current != nil {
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
	var lock *os.File
	if selectAndInstall == nil {
		lock, err = checkpoint.LockPublication(dir, c.events || startup)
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
	}
	options := validationOptions{
		budget: c.budget, search: true, events: c.events, projector: c.projector, eventCache: c.eventCache,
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
	if expectedID != nil && next.info.ID != *expectedID {
		return Generation{}, false, fmt.Errorf("%w: generation manifest identity changed", ErrIntegrity)
	}
	next.dirInfo = info
	var noSpace bool
	pin := func() error {
		var pinErr error
		noSpace, pinErr = next.registerPin(ctx)
		if startup && noSpace {
			return nil
		}
		return pinErr
	}
	defer func() {
		if !installed && next.pin != nil {
			err = errors.Join(err, unlinkPin(dir, next.pin.Name()), next.pin.Close())
		}
	}()
	if err := ctx.Err(); err != nil {
		return Generation{}, false, err
	}
	var prev *generation
	install := func() Generation {
		c.mu.Lock()
		defer c.mu.Unlock()
		if noSpace {
			next.publicationLock, lock = lock, nil
		}
		next.refs.Store(1)
		next.charge = r.charge
		r.catalog, r.charge = nil, nil
		prev, c.current = c.current, next
		if c.mapping.cache != nil {
			c.mapping.segments = nil // The successor's sidecars were loaded during validation.
			c.mapping.count = next.info.EventSegments
		}
		installed = true
		return next.info
	}
	if selectAndInstall != nil {
		err = selectAndInstall(pin, install)
		if !installed {
			if err == nil {
				err = errors.New("prepared generation was not installed")
			}
			return Generation{}, false, err
		}
	} else {
		if err := pin(); err != nil {
			return Generation{}, false, err
		}
		if err := ctx.Err(); err != nil {
			return Generation{}, false, err
		}
		install()
	}
	if prev != nil {
		c.trackSuperseded(prev, next)
		err = errors.Join(err, prev.release())
	}
	return next.info, noSpace, err
}
