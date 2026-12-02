package history

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"strings"
	"sync/atomic"

	"bog/internal/checkpoint"
	"bog/internal/ingest"
)

const mappingCachePrefix = ".bog-mapping-events-"

// mappingCache stays live through all generations and readers using its
// sidecars. Each staged or pinned mapping occupies a generation budget slot.
type mappingCache struct {
	parent    *os.Root
	dir       *os.File
	name      string
	projector *ingest.EventProjector
	charge    *checkpoint.Reservation
	refs      atomic.Int64
}

func (c *mappingCache) retain() { c.refs.Add(1) }

func (c *mappingCache) release() error {
	if c == nil || c.refs.Add(-1) != 0 {
		return nil
	}
	removeErr := c.parent.RemoveAll(c.name)
	if removeErr == nil {
		c.charge.Release()
	}
	return errors.Join(removeErr, c.dir.Close(), c.parent.Close())
}

type mappingEvents struct {
	cache    *mappingCache
	segments []segmentEvents // nil when stored directly on the raw generation
	count    int
}

func (m mappingEvents) segment(s *segment, i int) segmentEvents {
	if m.segments != nil {
		return m.segments[i]
	}
	return s.events
}

// EventMapping is a prepared retained index for one pinned reader. Keep
// the reader live and exclude raw generation replacement through installation.
type EventMapping struct {
	events mappingEvents
}

func (r *Reader) BuildEventMapping(ctx context.Context, root *os.Root, budget *checkpoint.Budget, projector *ingest.EventProjector) (_ *EventMapping, err error) {
	r.mu.Lock()
	g := r.gen
	if g == nil {
		r.mu.Unlock()
		return nil, os.ErrClosed
	}
	g.refs.Add(1)
	r.mu.Unlock()
	defer func() { err = errors.Join(err, g.release()) }()

	cache, err := openMappingCache(ctx, root, budget, projector)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, cache.release())
		}
	}()
	events := mappingEvents{cache: cache, segments: make([]segmentEvents, len(g.segments))}
	// The mapping budget admits cache slots. Its files use the retained
	// storage staging budget, including when the cache lives on another member.
	builder := segmentIndexBuilder{projector: projector, nextOrdinal: g.info.Boundary.NextOrdinal, budget: g.stagingBudget}
	var data []byte
	for i, s := range g.segments {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if size := int(s.stat.Size()); cap(data) < size {
			data = make([]byte, size)
		}
		block := data[:s.stat.Size()]
		if err := s.readVerified(g.dir, block); err != nil {
			return nil, err
		}
		builder.reset()
		err := s.block.Walk(ctx, block, &builder.scratch, func(pos checkpoint.BlockPosition, row checkpoint.BlockRecord, line []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			builder.addEvent(pos, row, line)
			return nil
		})
		if err != nil {
			return nil, segmentError(s.name, err)
		}
		s.events = segmentEvents{}
		if err := builder.writeDerived(ctx, &s, cache.dir); err != nil {
			return nil, segmentError(s.name, err)
		}
		events.segments[i] = s.events
		if s.events.count != 0 {
			events.count++
		}
	}
	return &EventMapping{events: events}, nil
}

func openMappingCache(ctx context.Context, root *os.Root, budget *checkpoint.Budget, projector *ingest.EventProjector) (_ *mappingCache, err error) {
	var token [16]byte
	if _, err := rand.Read(token[:]); err != nil {
		return nil, err
	}
	name := mappingCachePrefix + hex.EncodeToString(token[:])
	charge, err := budget.Reserve(ctx, checkpoint.PinnedGenerations, 1)
	if err != nil {
		return nil, err
	}
	releaseCharge := true
	defer func() {
		if err != nil && releaseCharge {
			charge.Release()
		}
	}()
	parent, err := root.OpenRoot(".")
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, parent.Close())
		}
	}()
	if err := parent.Mkdir(name, 0700); err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			cleanup := parent.RemoveAll(name)
			releaseCharge = cleanup == nil
			err = errors.Join(err, cleanup)
		}
	}()
	if err := parent.Chmod(name, 0700); err != nil {
		return nil, err
	}
	dir, err := parent.Open(name)
	if err != nil {
		return nil, err
	}
	cache := &mappingCache{parent: parent, dir: dir, name: name, projector: projector, charge: charge}
	cache.retain()
	return cache, nil
}

// InstallMapping transfers a prepared event index while preserving the raw
// generation. The caller serializes it with checkpoint maintenance. The
// returned function releases the predecessor's owner reference outside the
// publication fence.
func (c *Catalog) InstallMapping(mapping *EventMapping) (segments int, release func() error) {
	c.replace.Lock()
	defer c.replace.Unlock()
	c.mu.Lock()
	defer c.mu.Unlock()
	old := c.mapping.cache
	c.mapping = mapping.events
	c.projector = c.mapping.cache.projector
	mapping.events = mappingEvents{}
	return c.mapping.count, old.release
}

func (m *EventMapping) Close() error {
	cache := m.events.cache
	m.events = mappingEvents{}
	return cache.release()
}

// PruneMappingEvents is called by the owner after raw generation reclamation.
func (c *Catalog) PruneMappingEvents(ctx context.Context, source *os.File) error {
	c.replace.Lock()
	defer c.replace.Unlock()
	if c.mapping.cache != nil {
		return pruneEventIndexes(ctx, c.mapping.cache.dir, source)
	}
	return nil
}

// RecoverMappingCaches discards unselected derived data under the directory
// owner lock. Restart rebuilds postings from raw storage and the durable rules.
func RecoverMappingCaches(ctx context.Context, root *os.Root) (err error) {
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, dir.Close()) }()
	for {
		entries, err := dir.ReadDir(32)
		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				return err
			}
			token, ok := strings.CutPrefix(entry.Name(), mappingCachePrefix)
			if ok && entry.IsDir() && len(token) == 32 && strings.Trim(token, "0123456789abcdef") == "" {
				if err := root.RemoveAll(entry.Name()); err != nil {
					return err
				}
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}
