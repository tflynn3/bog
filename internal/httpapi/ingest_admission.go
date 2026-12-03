package httpapi

import (
	"context"
	"os"
	"sync"
	"time"

	"bog/internal/store"
)

func (a *API) initIngest() {
	a.slots = make(chan struct{}, 16)
	a.fatal = func() { os.Exit(1) }
}

func (a *API) useProjectIngestAdmission(project *ProjectResources) {
	a.slots = project.ingestSlots
	a.ingestBytes = &project.ingestBytes
	a.fatal = project.uncertainAppend
}

// StandaloneIngestLimits bounds the number of admitted handlers and their
// combined request backing and decoder memory. Requests waiting for bytes
// hold a handler slot.
type StandaloneIngestLimits struct {
	Requests int
	Bytes    uint64
}

// ConfigureStandaloneIngest installs the standalone listener's ingest limits.
// Call during construction, before serving requests.
func (a *API) ConfigureStandaloneIngest(limits StandaloneIngestLimits) {
	a.slots = make(chan struct{}, limits.Requests)
	a.ingestBytes = nil
	a.standaloneIngest = &ingestByteAdmission{limit: limits.Bytes}
}

type ingestByteAdmission struct {
	mu       sync.Mutex
	limit    uint64
	used     uint64
	released chan struct{}
}

const ingestByteWait = time.Second

// Only requests with a known length can wait for bytes. The handler slot
// bounds the number of waiters and the deadline bounds how long they can
// occupy those slots behind slow clients.
func (b *ingestByteAdmission) reserve(ctx context.Context, charge uint64, knownLength bool) bool {
	if ctx.Err() != nil || charge > b.limit {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if charge > b.limit-b.used {
		if !knownLength {
			return false
		}
		wait, cancel := context.WithTimeout(ctx, ingestByteWait)
		defer cancel()
		for charge > b.limit-b.used {
			if b.released == nil {
				b.released = make(chan struct{})
			}
			released := b.released
			b.mu.Unlock()
			select {
			case <-released:
			case <-wait.Done():
			}
			b.mu.Lock()
			if wait.Err() != nil {
				return false
			}
		}
	}
	b.used += charge
	return true
}

func (b *ingestByteAdmission) release(charge uint64) {
	b.mu.Lock()
	b.used -= charge
	if b.released != nil {
		close(b.released)
		b.released = nil
	}
	b.mu.Unlock()
}

func standaloneIngestCharge(limit int, pooled bool) uint64 {
	backing := limit
	if pooled {
		backing = store.BatchBufferCapacity(limit)
	}
	// Decoding can keep copied line text, rows and record spans live, with
	// extra space for slice growth and per-record JSON scratch. A compact
	// record needs at least 39 wire bytes and a row and span use 48 bytes.
	// Include fixed headroom for the decoder's 1,024-entry initial estimate
	// when the payload contains mostly blank lines.
	const decodeHeadroom = 64 << 10
	return uint64(backing) + 8*uint64(limit) + decodeHeadroom
}
