package history

import "time"

// A scan cache can survive a verified append-only installation if all of
// the new segments are outside its window. Keep a bounded list of recent
// installations. The identities are channels only and never pin storage.
const scanCacheVersionLimit = 8

type scanCacheVersions struct {
	base    <-chan struct{}
	updates []scanCacheUpdate
}

type scanCacheUpdate struct {
	lo, hi  time.Time // Inclusive envelope of the added segments.
	version <-chan struct{}
}

func appendScanCacheVersion(prev *generation, version <-chan struct{}, added []segment) *scanCacheVersions {
	base := prev.info.Drained
	var previous []scanCacheUpdate
	if prev.scanCache != nil {
		base, previous = prev.scanCache.base, prev.scanCache.updates
	}
	if len(previous) == scanCacheVersionLimit {
		base, previous = previous[0].version, previous[1:]
	}
	updates := make([]scanCacheUpdate, len(previous)+1)
	copy(updates, previous)
	update := scanCacheUpdate{lo: added[0].lo, hi: added[0].hi, version: version}
	for i := 1; i < len(added); i++ {
		s := &added[i]
		if s.lo.Before(update.lo) {
			update.lo = s.lo
		}
		if s.hi.After(update.hi) {
			update.hi = s.hi
		}
	}
	updates[len(previous)] = update
	return &scanCacheVersions{base: base, updates: updates}
}

// ScanCacheVersion identifies the immutable retained rows in [start, end)
// for an exhaustive scan. Compare identities only with identical time bounds.
// A matching identity grants no storage or admission rights. The reader's
// actual generation still governs scans and resource bounds.
func (r *Reader) ScanCacheVersion(start, end time.Time) <-chan struct{} {
	versions := r.scanCache
	if versions == nil {
		return r.info.Drained
	}
	for i := len(versions.updates) - 1; i >= 0; i-- {
		update := &versions.updates[i]
		if !update.hi.Before(start) && update.lo.Before(end) {
			return update.version
		}
	}
	return versions.base
}
