package history

import (
	"bog/internal/checkpoint"
	"bog/internal/store"
)

// Small catalogs can retain active decoders to avoid re-decoding under
// backfill. Larger catalogs keep only a locator for each archive run.
const residentArchiveBlocks = 128

func (g *generation) boundedArchiveScan() bool {
	return g.info.ArchiveCount > residentArchiveBlocks
}

func archiveScanBytes(runs int) uint64 {
	if runs == 0 {
		return 0
	}
	// Includes spare heap capacity and one decoder, page and dictionary.
	return uint64(runs)*256 + 256<<10
}

func (h *scanHead) park(c *cursor) {
	h.archiveKey, h.archiveAt, h.archiveRange = c.key, c.position, c.nextRange
	h.remoteAt = c.remoteAt
	h.archiveReady = true
}

type archiveScanCursor struct {
	cursor cursor
}

func (a *archiveScanCursor) resume(head *scanHead, source segmentSource, search *remoteRawSearch, work *store.QueryWork, scratch *checkpoint.BlockScratch) (*cursor, error) {
	c := &a.cursor
	if c.source.seg == head.archive && c.ready && c.position == head.archiveAt {
		return c, nil
	}
	s := head.archive
	if err := work.Charge(1); err != nil {
		return nil, err
	}
	source.page = c.source.page[:0]
	*c = cursor{
		source:    source,
		nextRange: head.archiveRange, position: head.archiveAt,
		search: search, remoteAt: head.remoteAt,
	}
	c.decoder = s.block.Cursor(&c.source, c.position)
	row, err := c.decoder.Next(scratch)
	if err != nil {
		return nil, segmentError(s.name, err)
	}
	c.key = Position{Time: row.Time, Ordinal: row.Ordinal}
	if c.key != head.archiveKey {
		return nil, corrupt(s.name, "archive scan position changed")
	}
	c.lineLen, c.ready = row.LineBytes, true
	return c, nil
}
