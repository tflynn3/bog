package checkpoint

// Coordinates returns the encoded offset and restart row index
// for a verified position. Both fit in uint32 under the block format limits.
func (p BlockPosition) Coordinates() (offset, skip uint32) {
	return uint32(p.offset), uint32(p.skip)
}

// PositionAt reconstructs a cursor position from an immutable block's
// external index. Next still checks the position against the block.
func (r *BlockReader) PositionAt(offset, skip uint32) BlockPosition {
	return BlockPosition{offset: int64(offset), skip: int(skip)}
}

// CanLocate checks the envelope coordinates without reading a restart.
// Next verifies the restart itself and the precise row index when seeking.
func (r *BlockReader) CanLocate(offset, skip uint32) bool {
	if int64(offset) < r.start.offset || int64(offset) >= r.size {
		return false
	}
	switch {
	case r.version >= packedBlockVersion:
		return skip < packedRestartRows
	case r.version == dictionaryBlockVersion:
		return skip < restartRows
	default:
		return skip == 0
	}
}
