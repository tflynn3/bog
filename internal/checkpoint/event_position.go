package checkpoint

// Coordinates returns the encoded offset and dictionary restart row index
// for a verified position. Both fit in uint32 under the block format limits.
func (p BlockPosition) Coordinates() (offset, skip uint32) {
	return uint32(p.offset), uint32(p.skip)
}

// PositionAt reconstructs a cursor position from an immutable block's
// external index. Next still checks the position against the block.
func (r *BlockReader) PositionAt(offset, skip uint32) BlockPosition {
	return BlockPosition{offset: int64(offset), skip: int(skip)}
}
