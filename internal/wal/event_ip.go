package wal

// Keep the address summary inline in the existing bounded frame inventory.
// It is immutable once the frame becomes visible to captures.
type eventIPSummary [8]uint64

func eventIPProbe(key uint64) [3]uint16 {
	// Mix consecutive IPv4 addresses and the class bits before probing.
	key ^= key >> 30
	key *= 0xbf58476d1ce4e5b9
	key ^= key >> 27
	key *= 0x94d049bb133111eb
	key ^= key >> 31
	return [3]uint16{uint16(key & 511), uint16(key >> 9 & 511), uint16(key >> 18 & 511)}
}

func (s *eventIPSummary) add(key uint64) {
	for _, bit := range eventIPProbe(key) {
		s[bit/64] |= 1 << (bit % 64)
	}
}

func (s *eventIPSummary) contains(probe [3]uint16) bool {
	for _, bit := range probe {
		if s[bit/64]&(1<<(bit%64)) == 0 {
			return false
		}
	}
	return true
}
