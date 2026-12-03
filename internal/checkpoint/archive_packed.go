package checkpoint

import "encoding/binary"

const archiveBlockVersion = 6

// V6 templates share literal prefixes with earlier entries. Value pages use
// the same grouped columns as v5, with one template selection for the archive.
func appendArchiveTemplate(dst []byte, selection typedTemplateSelection, id int) []byte {
	shape := selection.templates[id]
	parent, prefix := 0, 0
	for _, candidate := range [...]int{int(selection.groups[id]), id - 1} {
		if candidate == 0 || candidate >= id {
			continue
		}
		other := selection.templates[candidate]
		common := 0
		for common < min(len(other), len(shape)) && shape[common] == other[common] {
			common++
		}
		if common > prefix && common > uvarintBytes(uint64(common)) {
			parent, prefix = candidate, common
		}
	}
	dst = binary.AppendUvarint(dst, uint64(parent))
	if parent != 0 {
		dst = binary.AppendUvarint(dst, uint64(prefix))
	}
	dst = binary.AppendUvarint(dst, uint64(len(shape)-prefix))
	return append(dst, shape[prefix:]...)
}

func readArchiveTemplate(data []byte, templates []packedTemplate, budget int) (string, []byte, bool) {
	parent, n := binary.Uvarint(data)
	if n <= 0 || parent >= uint64(len(templates)) {
		return "", nil, false
	}
	data = data[n:]
	var prefix string
	if parent != 0 {
		length, n := binary.Uvarint(data)
		if n <= 0 || length == 0 || length > uint64(len(templates[parent].shape)) {
			return "", nil, false
		}
		prefix, data = templates[parent].shape[:length], data[n:]
	}
	tail, rest, ok := takePackedBytes(data)
	if !ok || len(prefix)+len(tail) > budget {
		return "", nil, false
	}
	return prefix + string(tail), rest, true
}

// ArchivePacked reports whether the verified envelope uses shared archive
// templates. It is independent of whether a cursor has loaded the dictionary.
func (r BlockReader) ArchivePacked() bool { return r.version == archiveBlockVersion }
