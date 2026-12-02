package store

import (
	"bytes"
	"encoding/binary"
)

const wireTimestamp = `{"ts":"`
const wireLine = `","line":"`

// CompactQueryWire rewrites a verified WAL payload as canonical query NDJSON
// in its existing backing array. Unsupported spellings require the ordinary
// decoder and encoder. The caller discards payload on refusal.
func CompactQueryWire(payload []byte, rows int, work *QueryWork) ([]byte, bool, error) {
	if err := work.Charge(uint64(len(payload)), 4*uint64(rows)); err != nil {
		return nil, false, err
	}
	dst := payload[:0]
	count := 0
	for len(payload) > 0 {
		record, rest, newline := bytes.Cut(payload, []byte{'\n'})
		if !newline {
			return nil, false, nil
		}
		payload = rest
		stamp, raw, compact, ok := wireFields(record)
		if !ok {
			return nil, false, nil
		}
		if count%64 == 0 {
			if err := work.Charge(); err != nil {
				return nil, false, err
			}
		}
		if compact && (len(stamp) == 20 || stamp[len(stamp)-2] != '0') {
			// Most timestamps and strings are already canonical. Move the
			// complete row once even if an earlier record shortened dst.
			dst = append(dst, record...)
		} else {
			dst = appendWireFields(dst, stamp, raw)
		}
		dst = append(dst, '\n')
		count++
	}
	return dst, count == rows, nil
}

func appendWireFields(dst, stamp, raw []byte) []byte {
	end := len(stamp) - 1
	for end > 20 && stamp[end-1] == '0' {
		end--
	}
	if end == 20 {
		end = 19
	}
	dst = append(dst, wireTimestamp...)
	dst = append(dst, stamp[:end]...)
	dst = append(dst, 'Z')
	dst = append(dst, wireLine...)
	dst = append(dst, raw...)
	return append(dst, `"}`...)
}

func wireFields(record []byte) (stamp, raw []byte, compact, ok bool) {
	stamp, quoted, compact, ok := encoderWireFields(record)
	if ok {
		raw = quoted[1 : len(quoted)-1]
	} else {
		stamp, raw, ok = spacedWireFields(record)
	}
	return stamp, raw, compact, ok && timestampFormat(string(stamp)) && stamp[len(stamp)-1] == 'Z' && canonicalQueryString(raw)
}

// encoderWireFields recognizes the two layouts commonly emitted by JSON
// encoders. The caller validates each string's contents before using it.
func encoderWireFields(record []byte) (stamp, quoted []byte, compact, ok bool) {
	if !bytes.HasSuffix(record, []byte(`"}`)) {
		return nil, nil, false, false
	}
	fields, compact := bytes.CutPrefix(record, []byte(wireTimestamp))
	separator := `","line":`
	if !compact {
		fields, ok = bytes.CutPrefix(record, []byte(`{"ts": "`))
		if !ok {
			return nil, nil, false, false
		}
		separator = `", "line": `
	}
	end := bytes.IndexByte(fields, '"')
	if end == -1 {
		return nil, nil, false, false
	}
	quoted, ok = bytes.CutPrefix(fields[end:len(fields)-1], []byte(separator))
	return fields[:end], quoted, compact, ok && len(quoted) >= 2 && quoted[0] == '"'
}

// This path accepts the whitespace produced by ordinary JSON encoders.
// Escaped field names and other field orders use the ordinary query encoder.
func spacedWireFields(record []byte) (stamp, raw []byte, ok bool) {
	take := func(prefix string) bool {
		record = bytes.TrimLeft(record, " \t\r")
		record, ok = bytes.CutPrefix(record, []byte(prefix))
		return ok
	}
	if !take("{") || !take(`"ts"`) || !take(":") || !take(`"`) {
		return nil, nil, false
	}
	stamp, record, ok = bytes.Cut(record, []byte{'"'})
	if !ok || !take(",") || !take(`"line"`) || !take(":") || !take(`"`) {
		return nil, nil, false
	}
	record = bytes.TrimRight(record, " \t\r")
	if len(record) == 0 || record[len(record)-1] != '}' {
		return nil, nil, false
	}
	record = bytes.TrimRight(record[:len(record)-1], " \t\r")
	if len(record) == 0 || record[len(record)-1] != '"' {
		return nil, nil, false
	}
	return stamp, record[:len(record)-1], true
}

func canonicalQueryString(raw []byte) bool {
	const ones = 0x0101010101010101
	const high = 0x8080808080808080
	hasZero := func(word uint64) bool { return (word-ones)&^word&high != 0 }
	for len(raw) != 0 {
		if len(raw) >= 8 {
			w := binary.LittleEndian.Uint64(raw)
			if w&high == 0 && !hasZero(w&0xe0e0e0e0e0e0e0e0) &&
				!hasZero(w^('"'*ones)) && !hasZero(w^('\\'*ones)) && !hasZero(w^('<'*ones)) &&
				!hasZero(w^('>'*ones)) && !hasZero(w^('&'*ones)) {
				raw = raw[8:]
				continue
			}
		}
		switch c := raw[0]; {
		case c == '\\':
			if len(raw) < 2 || bytes.IndexByte([]byte(`"\bfnrt`), raw[1]) < 0 {
				return false
			}
			raw = raw[1:]
		case c < ' ' || c >= 0x80 || c == '"' || c == '<' || c == '>' || c == '&':
			return false
		}
		raw = raw[1:]
	}
	return true
}
