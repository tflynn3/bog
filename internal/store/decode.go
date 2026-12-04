package store

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"
	"unicode/utf8"
	"unsafe"
)

const MaxBatch = 4 << 20

// DecodedLineSlack bounds the unused trailing text backing retained by a
// batch of decoded rows. Earlier chunks have at most one short row of slack.
const DecodedLineSlack = 4 << 10

var errBatchTooLarge = errors.New("batch too large")
var errEmptyBatch = errors.New("empty batch")
var latestQueryEnd = time.Date(9999, 12, 31, 23, 59, 59, 999999999, time.UTC)

func ParseTime(s string) (time.Time, error) {
	if !timestampFormat(s) {
		return time.Time{}, errors.New("invalid timestamp")
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, err
	}
	// Go's parser accepts out-of-range zone components; RFC3339 does not.
	if s[len(s)-1] != 'Z' {
		z := s[len(s)-5:]
		if z[:2] > "23" || z[3:] > "59" {
			return time.Time{}, errors.New("invalid zone")
		}
	}
	t = t.UTC()
	if t.Year() < 1 || t.Year() > 9999 {
		return time.Time{}, errors.New("timestamp outside supported range")
	}
	return t, nil
}

// Check the exact RFC3339 spelling before time.Parse, which also accepts a
// comma or more than nine fractional digits and some noncanonical forms.
func timestampFormat(s string) bool {
	if len(s) < 20 || s[4] != '-' || s[7] != '-' || s[10] != 'T' || s[13] != ':' || s[16] != ':' ||
		!digits(s[:4]) || !digits(s[5:7]) || !digits(s[8:10]) ||
		!digits(s[11:13]) || !digits(s[14:16]) || !digits(s[17:19]) {
		return false
	}
	zone := s[19:]
	if zone[0] == '.' {
		i := 1
		for i < len(zone) && isDigit(zone[i]) {
			i++
		}
		if i < 2 || i > 10 {
			return false
		}
		zone = zone[i:]
	}
	return zone == "Z" || len(zone) == 6 && (zone[0] == '+' || zone[0] == '-') &&
		zone[3] == ':' && digits(zone[1:3]) && digits(zone[4:])
}

func digits(s string) bool {
	for i := range len(s) {
		if !isDigit(s[i]) {
			return false
		}
	}
	return true
}

func isDigit(c byte) bool { return c >= '0' && c <= '9' }

func Decode(data []byte) ([]Row, error) {
	return decodeAppend(nil, data)
}

// DecodeIngest validates a new NDJSON batch, including paired UTF-16 surrogate
// escapes. Row errors identify the physical line and contain no input values.
// Decode retains compatibility with previously committed WAL payloads.
func DecodeIngest(data []byte) ([]Row, error) {
	return decodeBatch(nil, data, true)
}

// decodeAppend appends a complete batch to rows, retaining Decode validation.
func decodeAppend(rows []Row, data []byte) ([]Row, error) {
	return decodeBatch(rows, data, false)
}

func decodeBatch(rows []Row, data []byte, ingest bool) ([]Row, error) {
	err := visitBatch(data, ingest, func(row Row, _ int, _ []byte) error {
		rows = append(rows, row)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return rows, nil
}

// VisitDecoded validates and visits the rows in a committed WAL payload.
// The caller discards partial results if validation or the visitor fails.
func VisitDecoded(data []byte, visit func(Row) error) error {
	return visitBatch(data, false, func(row Row, _ int, _ []byte) error {
		return visit(row)
	})
}

// VisitDecodedRecords checks and visits rows with their original NDJSON byte
// spans. Empty data visits zero records. The caller checks coverage and
// discards partial results when validation or the visitor fails.
func VisitDecodedRecords(data []byte, visit func(Row, int, []byte) error) error {
	err := visitBatch(data, false, visit)
	if err == errEmptyBatch {
		return nil
	}
	return err
}

func visitBatch(data []byte, ingest bool, visit func(Row, int, []byte) error) error {
	return visitBatchText(data, ingest, nil, visit)
}

// A non-nil sharedText permits borrowing unescaped text from an immutable,
// privately owned input and records how many decoded bytes share its backing.
func visitBatchText(data []byte, ingest bool, sharedText *int, visit func(Row, int, []byte) error) error {
	if len(data) > MaxBatch {
		return errBatchTooLarge
	}
	validUTF8 := utf8.Valid(data)
	if !ingest && !validUTF8 {
		return errors.New("invalid UTF-8")
	}
	seen := false
	var clock batchClock
	var text strings.Builder
	var arena *strings.Builder
	if len(data) >= DecodedLineSlack {
		arena = &text
	}
	for number, offset, size := 1, 0, len(data); len(data) > 0; number, offset = number+1, size-len(data) {
		line, rest, _ := bytes.Cut(data, []byte{'\n'})
		data = rest
		if !validUTF8 && !utf8.Valid(line) {
			return fmt.Errorf("line %d: invalid UTF-8", number)
		}
		if len(line) == 0 || line[0] != '{' && len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		row, err := decodeRow(line, ingest, arena, &clock, sharedText)
		if err != nil {
			if ingest {
				return fmt.Errorf("line %d: %w", number, err)
			}
			return err
		}
		if err := visit(row, offset, line); err != nil {
			return err
		}
		seen = true
	}
	if !seen {
		return errEmptyBatch
	}
	return nil
}

func decodeRow(line []byte, ingest bool, arena *strings.Builder, clock *batchClock, sharedText *int) (Row, error) {
	stamp, text, ok := compactRow(line, arena, sharedText)
	if ok {
		t, err := clock.parse(string(stamp))
		return Row{t, text}, err
	}
	ts, text, ok := fastRow(line, arena)
	if !ok {
		var err error
		ts, text, err = decodeJSONRow(line, ingest)
		if err != nil {
			return Row{}, err
		}
	}
	t, err := clock.parse(ts)
	if err != nil {
		return Row{}, err
	}
	return Row{t, text}, nil
}

// compactRow handles the usual compact and spaced wire forms without
// decoding or allocating the field names.
func compactRow(row []byte, arena *strings.Builder, sharedText *int) (ts []byte, line string, ok bool) {
	stamp, raw, _, ok := encoderWireFields(row)
	if !ok {
		return nil, "", false
	}
	// The RFC3339 parser checks all unescaped timestamp bytes. Only an
	// escape needs the general field decoder before that validation.
	if bytes.IndexByte(stamp, '\\') >= 0 {
		return nil, "", false
	}
	value := raw[1 : len(raw)-1]
	if first := jsonPlainPrefix(value); first != len(value) {
		var scratch [256]byte
		if len(value) <= len(scratch) {
			// Ordinary log quoting only escapes quotes and backslashes.
			// Reuse the checked prefix and fall back for all other escapes.
			if text, ok := unquoteLogText(scratch[:0], value, first); ok {
				return stamp, batchLine(arena, text), true
			}
		}
		text, err := jsontext.AppendUnquote(scratch[:0], raw)
		if err != nil {
			return nil, "", false
		}
		return stamp, batchLine(arena, text), true
	}
	if sharedText != nil && len(value) != 0 {
		// The validated batch owns the backing array. Its readers only
		// receive immutable views, and the string keeps the array live.
		*sharedText += len(value)
		return stamp, unsafe.String(unsafe.SliceData(value), len(value)), true
	}
	return stamp, batchLine(arena, value), true
}

func unquoteLogText(dst, text []byte, plain int) ([]byte, bool) {
	for {
		dst = append(dst, text[:plain]...)
		text = text[plain:]
		if len(text) == 0 {
			return dst, true
		}
		if len(text) < 2 || text[0] != '\\' || (text[1] != '"' && text[1] != '\\') {
			return nil, false
		}
		dst = append(dst, text[1])
		text = text[2:]
		plain = jsonPlainPrefix(text)
	}
}

// Rows in one batch frequently share a UTC calendar second. Validate the
// full timestamp on a miss and parse only the fractional digits on a hit.
type batchClock struct {
	date   [19]byte
	second time.Time
}

var fractionNanos = [...]int{0, 100000000, 10000000, 1000000, 100000, 10000, 1000, 100, 10, 1}

func (c *batchClock) parse(ts string) (time.Time, error) {
	if len(ts) >= 20 && len(ts) <= 30 && ts[len(ts)-1] == 'Z' {
		if ts[:19] == string(c.date[:]) {
			if len(ts) == 20 {
				return c.second, nil
			}
			fraction := ts[20 : len(ts)-1]
			if ts[19] == '.' && len(fraction) > 0 {
				nanos := 0
				for i := range len(fraction) {
					digit := fraction[i] - '0'
					if digit > 9 {
						return checkedTime(ts)
					}
					nanos = nanos*10 + int(digit)
				}
				nanos *= fractionNanos[len(fraction)]
				if nanos != int(time.Second)-1 || !c.second.Equal(latestQueryEnd.Truncate(time.Second)) {
					return c.second.Add(time.Duration(nanos)), nil
				}
			}
		}
		t, err := checkedTime(ts)
		if err == nil {
			copy(c.date[:], ts)
			c.second = t.Truncate(time.Second)
		}
		return t, err
	}
	return checkedTime(ts)
}

// Share allocation among short lines from one batch. Full chunks remain
// immutable and each retained row can keep at most one small chunk alive.
func batchLine(arena *strings.Builder, line []byte) string {
	if arena == nil || len(line) > 256 || len(line) == 0 {
		return string(line)
	}
	if arena.Cap()-arena.Len() < len(line) {
		arena.Reset()
		arena.Grow(DecodedLineSlack)
	}
	start := arena.Len()
	arena.Write(line)
	return arena.String()[start:]
}

func decodeJSONRow(line []byte, ingest bool) (ts, text string, err error) {
	d := json.NewDecoder(bytes.NewReader(line))
	tok, err := d.Token()
	if err != nil {
		return "", "", errors.New("invalid JSON")
	}
	if tok != json.Delim('{') {
		return "", "", errors.New("expected JSON object")
	}
	var seenTS, seenLine bool
	for d.More() {
		tok, err := d.Token()
		if err != nil {
			return "", "", errors.New("invalid JSON")
		}
		var field string
		var value *string
		var seen *bool
		switch tok {
		case "ts":
			field, value, seen = "ts", &ts, &seenTS
		case "line":
			field, value, seen = "line", &text, &seenLine
		default:
			return "", "", errors.New("unknown field: expected ts or line")
		}
		if *seen {
			return "", "", fmt.Errorf("duplicate %s field", field)
		}
		*seen = true
		var raw json.RawMessage
		if err := d.Decode(&raw); err != nil {
			return "", "", errors.New("invalid JSON")
		}
		if len(raw) == 0 || raw[0] != '"' || json.Unmarshal(raw, value) != nil {
			return "", "", fmt.Errorf("%s field must be a string", field)
		}
	}
	if _, err := d.Token(); err != nil {
		return "", "", errors.New("invalid JSON")
	}
	var extra json.RawMessage
	if err := d.Decode(&extra); err != io.EOF {
		return "", "", errors.New("trailing data after JSON object")
	}
	if ingest && !validSurrogates(line) {
		return "", "", errors.New("unpaired Unicode surrogate escape")
	}
	if !seenTS {
		return "", "", errors.New("missing ts field")
	}
	if !seenLine {
		return "", "", errors.New("missing line field")
	}
	return ts, text, nil
}

// fastRow handles the two-string-field form directly and decodes escaped
// strings individually. The full decoder supplies diagnostics on failure.
func fastRow(b []byte, arena *strings.Builder) (ts, line string, ok bool) {
	i := 0
	space := func() {
		for i < len(b) && (b[i] == ' ' || b[i] == '\t' || b[i] == '\r' || b[i] == '\n') {
			i++
		}
	}
	take := func(c byte) bool {
		space()
		if i >= len(b) || b[i] != c {
			return false
		}
		i++
		return true
	}
	str := func(backing *strings.Builder) (string, bool) {
		space()
		if i >= len(b) || b[i] != '"' {
			return "", false
		}
		i++
		start := i
		i += jsonPlainPrefix(b[i:])
		escaped := false
		for i < len(b) && b[i] != '"' {
			if b[i] < 0x20 {
				return "", false
			}
			if b[i] == '\\' {
				escaped = true
				i++
			}
			i++
		}
		if i >= len(b) {
			return "", false
		}
		if escaped {
			raw := b[start-1 : i+1]
			i++
			var scratch [256]byte
			value, err := jsontext.AppendUnquote(scratch[:0], raw)
			if err == nil {
				return batchLine(backing, value), true
			}
			// The strict decoder also rejects unpaired surrogates. Let
			// the full decoder retain replay compatibility and diagnostics.
			return "", false
		}
		v := batchLine(backing, b[start:i])
		i++
		return v, true
	}
	if !take('{') {
		return "", "", false
	}
	var seen uint8
	for n := 0; n < 2; n++ {
		if n > 0 && !take(',') {
			return "", "", false
		}
		key, valid := str(nil)
		if !valid || !take(':') {
			return "", "", false
		}
		switch key {
		case "ts":
			if seen&1 != 0 {
				return "", "", false
			}
			seen |= 1
			ts, valid = str(nil)
		case "line":
			if seen&2 != 0 {
				return "", "", false
			}
			seen |= 2
			line, valid = str(arena)
		default:
			return "", "", false
		}
		if !valid {
			return "", "", false
		}
	}
	if seen != 3 || !take('}') {
		return "", "", false
	}
	space()
	return ts, line, i == len(b)
}

// Skip ordinary bytes eight at a time. The caller already validated UTF-8.
func jsonPlainPrefix(b []byte) int {
	const ones = 0x0101010101010101
	const high = 0x8080808080808080
	zeroByte := func(word uint64) bool { return (word-ones)&^word&high != 0 }
	i := 0
	for ; i+8 <= len(b); i += 8 {
		word := binary.LittleEndian.Uint64(b[i:])
		if zeroByte(word&0xe0e0e0e0e0e0e0e0) || zeroByte(word^('"'*ones)) || zeroByte(word^('\\'*ones)) {
			break
		}
	}
	for ; i < len(b); i++ {
		if c := b[i]; c == '"' || c == '\\' || c < ' ' {
			break
		}
	}
	return i
}

func checkedTime(ts string) (time.Time, error) {
	t, err := ParseTime(ts)
	if err != nil {
		return time.Time{}, errors.New("invalid ts: expected an RFC3339 timestamp")
	}
	if t.Equal(latestQueryEnd) {
		return time.Time{}, errors.New("timestamp reserved for exclusive query end")
	}
	return t, nil
}

// validSurrogates examines raw JSON strings after the decoder has verified JSON syntax.
// Escaped backslashes are skipped, so their following text is not an escape.
func validSurrogates(b []byte) bool {
	inString := false
	for i := 0; i < len(b); i++ {
		if !inString {
			if b[i] == '"' {
				inString = true
			}
			continue
		}
		if b[i] == '"' {
			inString = false
			continue
		}
		if b[i] != '\\' {
			continue
		}
		i++
		if b[i] != 'u' {
			continue
		}
		n := hexQuad(b[i+1 : i+5])
		i += 4
		if n >= 0xdc00 && n <= 0xdfff {
			return false
		}
		if n >= 0xd800 && n <= 0xdbff {
			if i+6 >= len(b) || b[i+1] != '\\' || b[i+2] != 'u' {
				return false
			}
			low := hexQuad(b[i+3 : i+7])
			if low < 0xdc00 || low > 0xdfff {
				return false
			}
			i += 6
		}
	}
	return true
}

func hexQuad(b []byte) uint16 {
	var n uint16
	for _, c := range b {
		n <<= 4
		switch {
		case c >= '0' && c <= '9':
			n += uint16(c - '0')
		case c >= 'a' && c <= 'f':
			n += uint16(c - 'a' + 10)
		default:
			n += uint16(c - 'A' + 10)
		}
	}
	return n
}
