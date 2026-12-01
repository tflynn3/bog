package history

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"math/bits"
	"net/netip"
	"os"
	"sort"
	"time"
	"unicode/utf8"

	"bog/internal/checkpoint"
	"bog/internal/ingest"
	"bog/internal/store"
	"github.com/klauspost/compress/zstd"
)

const (
	projectedVersion      = "BOGPROJ1"
	denseProjectedVersion = "BOGPROJ2"
	projectedSuffix       = ".projected"
	projectedStageSuffix  = ".projected.tmp"
	projectedHeaderSize   = len(projectedVersion) + 2*sha256.Size + 12
	projectedPageHeader   = 10
	projectedPageBytes    = 32 << 10
	projectedPageRows     = 512
	postingPageRows       = 256
	// Put large fields in a shared table. Repeated mapping literals then
	// occupy space once, even when they project from every row in a block.
	projectedInlineText = 2 << 10
	projectedTextLimit  = 4*checkpoint.MaxBlockSize + ingest.MaxMappingBytes
	legacyEventRows     = 15
	// Large indexes amortize the bounded scratch for deriving key hashes.
	denseEventRows = 1024
)

type projectedPage struct {
	offset        int64
	encoded, size int
	first, count  int
	lastTime      time.Time
	columnar      bool
}

type projectedIndex struct {
	dir             *os.File
	stat            os.FileInfo
	name            string
	rows, postings  int
	dense           bool
	pages, postPage []projectedPage
	texts           []projectedText
	maxRecordBytes  int
}

type projectedRow struct {
	key   Position
	event ingest.OCSFEvent
	at    checkpoint.BlockPosition
}

// Projection pages contain consecutive records in segment order. Offsets
// restart at zero, so a page is sufficient to start decoding at any page.
type projectionState struct {
	sec, nanos int64
	ordinal    uint64
	offset     uint32
}

func (p *projectionState) append(dst []byte, row projectedRow, texts map[string]uint64) []byte {
	sec, nanos := row.key.Time.Unix(), int64(row.key.Time.Nanosecond())
	offset, skip := row.at.Coordinates()
	dst = binary.AppendVarint(dst, sec-p.sec)
	dst = binary.AppendVarint(dst, nanos-p.nanos)
	dst = binary.AppendVarint(dst, int64(row.key.Ordinal-p.ordinal))
	dst = binary.AppendVarint(dst, int64(offset)-int64(p.offset))
	dst = binary.AppendUvarint(dst, uint64(skip))
	*p = projectionState{sec, nanos, row.key.Ordinal, offset}
	e := row.event
	switch e.ClassUID {
	case ingest.ProcessActivity:
		dst = append(dst, 0)
		dst = binary.AppendUvarint(dst, uint64(e.ActivityID))
		dst = binary.AppendUvarint(dst, uint64(e.Status))
		dst = appendProjectedText(dst, e.ActorUID, texts)
		dst = appendProjectedText(dst, e.CommandLine, texts)
	case ingest.AccountChange:
		dst = append(dst, 1)
		dst = binary.AppendUvarint(dst, uint64(e.ActivityID))
		dst = binary.AppendUvarint(dst, uint64(e.Status))
		dst = appendProjectedText(dst, e.ActorUID, texts)
		dst = appendProjectedText(dst, e.UserUID, texts)
		dst = appendProjectedText(dst, e.User, texts)
	case ingest.Authentication:
		dst = append(dst, 2)
		dst = binary.AppendUvarint(dst, uint64(e.Status))
		dst = appendProjectedText(dst, e.User, texts)
	case ingest.HTTPActivity:
		dst = append(dst, 3)
		dst = binary.AppendUvarint(dst, uint64(e.Code))
		dst = appendProjectedText(dst, e.Method, texts)
		dst = appendProjectedText(dst, e.Path, texts)
	}
	return appendProjectedIP(dst, e.SourceIP, texts)
}

func appendProjectedIP(dst []byte, value string, texts map[string]uint64) []byte {
	if addr, err := netip.ParseAddr(value); err == nil && addr.Is4() {
		var buf [15]byte
		if string(addr.AppendTo(buf[:0])) == value {
			// Code 1 is the previously reserved zero text-table ID.
			ip := addr.As4()
			dst = append(dst, 1)
			return append(dst, ip[:]...)
		}
	}
	return appendProjectedText(dst, value, texts)
}

func appendProjectedText(dst []byte, value string, texts map[string]uint64) []byte {
	if len(value) > projectedInlineText {
		return binary.AppendUvarint(dst, texts[value]<<1|1)
	}
	dst = binary.AppendUvarint(dst, uint64(len(value))<<1)
	return append(dst, value...)
}

type projectedText struct {
	offset int64
	size   int
}

func projectedTexts(ctx context.Context, rows []projectedRow) (map[string]uint64, []string, int, error) {
	var texts []string
	var ids map[string]uint64
	size := 0
	for i, row := range rows {
		if i%1024 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, nil, 0, err
			}
		}
		e := row.event
		for _, value := range [...]string{e.SourceIP, e.User, e.Method, e.Path, e.ActorUID, e.UserUID, e.CommandLine} {
			if len(value) <= projectedInlineText || ids[value] != 0 {
				continue
			}
			if ids == nil {
				ids = make(map[string]uint64)
			}
			texts = append(texts, value)
			ids[value] = uint64(len(texts))
			size += 4 + len(value)
		}
	}
	return ids, texts, size, nil
}

type projectInput struct {
	data      []byte
	bad       bool
	work      *store.QueryWork
	err       error
	texts     []projectedText
	read      func([]byte, int64) error // nil when validating only record structure
	textBytes int
	skipText  bool
	keyText   bool
}

func (p *projectInput) unsigned() uint64 {
	v, n := binary.Uvarint(p.data)
	if n <= 0 {
		p.bad = true
		return 0
	}
	p.data = p.data[n:]
	return v
}

func (p *projectInput) signed() int64 {
	v, n := binary.Varint(p.data)
	if n <= 0 {
		p.bad = true
		return 0
	}
	p.data = p.data[n:]
	return v
}

func (p *projectInput) text() string { return p.textCode(p.unsigned()) }

// postingText materializes only the short strings that feed posting keys.
// Segments with external key text keep the original posting format, which
// does not need to read and hash the text table during validation or seeks.
func (p *projectInput) postingText() string {
	if !p.keyText {
		return p.text()
	}
	code := p.unsigned()
	if code&1 != 0 {
		p.bad = true
		return ""
	}
	skip := p.skipText
	p.skipText = false
	text := p.textCode(code)
	p.skipText = skip
	return text
}

func (p *projectInput) ip() string {
	code := p.unsigned()
	if code != 1 {
		return p.textCode(code)
	}
	if len(p.data) < 4 {
		p.bad = true
		return ""
	}
	ip := netip.AddrFrom4([4]byte(p.data[:4]))
	p.data = p.data[4:]
	var buf [15]byte
	text := ip.AppendTo(buf[:0])
	if !p.chargeText(len(text)) {
		return ""
	}
	if p.skipText {
		return "x"
	}
	return string(text)
}

func (p *projectInput) textCode(code uint64) string {
	if p.bad {
		return ""
	}
	n := code >> 1
	if code&1 != 0 {
		if n == 0 || n > uint64(len(p.texts)) {
			p.bad = true
			return ""
		}
		text := p.texts[n-1]
		if !p.chargeText(text.size) {
			return ""
		}
		if p.read == nil || p.skipText {
			// Table contents were validated once. Only required-field
			// presence is checked when walking a sidecar at install.
			return "x"
		}
		data := make([]byte, text.size)
		if p.err = p.read(data, text.offset); p.err != nil {
			p.bad = true
			return ""
		}
		return string(data)
	}
	if n > projectedInlineText || n > uint64(len(p.data)) || !p.chargeText(int(n)) || !utf8.Valid(p.data[:n]) {
		p.bad = true
		return ""
	}
	data := p.data[:n]
	p.data = p.data[n:]
	if p.skipText && n > 0 {
		return "x"
	}
	return string(data)
}

func (p *projectInput) chargeText(n int) bool {
	if p.bad {
		return false
	}
	p.textBytes += n
	p.err = p.work.Charge((uint64(n) + 15) / 16)
	if p.err != nil {
		p.bad = true
	}
	return !p.bad
}

func (p *projectionState) decode(in *projectInput, s *segment, next uint64) (projectedRow, error) {
	ds, dn, ordinal, doff := in.signed(), in.signed(), in.signed(), in.signed()
	skip := in.unsigned()
	class := in.unsigned()
	lo, hi := s.block.Info.MinTime, s.block.Info.MaxTime
	if in.bad || ds < -315_537_897_599 || ds > 315_537_897_599 || dn <= -1e9 || dn >= 1e9 ||
		doff <= -int64(checkpoint.MaxBlockSize) || doff >= int64(checkpoint.MaxBlockSize) || skip > ^uint64(0)>>32 {
		return projectedRow{}, corrupt(s.name, "invalid projection metadata")
	}
	sec, nanos := p.sec+ds, p.nanos+dn
	offset, ord := int64(p.offset)+doff, p.ordinal+uint64(ordinal)
	if sec < lo.Unix() || sec > hi.Unix() || nanos < 0 || nanos >= 1e9 ||
		ord >= next || offset < 0 || !s.block.CanLocate(uint32(offset), uint32(skip)) {
		return projectedRow{}, corrupt(s.name, "invalid projection locator")
	}
	t := time.Unix(sec, nanos).UTC()
	if t.Before(lo) || t.After(hi) {
		return projectedRow{}, corrupt(s.name, "invalid projection timestamp")
	}
	*p = projectionState{sec, nanos, ord, uint32(offset)}
	var event ingest.OCSFEvent
	switch class {
	case 0:
		event.ClassUID = ingest.ProcessActivity
		event.ActivityID, event.Status = int(in.unsigned()), int(in.unsigned())
		event.ActorUID, event.CommandLine = in.text(), in.text()
		in.bad = in.bad || event.ActivityID != ingest.LaunchProcess || event.CommandLine == "" || event.Status < 0 || event.Status > 2
	case 1:
		event.ClassUID = ingest.AccountChange
		event.ActivityID, event.Status = int(in.unsigned()), int(in.unsigned())
		event.ActorUID, event.UserUID, event.User = in.text(), in.text(), in.text()
		in.bad = in.bad || event.ActivityID != ingest.CreateAccount && event.ActivityID != ingest.DeleteAccount || event.Status < 0 || event.Status > 2
	case 2:
		event.ClassUID = ingest.Authentication
		event.Status, event.User = int(in.unsigned()), in.postingText()
		in.bad = in.bad || event.Status < 1 || event.Status > 2 || event.User == ""
	case 3:
		event.ClassUID = ingest.HTTPActivity
		event.Code, event.Method, event.Path = int(in.unsigned()), in.text(), in.postingText()
		in.bad = in.bad || event.Code < 100 || event.Code > 599 || event.Method == "" || event.Path == ""
	default:
		in.bad = true
	}
	event.SourceIP = in.ip()
	if in.bad {
		return projectedRow{}, corrupt(s.name, "invalid typed projection")
	}
	return projectedRow{Position{t, ord}, event, s.block.PositionAt(uint32(offset), uint32(skip))}, nil
}

var errProjectionFrame = errors.New("invalid projection frame")

type projectionCodec struct {
	encoder *zstd.Encoder
	decoder *zstd.Decoder
	encoded []byte
	plain   []byte
	columns projectionColumns
	rows    []byte
	keys    []projectionKeys // Reused while validating a segment's posting order.
}

func (c *projectionCodec) write(w io.Writer, data []byte, count int, columnar bool) error {
	if columnar {
		c.rows = c.columns.encode(c.rows[:0], data, count)
		columnar = len(c.rows) > 0 && len(c.rows) <= projectedPageBytes
		if columnar {
			data = c.rows
		}
	}
	if c.encoder == nil {
		var err error
		c.encoder, err = zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1),
			zstd.WithWindowSize(projectedPageBytes), zstd.WithEncoderCRC(false))
		if err != nil {
			return err
		}
	}
	payload := data
	c.encoded = c.encoder.EncodeAll(data, c.encoded[:0])
	if len(c.encoded) < len(data) {
		payload = c.encoded
	}
	var h [projectedPageHeader]byte
	encoded := uint32(len(payload))
	if columnar {
		encoded |= projectedColumnFlag
	}
	binary.LittleEndian.PutUint32(h[:4], encoded)
	binary.LittleEndian.PutUint32(h[4:8], uint32(len(data)))
	binary.LittleEndian.PutUint16(h[8:10], uint16(count))
	if err := writeProjectionBytes(w, h[:]); err != nil {
		return err
	}
	return writeProjectionBytes(w, payload)
}

func writeProjectionBytes(w io.Writer, b []byte) error {
	n, err := w.Write(b)
	if err == nil && n != len(b) {
		return io.ErrShortWrite
	}
	return err
}

func (c *projectionCodec) decode(read func([]byte, int64) error, page projectedPage) ([]byte, error) {
	data, err := c.decodeFrame(read, page)
	if err != nil || !page.columnar {
		return data, err
	}
	if cap(c.rows) < projectedPageBytes {
		c.rows = make([]byte, 0, projectedPageBytes)
	}
	c.rows = decodeProjectionColumns(c.rows[:0], data, page.count)
	if c.rows == nil {
		return nil, errProjectionFrame
	}
	return c.rows, nil
}

func (c *projectionCodec) decodeFrame(read func([]byte, int64) error, page projectedPage) ([]byte, error) {
	if page.encoded == page.size {
		if cap(c.plain) < page.size {
			c.plain = make([]byte, page.size)
		}
		dst := c.plain[:page.size]
		return dst, read(dst, page.offset)
	}
	if c.decoder == nil {
		var err error
		c.decoder, err = zstd.NewReader(nil, zstd.WithDecoderConcurrency(1),
			zstd.WithDecoderMaxWindow(projectedPageBytes), zstd.WithDecoderMaxMemory(projectedPageBytes),
			zstd.WithDecodeAllCapLimit(true))
		if err != nil {
			return nil, err
		}
	}
	if cap(c.encoded) < page.encoded {
		c.encoded = make([]byte, projectedPageBytes)
	}
	if cap(c.plain) < page.size {
		c.plain = make([]byte, projectedPageBytes)
	}
	if err := read(c.encoded[:page.encoded], page.offset); err != nil {
		return nil, err
	}
	dst, err := c.decoder.DecodeAll(c.encoded[:page.encoded], c.plain[:0])
	if err != nil || len(dst) != page.size {
		return nil, errProjectionFrame
	}
	return dst, nil
}

func (s *segment) projectedHeader(version string, identity [sha256.Size]byte, rows, postings, textBytes int) [projectedHeaderSize]byte {
	var b [projectedHeaderSize]byte
	copy(b[:], version)
	copy(b[len(projectedVersion):], s.digest[:])
	copy(b[len(projectedVersion)+sha256.Size:], identity[:])
	binary.LittleEndian.PutUint32(b[len(b)-12:], uint32(rows))
	binary.LittleEndian.PutUint32(b[len(b)-8:], uint32(postings))
	binary.LittleEndian.PutUint32(b[len(b)-4:], uint32(textBytes))
	return b
}

func (b *segmentIndexBuilder) writeProjected(ctx context.Context, s *segment, dir *os.File, name, staging string, compact bool) error {
	if len(b.projections) == 0 {
		removed, err := removeEventArtifact(dir, name)
		if removed {
			err = errors.Join(err, dir.Sync())
		}
		return err
	}
	var postingRows []ingest.Posting
	if compact {
		postingRows = b.postings
		ingest.SortPostings(postingRows)
	}
	identity := b.projector.MappingIdentity()
	ids, texts, textBytes, err := projectedTexts(ctx, b.projections)
	if err != nil {
		return err
	}
	if textBytes > projectedTextLimit {
		return corrupt(s.name, "large projection fields exceed table limit")
	}
	version := projectedVersion
	if compact && !b.largeKey && len(b.projections) >= denseEventRows {
		version = denseProjectedVersion
	}
	header := s.projectedHeader(version, identity, len(b.projections), len(postingRows), textBytes)
	err = publishEvents(ctx, dir, name, staging, func(writer io.Writer) error {
		if err := writeProjectionBytes(writer, header[:]); err != nil {
			return err
		}
		var length [4]byte
		for _, text := range texts {
			if err := ctx.Err(); err != nil {
				return err
			}
			binary.LittleEndian.PutUint32(length[:], uint32(len(text)))
			if err := writeProjectionBytes(writer, length[:]); err != nil {
				return err
			}
			if n, err := io.WriteString(writer, text); err != nil {
				return err
			} else if n != len(text) {
				return io.ErrShortWrite
			}
		}
		var plain, record []byte
		var state projectionState
		count := 0
		for _, row := range b.projections {
			if err := ctx.Err(); err != nil {
				return err
			}
			next := state
			record = next.append(record[:0], row, ids)
			if count != 0 && (count == projectedPageRows || len(plain)+len(record) > projectedPageBytes) {
				if err := b.codec.write(writer, plain, count, version == denseProjectedVersion); err != nil {
					return err
				}
				plain, count, next = plain[:0], 0, projectionState{}
				record = next.append(record[:0], row, ids)
			}

			plain = append(plain, record...)
			count++
			state = next
		}
		if count > 0 {
			if err := b.codec.write(writer, plain, count, version == denseProjectedVersion); err != nil {
				return err
			}
		}
		for len(postingRows) > 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
			count := min(postingPageRows, len(postingRows))
			if version == denseProjectedVersion {
				plain = encodeDensePostings(plain[:0], postingRows[:count])
			} else {
				// The original format stores the projection index directly.
				for i := range postingRows[:count] {
					postingRows[i].Check >>= 2
				}
				plain = encodeProjectionPostings(plain[:0], postingRows[:count])
			}
			if err := b.codec.write(writer, plain, count, false); err != nil {
				return err
			}
			postingRows = postingRows[count:]
		}
		return nil
	})
	if err != nil {
		return err
	}
	p, err := s.loadProjected(ctx, dir, name, identity, b.nextOrdinal, &b.codec, compact)
	if err == nil && p.stat == nil {
		return corrupt(s.name, "new projection failed validation")
	}
	s.events.projection = p
	return err
}

func (s *segment) loadProjected(ctx context.Context, dir *os.File, name string, identity [sha256.Size]byte,
	next uint64, codec *projectionCodec, compact bool,
) (_ projectedIndex, err error) {
	f, stat, err := openRegular(dir, name)
	if errors.Is(err, os.ErrNotExist) {
		return projectedIndex{}, nil
	}
	if err != nil {
		return projectedIndex{}, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	bad := projectedIndex{}
	size := stat.Size() - sha256.Size
	if size < int64(projectedHeaderSize) || size > int64(projectedTextLimit)+int64(s.block.Info.Rows)*int64(4*projectedInlineText+256+4*ingest.PostingSize+2*projectedPageHeader)+int64(projectedHeaderSize) {
		return bad, nil
	}
	var header [projectedHeaderSize]byte
	if err := readExactAt(f, header[:], 0); err != nil {
		return bad, err
	}
	rowCount := binary.LittleEndian.Uint32(header[len(header)-12:])
	postCount := binary.LittleEndian.Uint32(header[len(header)-8:])
	tableLength := binary.LittleEndian.Uint32(header[len(header)-4:])
	if rowCount == 0 || rowCount > uint32(s.block.Info.Rows) || postCount > 4*rowCount ||
		tableLength > projectedTextLimit || int64(tableLength)+int64(projectedHeaderSize) > size {
		return bad, nil
	}
	rows, posts, textBytes := int(rowCount), int(postCount), int(tableLength)
	version := string(header[:len(projectedVersion)])
	dense := version == denseProjectedVersion
	if (version != projectedVersion && !dense) || dense && !compact ||
		header != s.projectedHeader(version, identity, rows, posts, textBytes) || compact != (posts != 0) {
		return bad, nil
	}
	sum := sha256.New()
	var chunk [32 << 10]byte
	for offset := int64(0); offset < size; {
		if err := ctx.Err(); err != nil {
			return bad, err
		}
		b := chunk[:min(int64(len(chunk)), size-offset)]
		if err := readExactAt(f, b, offset); err != nil {
			return bad, err
		}
		_, _ = sum.Write(b) // Hash.Write never fails.
		offset += int64(len(b))
	}
	var expected [sha256.Size]byte
	if err := readExactAt(f, expected[:], size); err != nil {
		return bad, err
	}
	if !bytes.Equal(sum.Sum(nil), expected[:]) {
		return bad, nil
	}
	index := projectedIndex{dir: dir, stat: stat, name: name, rows: rows, postings: posts, dense: dense}
	offset := int64(projectedHeaderSize)
	read := func(dst []byte, off int64) error { return readExactAt(f, dst, off) }
	var textBuffer []byte
	for stop := offset + int64(textBytes); offset < stop; {
		if err := ctx.Err(); err != nil {
			return bad, err
		}
		var h [4]byte
		if stop-offset < int64(len(h)) {
			return bad, nil
		}
		if err := read(h[:], offset); err != nil {
			return bad, err
		}
		offset += int64(len(h))
		n := int(binary.LittleEndian.Uint32(h[:]))
		if n <= projectedInlineText || n > checkpoint.MaxLineSize || int64(n) > stop-offset {
			return bad, nil
		}
		if cap(textBuffer) < n {
			textBuffer = make([]byte, n)
		}
		if err := read(textBuffer[:n], offset); err != nil {
			return bad, err
		}
		if !utf8.Valid(textBuffer[:n]) {
			return bad, nil
		}
		index.texts = append(index.texts, projectedText{offset, n})
		offset += int64(n)
	}
	var previous Position
	var previousPost projectedPosting
	var postings [postingPageRows]projectedPosting
	var refs [postingPageRows]densePostingRef
	var keys []projectionKeys
	var expectedPosts int
	if dense {
		if cap(codec.keys) < rows {
			codec.keys = make([]projectionKeys, rows)
		}
		keys = codec.keys[:rows]
	}
	for _, section := range []struct {
		count, pageRows int
		pages           *[]projectedPage
		postings        bool
	}{
		{rows, projectedPageRows, &index.pages, false},
		{posts, postingPageRows, &index.postPage, true},
	} {
		for at := 0; at < section.count; {
			if err := ctx.Err(); err != nil {
				return bad, err
			}
			var h [projectedPageHeader]byte
			if offset > size-projectedPageHeader {
				return bad, nil
			}
			if err := read(h[:], offset); err != nil {
				return bad, err
			}
			encoded := binary.LittleEndian.Uint32(h[:4])
			page := projectedPage{offset: offset + projectedPageHeader, first: at,
				encoded: int(encoded &^ projectedColumnFlag), size: int(binary.LittleEndian.Uint32(h[4:8])),
				count: int(binary.LittleEndian.Uint16(h[8:])), columnar: encoded&projectedColumnFlag != 0}
			if page.columnar && (!dense || section.postings) || page.count < 1 || page.count > min(section.pageRows, section.count-at) ||
				section.postings && page.count != min(section.pageRows, section.count-at) ||
				page.size > projectedPageBytes || page.encoded < 1 || page.encoded > page.size ||
				int64(page.encoded) > size-page.offset {
				return bad, nil
			}
			plain, err := codec.decode(read, page)
			if err != nil {
				if errors.Is(err, errProjectionFrame) {
					return bad, nil
				}
				return bad, err
			}
			in := projectInput{data: plain, texts: index.texts, skipText: true}
			if section.postings {
				if dense && posts != expectedPosts {
					return bad, nil
				}
				if dense {
					if !decodeDensePostings(&in, refs[:page.count], rows) {
						return bad, nil
					}
					for i, ref := range refs[:page.count] {
						k := keys[ref.row]
						if ref.selector >= k.count {
							return bad, nil
						}
						postings[i] = projectedPosting{key: k.keys[ref.selector], row: ref.row}
					}
				} else if !decodeProjectionPostings(&in, postings[:page.count], rows) {
					return bad, nil
				}
				for i, p := range postings[:page.count] {
					if at+i != 0 && !previousPost.less(p) {
						return bad, nil
					}
					previousPost = p
				}
			} else {
				var state projectionState
				if dense {
					in.keyText = true
				}
				for i := 0; i < page.count; i++ {
					in.textBytes = 0
					row, err := state.decode(&in, s, next)
					if in.err != nil {
						return bad, in.err
					}
					if err != nil || at+i != 0 && !previous.less(row.key) {
						return bad, nil
					}
					previous = row.key
					if dense {
						keys[at+i] = eventProjectionKeys(row.event)
						expectedPosts += int(keys[at+i].count)
					}
					index.maxRecordBytes = max(index.maxRecordBytes, in.textBytes)
				}
				if len(in.data) != 0 {
					return bad, nil
				}
				page.lastTime = previous.Time
			}
			*section.pages = append(*section.pages, page)
			offset = page.offset + int64(page.encoded)
			at += page.count
		}
	}
	if offset != size {
		return bad, nil
	}
	return index, nil
}

func (p *projectedIndex) readAt(dst []byte, offset int64) (err error) {
	f, stat, err := openRegular(p.dir, p.name)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	if !sameSegment(p.stat, stat) {
		return corrupt(p.name, "projection changed after acquisition")
	}
	return readExactAt(f, dst, offset)
}

func chargeProjectionPage(work *store.QueryWork, page projectedPage) error {
	n := page.encoded + page.size
	if page.columnar {
		n += projectedPageBytes
	}
	return work.Charge(1, uint64(n+15)/16)
}

// Dense posting pages carry only the delta of (projection index, key
// selector). The exact key is derived from the verified typed projection.
type densePostingRef struct {
	row      int
	selector uint8
}

func encodeDensePostings(dst []byte, posts []ingest.Posting) []byte {
	var previous int64
	for _, post := range posts {
		current := int64(post.Check)
		dst = binary.AppendVarint(dst, current-previous)
		previous = current
	}
	return dst
}

func decodeDensePostings(in *projectInput, refs []densePostingRef, rows int) bool {
	var previous int64
	limit := int64(rows) * 4
	for i := range refs {
		delta := in.signed()
		if in.bad || delta <= -limit || delta >= limit {
			return false
		}
		previous += delta
		if previous < 0 || previous >= limit {
			return false
		}
		refs[i] = densePostingRef{row: int(previous >> 2), selector: uint8(previous & 3)}
	}
	return len(in.data) == 0
}

type projectionKeys struct {
	keys  [4]uint64
	count uint8
}

func eventProjectionKeys(event ingest.OCSFEvent) projectionKeys {
	var buffer [4]ingest.Posting
	posts := event.AppendPostings(buffer[:0], time.Time{}, 0, 0, 0, 0)
	keys := projectionKeys{count: uint8(len(posts))}
	for i, p := range posts {
		keys.keys[i] = p.Key
	}
	return keys
}

type densePostingScratch struct {
	index, locatorIndex *projectedIndex
	page, locatorPage   projectedPage
	posts, locators     projectionCodec
	refs                [postingPageRows]densePostingRef
	states              [projectedPageRows]projectionState
	offsets             [projectedPageRows]int
	data                []byte
}

type densePostings struct {
	index   *projectedIndex
	segment *segment
	scratch *densePostingScratch
	work    *store.QueryWork
	next    uint64
}

func (p densePostings) ReadAt(dst []byte, offset int64) (int, error) {
	if offset < 0 || offset%ingest.PostingSize != 0 || offset/ingest.PostingSize >= int64(p.index.postings) ||
		len(dst) != ingest.PostingSize {
		return 0, io.ErrUnexpectedEOF
	}
	at := int(offset / ingest.PostingSize)
	page := p.index.postPage[at/postingPageRows]
	s := p.scratch
	if s.index != p.index || s.page != page {
		if err := chargeProjectionPage(p.work, page); err != nil {
			return 0, err
		}
		s.index = nil
		data, err := s.posts.decode(p.index.readAt, page)
		if err != nil {
			return 0, err
		}
		if !decodeDensePostings(&projectInput{data: data}, s.refs[:page.count], p.index.rows) {
			return 0, corrupt(p.index.name, "invalid dense posting page")
		}
		s.index, s.page = p.index, page
	}
	ref := s.refs[at-page.first]
	if s.locatorIndex != p.index || ref.row < s.locatorPage.first || ref.row >= s.locatorPage.first+s.locatorPage.count {
		if err := p.loadLocators(ref.row); err != nil {
			return 0, err
		}
	}
	i := ref.row - s.locatorPage.first
	state := s.states[i]
	in := projectInput{data: s.data[s.offsets[i]:], texts: p.index.texts, work: p.work, skipText: true, keyText: true}
	row, err := state.decode(&in, p.segment, p.next)
	if err := errors.Join(err, in.err); err != nil {
		return 0, err
	}
	keys := eventProjectionKeys(row.event)
	if ref.selector >= keys.count {
		return 0, corrupt(p.index.name, "invalid dense posting selector")
	}
	rawOffset, skip := row.at.Coordinates()
	post := ingest.Posting{Key: keys.keys[ref.selector], Ordinal: row.key.Ordinal, Seconds: row.key.Time.Unix(),
		Nanos: uint32(row.key.Time.Nanosecond()), Offset: rawOffset, Aux: skip}
	post.Encode(dst)
	return len(dst), nil
}

func (p densePostings) loadLocators(row int) error {
	pages := p.index.pages
	if err := p.work.Charge(uint64(bits.Len(uint(len(pages))))); err != nil {
		return err
	}
	i := sort.Search(len(pages), func(i int) bool { return row < pages[i].first+pages[i].count })
	if i == len(pages) {
		return corrupt(p.index.name, "invalid dense projection reference")
	}
	page := pages[i]
	if err := chargeProjectionPage(p.work, page); err != nil {
		return err
	}
	if err := p.work.Charge(uint64(page.count)); err != nil {
		return err
	}
	s := p.scratch
	s.locatorIndex = nil
	data, err := s.locators.decode(p.index.readAt, page)
	if err != nil {
		return err
	}
	in := projectInput{data: data, texts: p.index.texts, skipText: true}
	var state projectionState
	for i := range page.count {
		s.states[i], s.offsets[i] = state, len(data)-len(in.data)
		if _, err := state.decode(&in, p.segment, p.next); err != nil {
			return err
		}
	}
	s.data = data
	s.locatorIndex, s.locatorPage = p.index, page
	return nil
}

// Columnar pages use the same logical records as BOGPROJ1. Transposing the
// varints and text fields exposes sequences that are hidden in row order.
// The four IPv4 octets use independent frames of reference.
const (
	projectedColumnFlag   = 1 << 31
	projectionColumnCount = 25
	columnIPMark          = 20
	columnIPOctet         = 21
	projectionOffsetCol   = 3
	projectionSkipCol     = 4
	projectionClassCol    = 5
	projectionMaxSkip     = 2047
)

var projectionFields = [...]struct{ start, text, end int }{
	{6, 8, 10},   // Process activity
	{10, 12, 15}, // Account change
	{15, 16, 17}, // Authentication
	{17, 18, 20}, // HTTP activity
}

type projectionColumns struct {
	lanes [projectionColumnCount][]byte
}

func projectedCode(data []byte) ([]byte, uint64, bool) {
	v, n := binary.Uvarint(data)
	if n <= 0 {
		return nil, 0, false
	}
	return data[:n], v, true
}

func projectedColumnField(data []byte, text, ip bool) []byte {
	field, code, ok := projectedCode(data)
	if !ok {
		return nil
	}
	n := uint64(len(field))
	switch {
	case ip && code == 1:
		n += 4
	case text && code&1 == 0:
		n += code >> 1
	}
	if n > uint64(len(data)) {
		return nil
	}
	return data[:n]
}

func (c *projectionColumns) encode(dst, data []byte, count int) []byte {
	for i := range c.lanes {
		c.lanes[i] = c.lanes[i][:0]
	}
	var skip int64
	for range count {
		for i := range projectionClassCol + 1 {
			field, code, ok := projectedCode(data)
			if !ok {
				return nil
			}
			data = data[len(field):]
			switch i {
			case projectionOffsetCol:
				if code != 0 {
					skip = 0
				}
			case projectionSkipCol:
				if code > projectionMaxSkip {
					return nil
				}
				c.lanes[i] = binary.AppendVarint(c.lanes[i], int64(code)-skip)
				skip = int64(code)
				continue
			case projectionClassCol:
				if code >= uint64(len(projectionFields)) {
					return nil
				}
				fields := projectionFields[code]
				for j := fields.start; j < fields.end; j++ {
					value := projectedColumnField(data, j >= fields.text, false)
					if value == nil {
						return nil
					}
					c.lanes[j] = append(c.lanes[j], value...)
					data = data[len(value):]
				}
				ip := projectedColumnField(data, true, true)
				if ip == nil {
					return nil
				}
				if ip[0] == 1 {
					c.lanes[columnIPMark] = append(c.lanes[columnIPMark], 1)
					for j, octet := range ip[1:] {
						c.lanes[columnIPOctet+j] = append(c.lanes[columnIPOctet+j], octet)
					}
				} else {
					c.lanes[columnIPMark] = append(c.lanes[columnIPMark], ip...)
				}
				data = data[len(ip):]
			}
			c.lanes[i] = append(c.lanes[i], field...)
		}
	}
	if len(data) != 0 {
		return nil
	}
	for i, lane := range c.lanes {
		if i >= columnIPOctet && len(lane) != 0 {
			dst = appendProjectionOctets(dst, lane)
			continue
		}
		dst = binary.AppendUvarint(dst, uint64(len(lane)))
		dst = append(dst, lane...)
	}
	return dst
}

func appendProjectionOctets(dst, lane []byte) []byte {
	lo, hi := byte(255), byte(0)
	for _, v := range lane {
		lo, hi = min(lo, v), max(hi, v)
	}
	width := bits.Len8(hi - lo)
	size := (len(lane)*width + 7) / 8
	dst = binary.AppendUvarint(dst, uint64(size+2))
	dst = append(dst, lo, byte(width))
	start := len(dst)
	dst = append(dst, make([]byte, size)...)
	if width != 0 {
		for i, v := range lane {
			at := i * width
			word := uint16(v-lo) << (at % 8)
			dst[start+at/8] |= byte(word)
			if at%8+width > 8 {
				dst[start+at/8+1] |= byte(word >> 8)
			}
		}
	}
	return dst
}

type projectionOctets struct {
	data  []byte
	at    int
	width int
	base  byte
}

func (o *projectionOctets) take() (byte, bool) {
	if o.data == nil || o.at+o.width > len(o.data)*8 {
		return 0, false
	}
	if o.width == 0 {
		return o.base, true
	}
	pos := o.at / 8
	word := uint16(o.data[pos])
	if o.at%8+o.width > 8 {
		word |= uint16(o.data[pos+1]) << 8
	}
	v := word >> (o.at % 8) & (1<<o.width - 1)
	o.at += o.width
	return byte(v) + o.base, v+uint16(o.base) <= 255
}

func decodeProjectionColumns(dst, data []byte, count int) []byte {
	var lanes [projectionColumnCount][]byte
	var octets [4]projectionOctets
	for i := range lanes {
		n, used := binary.Uvarint(data)
		if used <= 0 || n > uint64(len(data)-used) {
			return nil
		}
		lane := data[used : used+int(n)]
		data = data[used+int(n):]
		if i < columnIPOctet {
			lanes[i] = lane
		} else if n != 0 {
			if n < 2 || lane[1] > 8 {
				return nil
			}
			octets[i-columnIPOctet] = projectionOctets{data: lane[2:], width: int(lane[1]), base: lane[0]}
		}
	}
	if len(data) != 0 {
		return nil
	}
	var skip int64
	ipRows := 0
	for range count {
		var class int
		for i := range projectionClassCol + 1 {
			field, code, ok := projectedCode(lanes[i])
			if !ok || len(dst)+len(field) > projectedPageBytes {
				return nil
			}
			lanes[i] = lanes[i][len(field):]
			switch i {
			case projectionOffsetCol:
				if code != 0 {
					skip = 0
				}
			case projectionSkipCol:
				delta, _ := binary.Varint(field)
				if delta < -projectionMaxSkip || delta > projectionMaxSkip {
					return nil
				}
				skip += delta
				if skip < 0 || skip > projectionMaxSkip || len(dst)+2 > projectedPageBytes {
					return nil
				}
				dst = binary.AppendUvarint(dst, uint64(skip))
				continue
			case projectionClassCol:
				if code >= uint64(len(projectionFields)) {
					return nil
				}
				class = int(code)
			}
			dst = append(dst, field...)
		}
		fields := projectionFields[class]
		for i := fields.start; i < fields.end; i++ {
			field := projectedColumnField(lanes[i], i >= fields.text, false)
			if field == nil || len(dst)+len(field) > projectedPageBytes {
				return nil
			}
			dst = append(dst, field...)
			lanes[i] = lanes[i][len(field):]
		}
		ip := lanes[columnIPMark]
		if len(ip) == 0 {
			return nil
		}
		if ip[0] == 1 {
			if len(dst)+5 > projectedPageBytes {
				return nil
			}
			dst = append(dst, 1)
			for i := range octets {
				v, ok := octets[i].take()
				if !ok {
					return nil
				}
				dst = append(dst, v)
			}
			ipRows++
			lanes[columnIPMark] = ip[1:]
		} else {
			field := projectedColumnField(ip, true, true)
			if field == nil || len(dst)+len(field) > projectedPageBytes {
				return nil
			}
			dst = append(dst, field...)
			lanes[columnIPMark] = ip[len(field):]
		}
	}
	for _, lane := range lanes {
		if len(lane) != 0 {
			return nil
		}
	}
	for _, o := range octets {
		if (o.data == nil) != (ipRows == 0) ||
			len(o.data) != (o.at+7)/8 || o.at%8 != 0 && o.data[o.at/8]>>(o.at%8) != 0 {
			return nil
		}
	}
	return dst
}
