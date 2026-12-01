package history

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"net/netip"
	"os"
	"time"
	"unicode/utf8"

	"bog/internal/checkpoint"
	"bog/internal/ingest"
	"bog/internal/store"
	"github.com/klauspost/compress/zstd"
)

const (
	projectedVersion     = "BOGPROJ1"
	projectedSuffix      = ".projected"
	projectedStageSuffix = ".projected.tmp"
	projectedHeaderSize  = len(projectedVersion) + 2*sha256.Size + 12
	projectedPageHeader  = 10
	projectedPageBytes   = 32 << 10
	projectedPageRows    = 512
	postingPageRows      = 256
	// Put large fields in a shared table. Repeated mapping literals then
	// occupy space once, even when they project from every row in a block.
	projectedInlineText = 2 << 10
	projectedTextLimit  = 4*checkpoint.MaxBlockSize + ingest.MaxMappingBytes
	legacyEventRows     = 15
)

type projectedPage struct {
	offset        int64
	encoded, size int
	first, count  int
	lastTime      time.Time
}

type projectedIndex struct {
	dir             *os.File
	stat            os.FileInfo
	name            string
	rows, postings  int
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
		if p.read == nil {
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
		event.Status, event.User = int(in.unsigned()), in.text()
		in.bad = in.bad || event.Status < 1 || event.Status > 2 || event.User == ""
	case 3:
		event.ClassUID = ingest.HTTPActivity
		event.Code, event.Method, event.Path = int(in.unsigned()), in.text(), in.text()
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
}

func (c *projectionCodec) write(w io.Writer, data []byte, count int) error {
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
	binary.LittleEndian.PutUint32(h[:4], uint32(len(payload)))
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

func (s *segment) projectedHeader(identity [sha256.Size]byte, rows, postings, textBytes int) [projectedHeaderSize]byte {
	var b [projectedHeaderSize]byte
	copy(b[:], projectedVersion)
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
	header := s.projectedHeader(identity, len(b.projections), len(postingRows), textBytes)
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
				if err := b.codec.write(writer, plain, count); err != nil {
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
			if err := b.codec.write(writer, plain, count); err != nil {
				return err
			}
		}
		for len(postingRows) > 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
			count := min(postingPageRows, len(postingRows))
			plain = encodeProjectionPostings(plain[:0], postingRows[:count])
			if err := b.codec.write(writer, plain, count); err != nil {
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
	rows := int(binary.LittleEndian.Uint32(header[len(header)-12:]))
	posts := int(binary.LittleEndian.Uint32(header[len(header)-8:]))
	textBytes := int(binary.LittleEndian.Uint32(header[len(header)-4:]))
	if header != s.projectedHeader(identity, rows, posts, textBytes) || textBytes > projectedTextLimit ||
		int64(textBytes)+int64(projectedHeaderSize) > size || rows < 1 || rows > s.block.Info.Rows ||
		posts > 4*rows || compact != (posts != 0) {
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
	index := projectedIndex{dir: dir, stat: stat, name: name, rows: rows, postings: posts}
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
			page := projectedPage{offset: offset + projectedPageHeader, first: at,
				encoded: int(binary.LittleEndian.Uint32(h[:4])), size: int(binary.LittleEndian.Uint32(h[4:8])),
				count: int(binary.LittleEndian.Uint16(h[8:]))}
			if page.count < 1 || page.count > min(section.pageRows, section.count-at) ||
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
				if !decodeProjectionPostings(&in, postings[:page.count], rows) {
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
				for i := 0; i < page.count; i++ {
					in.textBytes = 0
					row, err := state.decode(&in, s, next)
					if err != nil || at+i != 0 && !previous.less(row.key) {
						return bad, nil
					}
					previous = row.key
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
	return work.Charge(1, uint64(page.encoded+page.size+15)/16)
}
