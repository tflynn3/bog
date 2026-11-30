package httpapi

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"fmt"

	"bog/internal/store"
)

const (
	cursorVersion     = 1
	cursorPayloadSize = 1 + 8 + sha256.Size + 2 + 2 + sha256.Size
	cursorSize        = cursorPayloadSize + sha256.Size

	legacyCursorPayload     = 8 + 4 + sha256.Size // capture ID, match offset, filter digest
	legacyCursorSize        = legacyCursorPayload + sha256.Size
	legacyCursorReservation = (legacyCursorSize*8 + 5) / 6
)

var cursorTokenSize = base64.RawURLEncoding.EncodedLen(cursorSize)

// Cursor encoding and authentication process bounded tokens and positions in
// blocks. The base token charge covers fixed setup, including HMAC padding.
var cursorTokenWork = 1 + cursorBlockWork(cursorTokenSize)

func cursorBlockWork(size int) uint64 {
	return (uint64(size) + sha256.BlockSize - 1) / sha256.BlockSize
}

type cursorData struct {
	Capture uint64
	Filter  [sha256.Size]byte
	Scan    uint16
	Offset  uint16
	After   [sha256.Size]byte
}

func positionDigest(position PagePosition) [sha256.Size]byte {
	return sha256.Sum256([]byte(position))
}

func (a *API) filterDigest(filter PageFilter) [sha256.Size]byte {
	// Timestamp seconds and nanoseconds distinguish the full accepted date
	// range and are independent of the client's time zone spelling.
	var bounds [24]byte
	binary.BigEndian.PutUint64(bounds[:8], uint64(filter.Start.Unix()))
	binary.BigEndian.PutUint32(bounds[8:12], uint32(filter.Start.Nanosecond()))
	binary.BigEndian.PutUint64(bounds[12:20], uint64(filter.End.Unix()))
	binary.BigEndian.PutUint32(bounds[20:], uint32(filter.End.Nanosecond()))
	mac := hmac.New(sha256.New, a.cursorKey[:])
	mac.Write([]byte("bog-filter-v1\x00"))
	mac.Write(bounds[:])
	mac.Write([]byte(filter.Contains))
	var digest [sha256.Size]byte
	copy(digest[:], mac.Sum(nil))
	return digest
}

type projectCursorScopeKey struct{}

type projectCursorScope struct {
	account, project string
	export           bool
}

func projectCursorScopeFor(ctx context.Context) projectCursorScope {
	scope, _ := ctx.Value(projectCursorScopeKey{}).(projectCursorScope)
	return scope
}

func (a *API) cursorMAC(payload []byte) []byte {
	return a.scopedCursorMAC(payload, projectCursorScope{})
}

func (a *API) scopedCursorMAC(payload []byte, scope projectCursorScope) []byte {
	mac := hmac.New(sha256.New, a.cursorKey[:])
	if scope.project == "" {
		mac.Write([]byte("bog-cursor-v1\x00"))
	} else {
		if scope.export {
			mac.Write([]byte("bog-project-export-cursor-v1\x00"))
		} else {
			mac.Write([]byte("bog-project-cursor-v1\x00"))
		}
		// Config validation excludes embedded NUL in both identifiers.
		mac.Write([]byte(scope.account))
		mac.Write([]byte{0})
		mac.Write([]byte(scope.project))
		mac.Write([]byte{0})
	}
	mac.Write(payload)
	return mac.Sum(nil)
}

func (a *API) encodeCursor(c cursorData) string {
	return a.encodeScopedCursor(c, projectCursorScope{})
}

func (a *API) encodeScopedCursor(c cursorData, scope projectCursorScope) string {
	var b [cursorSize]byte
	b[0] = cursorVersion
	binary.BigEndian.PutUint64(b[1:9], c.Capture)
	copy(b[9:41], c.Filter[:])
	binary.BigEndian.PutUint16(b[41:43], c.Scan)
	binary.BigEndian.PutUint16(b[43:45], c.Offset)
	copy(b[45:cursorPayloadSize], c.After[:])
	copy(b[cursorPayloadSize:], a.scopedCursorMAC(b[:cursorPayloadSize], scope))
	return base64.RawURLEncoding.EncodeToString(b[:])
}

func (a *API) decodeCursor(token string) (cursorData, error) {
	return a.decodeScopedCursor(token, projectCursorScope{})
}

func (a *API) decodeScopedCursor(token string, scope projectCursorScope) (cursorData, error) {
	var c cursorData
	if len(token) != cursorTokenSize {
		return c, store.ErrInvalidQueryCursor
	}
	var b [cursorSize]byte
	n, err := base64.RawURLEncoding.Strict().Decode(b[:], []byte(token))
	if err != nil || n != len(b) || b[0] != cursorVersion ||
		!hmac.Equal(b[cursorPayloadSize:], a.scopedCursorMAC(b[:cursorPayloadSize], scope)) {
		return c, store.ErrInvalidQueryCursor
	}
	c.Capture = binary.BigEndian.Uint64(b[1:9])
	copy(c.Filter[:], b[9:41])
	c.Scan = binary.BigEndian.Uint16(b[41:43])
	c.Offset = binary.BigEndian.Uint16(b[43:45])
	copy(c.After[:], b[45:cursorPayloadSize])
	return c, nil
}

type legacyCursor struct {
	capture uint64
	offset  int
	filter  [sha256.Size]byte
}

// Carry the filter digest inside the MAC so retirement can authenticate
// either format without the original query or a live registry entry.
func (a *API) encodeLegacyCursor(c legacyCursor) string {
	var b [legacyCursorSize]byte
	binary.BigEndian.PutUint64(b[:8], c.capture)
	binary.BigEndian.PutUint32(b[8:12], uint32(c.offset))
	copy(b[12:legacyCursorPayload], c.filter[:])
	copy(b[legacyCursorPayload:], a.cursorMAC(b[:legacyCursorPayload]))
	return base64.RawURLEncoding.EncodeToString(b[:])
}

func (a *API) decodeLegacyCursor(token string) (legacyCursor, error) {
	var c legacyCursor
	if len(token) != legacyCursorReservation {
		return c, store.ErrInvalidQueryCursor
	}
	var b [legacyCursorSize]byte
	n, err := base64.RawURLEncoding.Strict().Decode(b[:], []byte(token))
	if err != nil || n != len(b) || !hmac.Equal(b[legacyCursorPayload:], a.cursorMAC(b[:legacyCursorPayload])) {
		return c, store.ErrInvalidQueryCursor
	}
	c.capture = binary.BigEndian.Uint64(b[:8])
	c.offset = int(binary.BigEndian.Uint32(b[8:12]))
	copy(c.filter[:], b[12:legacyCursorPayload])
	return c, nil
}

// RetireQueryCapture authenticates a continuation token and bars new resumes
// of its capture. Admitted requests can finish before the source is released.
// An authenticated token for an already retired capture succeeds. If the
// capture is idle, RetireQueryCapture returns the result of releasing it.
func (a *API) RetireQueryCapture(token string) error {
	return a.retireQueryCapture(token, projectCursorScope{})
}

func (a *API) retireQueryCapture(token string, scope projectCursorScope) error {
	id, err := a.queryCaptureID(token, scope)
	if err != nil {
		return err
	}
	if err := a.captures.retireByID(id); err != nil {
		// Keep source failures distinct from cursor authentication failures.
		return fmt.Errorf("release query capture: %w", err)
	}
	return nil
}

func (a *API) queryCaptureID(token string, scope projectCursorScope) (uint64, error) {
	if a.legacy != nil {
		cursor, err := a.decodeLegacyCursor(token)
		return cursor.capture, err
	}
	cursor, err := a.decodeScopedCursor(token, scope)
	return cursor.Capture, err
}
