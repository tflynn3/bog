package httpapi

import (
	"context"
	"errors"
	"time"

	"bog/internal/store"
)

var (
	ErrCaptureExpired         = errors.New("query capture expired")
	ErrQueryCapacityExhausted = errors.New("query capacity exhausted")
)

// PageSource is the storage side of HTTP paging. Page meters capture and scan
// work using the supplied budget. Replaying a captured request must reproduce
// its rows, positions and More decision within the original scan work.
// A failed acquisition cleans up its own resources. After a successful
// acquisition HTTP owns Release, including when response preparation or
// confirmed pre-header delivery fails. HTTP holds the capture through
// response writes and stops admitting resumes before releasing it.
// Snapshot IDs and positions are nonempty UTF-8 strings of at most 1024 bytes.
// More requires at least one returned row and proof of another match. Sources
// may return at most Limit rows, and HTTP will fill short responses using
// successive scans. After acquisition, results may omit Capture or repeat the
// requested ID. An ordinary request (Snapshot false) may acquire a transient
// Capture, even for a single scan. HTTP owns it for that request, reuses it
// for any internal fills, and releases it after delivery or on failure,
// including cancellation. It uses no cursor registry slot and issues no cursor.
// HTTP replays the same source anchor and limit even if the client changes
// limits. The command injects the coordinated retained adapter for #53.
type PageSource interface {
	Page(context.Context, PageRequest, *store.QueryWork) (PageResult, error)
	// Release is idempotent. It bars new operations while admitted operations
	// keep their references until they return. HTTP calls Release once per
	// acquisition, after its final user drains. Releases of different captures
	// may run concurrently with one another and with Page calls.
	Release(capture string) error
}

type PageFilter struct {
	Start, End time.Time // UTC, half-open
	Contains   string    // case-sensitive literal
}

type PageRequest struct {
	Filter   PageFilter
	Limit    int
	Snapshot bool
	// LastPositionOnly allows the source to omit intermediate row positions
	// for a query that will never issue a cursor.
	LastPositionOnly bool
	// EncodedBytes permits a source to return a complete ordinary query
	// response, if it can prove it fits and has no continuation.
	EncodedBytes int
	// AllowDirectRelease permits an ordinary opening to transfer a pin
	// without a reusable capture ID when no internal fill is needed.
	AllowDirectRelease bool
	Capture            string       // empty on the initial call, set to reuse a view
	After              PagePosition // exclusive, empty at the beginning
	ScanBytes          uint64       // reservation passed to the source by the issuing API
	// GrowScan may increase the total reservation if the pinned view needs
	// more bytes than the preflight estimate. Call synchronously before
	// allocating scan buffers. Admission still uses the API's shared budget.
	GrowScan func(total uint64) error
}

// PagePosition identifies an emitted row within its capture, in timestamp
// and global append ordinal order.
type PagePosition string

type PageRow struct {
	Row      store.Row
	Position PagePosition
}

type PageResult struct {
	Capture   string // nonempty on acquisition of a snapshot or transient view
	Rows      []PageRow
	More      bool      // a further match exists after the last returned row
	ExpiresAt time.Time // optional on acquisition; HTTP caps it at 15 minutes
	// Encoded is optional canonical NDJSON, exclusive with Rows and More.
	// The source charges scan memory through return. HTTP then retains the
	// same backing under its response reservation through delivery. The
	// source keeps Encoded valid until any transferred pin is released.
	Encoded      []byte
	EncodedCount int
	// ReleaseTransient transfers a pin directly to the ordinary request.
	// It is exclusive with Capture and requires AllowDirectRelease.
	// HTTP calls it once after delivery or on error.
	ReleaseTransient func() error
}
