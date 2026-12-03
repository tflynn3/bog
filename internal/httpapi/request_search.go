package httpapi

import (
	"context"
	"errors"
	"io"
	"log"
	"net/http"
	"net/url"
	"runtime/trace"
	"time"

	"bog/internal/ingest"
	"bog/internal/store"
)

type RequestSearch struct {
	Filter     ingest.RequestFilter
	Start, End time.Time
	Limit      int
}

// RequestSearchPhases accumulates elapsed work for a single synchronous scan.
// The command adapter records storage phases before returning to HTTP.
type RequestSearchPhases struct {
	Capture, Scan                     time.Duration
	WALUncovered, WALRead, WALDecode  time.Duration
	RetainedUncovered, RetainedDecode time.Duration
}

type requestSearchPhasesKey struct{}

func RequestSearchPhasesFromContext(ctx context.Context) *RequestSearchPhases {
	p, _ := ctx.Value(requestSearchPhasesKey{}).(*RequestSearchPhases)
	return p
}

// RequestSearchSource pins one retained generation and its committed tail.
type RequestSearchSource interface {
	OpenRequestSearch(context.Context) (RequestSearchCapture, error)
}

// RequestSearchCapture is owned by one admitted operation through delivery.
// ScanBytes bounds the pinned view's scratch and raw result backing. Scan
// returns the ordered prefix, stopping at the limit or when another record
// would necessarily exceed the response byte cap.
type RequestSearchCapture interface {
	ScanBytes(req RequestSearch, responseBytes int) uint64
	Scan(ctx context.Context, req RequestSearch, responseBytes int, work *store.QueryWork, visit func(store.Row) error) error
	Close() error
}

func parseRequestSearch(r *http.Request) (RequestSearch, error) {
	var req RequestSearch
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return req, errors.New("invalid query")
	}
	if err := checkQueryFields(q, "service", "request_id", "start", "end", "limit"); err != nil {
		return req, err
	}
	req.Filter = ingest.RequestFilter{Service: q.Get("service"), RequestID: q.Get("request_id")}
	if req.Filter.Service == "" || req.Filter.RequestID == "" {
		return req, errors.New("service and request_id are required")
	}
	req.Start, req.End, req.Limit, err = parseQueryBounds(q)
	return req, err
}

func (a *API) registerRequestSearch(mux, queries *http.ServeMux, admitted http.Handler) {
	if source, ok := a.captures.source.(RequestSearchSource); ok {
		queries.HandleFunc("/query/requests", func(w http.ResponseWriter, r *http.Request) {
			a.requestSearch(w, r, source)
		})
		mux.Handle("/query/requests", queryGET(admitted))
	}
}

var errRequestResponseFull = errors.New("request search response full")

func (a *API) requestSearch(w http.ResponseWriter, r *http.Request, source RequestSearchSource) {
	ctx := r.Context()
	if trace.IsEnabled() {
		var task *trace.Task
		ctx, task = trace.NewTask(ctx, "request search")
		defer task.End()
	}
	req, err := parseRequestSearch(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if !a.captures.startQuery() {
		writeQueryError(w, ErrQueryCapacityExhausted)
		return
	}
	defer a.captures.finishQuery()

	resources := a.initResources()
	slot, err := a.captures.reserve(resources.captures)
	if err != nil {
		writeQueryError(w, err)
		return
	}
	defer a.captures.done(slot, true)
	scan := queryReservation{budget: &resources.scan}
	defer scan.release()

	var phases RequestSearchPhases
	defer func() {
		a.search.recordRequestPhases(&phases)
		if trace.IsEnabled() {
			trace.Logf(ctx, "request.phases", "%+v", phases)
		}
	}()
	ctx = context.WithValue(ctx, requestSearchPhasesKey{}, &phases)
	started := time.Now()
	region := trace.StartRegion(ctx, "request capture")
	capture, err := source.OpenRequestSearch(ctx)
	region.End()
	phases.Capture = time.Since(started)
	if err != nil {
		writeQueryError(w, err)
		return
	}
	defer a.releaseOneShotCapture(capture, "request search")
	if err := scan.grow(capture.ScanBytes(req, a.maxResponseBytes)); err != nil {
		writeQueryError(w, err)
		return
	}

	work := store.NewQueryWork(ctx, a.queryWorkBudget)
	response := a.newQueryResponse()
	defer response.release()
	visited := 0
	started = time.Now()
	region = trace.StartRegion(ctx, "request scan")
	err = capture.Scan(ctx, req, a.maxResponseBytes, work, func(row store.Row) error {
		visited++
		if visited > req.Limit {
			return errPageSourceContract
		}
		fits, required, err := response.appendRow(row, work)
		if err != nil || fits {
			return err
		}
		if response.size == 0 {
			return &oversizedQueryRecord{a.maxResponseBytes, required}
		}
		return errRequestResponseFull
	})
	region.End()
	phases.Scan = time.Since(started)
	if err == nil || err == errRequestResponseFull {
		err = response.reserveDelivery(work)
	}
	if err != nil {
		writeQueryError(w, err)
		return
	}
	defer trace.StartRegion(ctx, "request delivery").End()
	response.writeOneShot(ctx, w)
}

func (a *API) releaseOneShotCapture(capture io.Closer, operation string) {
	if err := capture.Close(); err != nil {
		log.Printf("release %s capture: %v", operation, err)
		a.captures.mu.Lock()
		a.captures.err = errors.Join(a.captures.err, err)
		a.captures.mu.Unlock()
	}
}

func (b *queryResponse) writeOneShot(ctx context.Context, w http.ResponseWriter) {
	if !b.write(w, "") {
		return
	}
	// net/http may defer buffered bytes until the handler returns. Keep
	// the capture and response reservation through the final write.
	if err := http.NewResponseController(w).Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
		trace.Log(ctx, "query.delivery-error", err.Error())
	}
}
