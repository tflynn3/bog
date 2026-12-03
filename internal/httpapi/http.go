package httpapi

import (
	"context"
	"crypto/rand"
	"net/http"

	"bog/internal/store"
)

type API struct {
	captures         queryCaptures
	watch            timelineWatchSessions
	legacy           *legacyPageSource
	routes           http.Handler
	wal              appender
	fatal            func()
	slots            chan struct{}
	ingestBytes      *queryByteBudget
	standaloneIngest *ingestByteAdmission
	maxResponseBytes int
	queryWorkBudget  uint64
	search           searchHistogram
	patternQuery     patternQueryMetrics
	cursorKey        [32]byte
}

const (
	DefaultQueryMaxResponseBytes = 32 << 20
	DefaultQueryConcurrency      = 8
	DefaultQueryWorkBudget       = 128 << 20
)

func New(s *store.Store, w appender) http.Handler {
	return NewWithQueryMaxResponseBytes(s, w, DefaultQueryMaxResponseBytes)
}

// NewWithQueryMaxResponseBytes sets the maximum encoded NDJSON body size.
func NewWithQueryMaxResponseBytes(s *store.Store, w appender, maxBytes int) http.Handler {
	return NewWithQueryLimits(s, w, maxBytes, DefaultQueryConcurrency, DefaultQueryWorkBudget)
}

// NewWithQueryLimits limits response bytes, concurrent queries, and work per query.
// Admission returns 503 "query capacity exhausted" and the work limit returns
// 503 "query work budget exhausted". Cancellation detected before response
// commit returns 408 "request cancelled". These errors use plain text. Each
// handler has its own signing key for continuation cursors. The returned
// handler is an *API and exposes Close and RetireQueryCapture.
func NewWithQueryLimits(s *store.Store, w appender, maxBytes, concurrency int, workBudget uint64) http.Handler {
	source := &legacyPageSource{store: s}
	a := newAPIForSource(source, w, maxBytes, workBudget)
	a.legacy = source
	a.routes = a.handler(concurrency)
	return a
}

// NewWithPageSource installs the storage adapter for both ordinary and snapshot
// queries. For the retained runtime, the command coordinates acquisition with
// append and generation activation. Size workBudget for the capture, the
// certified matching prefix, and encoding. Drain HTTP and call Close before
// closing the storage owner.
func NewWithPageSource(source PageSource, w appender, maxBytes, concurrency int, workBudget uint64) *API {
	a := newAPIForSource(source, w, maxBytes, workBudget)
	a.routes = a.handler(concurrency)
	return a
}

func (a *API) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	a.routes.ServeHTTP(w, r)
}

// Close retires captures and waits for admitted capture users and source
// releases. The context limits the wait. The caller separately stops
// admission and drains the HTTP server before closing the source owner.
func (a *API) Close(ctx context.Context) error {
	a.watch.close()
	return a.captures.close(ctx)
}

func newAPIForSource(source PageSource, w appender, maxBytes int, workBudget uint64) *API {
	if maxBytes <= 0 {
		panic("query response byte limit must be positive")
	}
	if workBudget == 0 {
		panic("query work budget must be positive")
	}
	a := &API{
		wal:              w,
		maxResponseBytes: maxBytes, queryWorkBudget: workBudget,
		captures: queryCaptures{
			source: source, live: make(map[uint64]*queryCapture), drained: make(chan struct{}),
		},
	}
	a.initIngest()
	if _, err := rand.Read(a.cursorKey[:]); err != nil {
		panic(err)
	}
	return a
}

func (a *API) handler(concurrency int) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/", a.BrowserHandler(nil))
	mux.HandleFunc("/healthz", health)
	mux.HandleFunc("/ingest", a.ingest)
	queryRoutes := http.NewServeMux()
	admitted := queryAdmission(concurrency, queryRoutes)
	a.registerInvestigationRoutes(mux, queryRoutes, admitted)
	a.registerTimelineReport(mux, queryRoutes, admitted)
	a.registerRequestSearch(mux, queryRoutes, admitted)
	return mux
}

func (a *API) registerTimelineReport(mux, queryRoutes *http.ServeMux, admitted http.Handler) {
	queryRoutes.HandleFunc("/timeline/report", a.timelineReport)
	mux.HandleFunc("/timeline/report", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		admitted.ServeHTTP(w, r)
	})
}

// The outer mux selects methods before admission. The inner mux uses the
// same admission gate for every investigation route on this issuer.
func (a *API) registerInvestigationRoutes(mux, queryRoutes *http.ServeMux, admitted http.Handler) {
	a.registerPatterns(mux, queryRoutes, admitted)
	queryRoutes.HandleFunc("/query", withScopedProjectSearch(a.query))
	if source, ok := a.captures.source.(TimelineWatchSource); ok && timelineWatchEnabled {
		queryRoutes.HandleFunc("/timeline", func(w http.ResponseWriter, r *http.Request) {
			a.timelineWithWatch(w, r, source)
		})
		queryRoutes.HandleFunc(timelineWatchPath, func(w http.ResponseWriter, r *http.Request) {
			a.serveTimelineWatch(w, r, source)
		})
		mux.HandleFunc(timelineWatchPath, func(w http.ResponseWriter, r *http.Request) {
			switch r.Method {
			case http.MethodGet, http.MethodDelete:
				admitted.ServeHTTP(w, r)
			default:
				w.Header().Set("Allow", "GET, DELETE")
				w.WriteHeader(http.StatusMethodNotAllowed)
			}
		})
	} else {
		queryRoutes.HandleFunc("/timeline", a.timeline)
	}
	mux.Handle("/timeline", queryGET(admitted))
	mux.HandleFunc("/query", a.queryMethods(a.observeSearch(searchRouteQuery, admitted)))
	if source, ok := a.captures.source.(EventSource); ok {
		queryRoutes.HandleFunc("/events", withScopedProjectSearch(func(w http.ResponseWriter, r *http.Request) {
			a.events(w, r, source)
		}))
		mux.Handle("/events", queryGET(a.observeSearch(searchRouteEvents, admitted)))
	}
}
func (a *API) queryMethods(query http.Handler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			query.ServeHTTP(w, r)
		case http.MethodDelete:
			a.ServeQueryRetirement(w, r)
		default:
			w.Header().Set("Allow", "GET, DELETE")
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}
}

func health(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Length", "0")
	w.WriteHeader(http.StatusOK)
}
