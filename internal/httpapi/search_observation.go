package httpapi

import (
	"net/http"
	"time"
)

// SearchRoute identifies a registered search endpoint.
type SearchRoute string

const (
	SearchRouteQuery  SearchRoute = "query"
	SearchRouteEvents SearchRoute = "events"
)

// SearchResult classifies a completed search request.
type SearchResult string

const (
	SearchResultMatch      SearchResult = "match"
	SearchResultEmpty      SearchResult = "empty"
	SearchResultWorkBudget SearchResult = "work_budget"
	SearchResultOther      SearchResult = "other"
)

// SearchObserver receives one observation after each search GET returns,
// including admission refusals and the time spent in handler cleanup.
// It may be called concurrently.
type SearchObserver func(route SearchRoute, result SearchResult, elapsed time.Duration)

func (observe SearchObserver) wrap(route SearchRoute, next http.Handler) http.Handler {
	if observe == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		response := searchResponseWriter{ResponseWriter: w}
		next.ServeHTTP(&response, r)
		observe(route, response.result(), time.Since(start))
	})
}

type searchResponseWriter struct {
	http.ResponseWriter
	status              int
	hasBody             bool
	workBudgetExhausted bool
}

func (w *searchResponseWriter) WriteHeader(status int) {
	w.ResponseWriter.WriteHeader(status)
	if w.status == 0 && (status >= 200 || status == http.StatusSwitchingProtocols) {
		w.status = status
	}
}

func (w *searchResponseWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	n, err := w.ResponseWriter.Write(p)
	w.hasBody = w.hasBody || n > 0
	return n, err
}

func (w *searchResponseWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *searchResponseWriter) result() SearchResult {
	switch {
	case w.workBudgetExhausted:
		return SearchResultWorkBudget
	case w.status != 0 && w.status != http.StatusOK:
		return SearchResultOther
	case w.hasBody:
		return SearchResultMatch
	default:
		return SearchResultEmpty
	}
}
