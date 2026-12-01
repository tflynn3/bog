package httpapi

import (
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"bog/internal/ingest"
	"bog/internal/store"
)

// projectMappingPreview uses an ordinary transient capture: it never publishes
// a cursor or changes the projector used by ingestion and event search.
func (a *API) projectMappingPreview(w http.ResponseWriter, r *http.Request) {
	if !requireProjectMappingMethod(w, r, http.MethodPost) {
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err == nil {
		err = checkQueryFields(q, "start", "end", "limit")
	}
	if err != nil {
		http.Error(w, "invalid query", http.StatusBadRequest)
		return
	}
	start, end, limit, err := parseQueryBounds(q)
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
	// Cover the bounded input and compiler allocations before reading the body.
	memory := queryReservation{budget: &resources.scan}
	defer memory.release()
	if err = memory.grow(8 * ingest.MaxMappingBytes); err != nil {
		writeQueryError(w, err)
		return
	}
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, ingest.MaxMappingBytes))
	if err != nil {
		projectError(w, r, "invalid OCSF mappings", http.StatusBadRequest)
		return
	}
	projector, err := ingest.CompileEventMappings(data)
	if err != nil {
		projectError(w, r, "invalid OCSF mappings", http.StatusBadRequest)
		return
	}
	if err = memory.grow(projector.ScanScratchBytes()); err != nil {
		writeQueryError(w, err)
		return
	}
	if err = resources.reserveSharedCapture(); err != nil {
		writeQueryError(w, err)
		return
	}
	defer resources.releaseSharedCapture()
	req := PageRequest{Filter: PageFilter{Start: start, End: end}, Limit: limit}
	defer func() {
		if req.Capture != "" {
			a.captures.releaseTransient(req.Capture)
		}
	}()
	work := store.NewQueryWork(r.Context(), a.queryWorkBudget)
	response := a.newQueryResponse()
	defer response.release()
	examined, mapped := 0, 0
	for {
		more := false
		err = a.withPage(r.Context(), req, work, func(page PageResult) error {
			if req.Capture == "" {
				req.Capture = page.Capture
			}
			if len(page.Rows) > req.Limit || (page.Capture != "" && page.Capture != req.Capture) {
				return errPageSourceContract
			}
			for _, row := range page.Rows {
				event, ok, err := projector.ProjectWithWork(row.Row.Line, work)
				if err != nil {
					return err
				}
				if ok {
					if err := response.appendEvent(EventRow{Raw: row.Row, Event: event}, work); err != nil {
						return err
					}
					mapped++
				} else {
					fits, _, err := response.appendRow(row.Row, work)
					if err != nil {
						return err
					}
					if !fits {
						return ErrQueryResponseCapacityExhausted
					}
					// Replace the terminating brace and newline with the nullable event.
					last := len(response.rows) - 1
					extra := []byte(",\"event\":null}\n")
					if response.size+len(extra)-2 > response.maxBytes {
						return ErrQueryResponseCapacityExhausted
					}
					old := response.rows[last]
					if err := response.reserved.grow(uint64(len(old) - 2 + len(extra))); err != nil {
						return err
					}
					replacement := make([]byte, 0, len(old)-2+len(extra))
					replacement = append(replacement, old[:len(old)-2]...)
					replacement = append(replacement, extra...)
					response.rows[last] = replacement
					response.reserved.ReleaseQueryBytes(uint64(len(old)))
					response.size += len(extra) - 2
				}
				examined++
			}
			more = page.More && examined < limit
			if more {
				if req.Capture == "" || len(page.Rows) == 0 {
					return errPageSourceContract
				}
				pos := page.Rows[len(page.Rows)-1].Position
				if !validOpaque(string(pos)) || pos == req.After {
					return errPageSourceContract
				}
				req.After = PagePosition(strings.Clone(string(pos)))
				req.Limit = limit - examined
			}
			return nil
		})
		if err != nil {
			writeQueryError(w, err)
			return
		}
		if !more {
			break
		}
	}
	prefix := fmt.Sprintf("{\"examined\":%d,\"mapped\":%d,\"unmapped\":%d,\"rows\":[", examined, mapped, examined-mapped)
	overhead := len(prefix) + 2 + max(0, examined-1)
	if response.size+overhead > response.maxBytes {
		writeQueryError(w, ErrQueryResponseCapacityExhausted)
		return
	}
	if err = response.reserved.grow(uint64(overhead)); err == nil {
		err = work.Charge(queryDeliveryWork(response.size + overhead))
	}
	if err != nil {
		writeQueryError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if _, err = io.WriteString(w, prefix); err != nil {
		panic(http.ErrAbortHandler)
	}
	for i, row := range response.rows {
		if i > 0 {
			if _, err = io.WriteString(w, ","); err != nil {
				panic(http.ErrAbortHandler)
			}
		}
		if _, err = w.Write(row[:len(row)-1]); err != nil {
			panic(http.ErrAbortHandler)
		}
	}
	if _, err = io.WriteString(w, "]}\n"); err != nil {
		panic(http.ErrAbortHandler)
	}
}
