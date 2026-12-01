package httpapi

import (
	"container/heap"
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"bog/internal/patterns"
	"bog/internal/store"
)

const (
	patternsPath     = "/patterns"
	patternsRowsPath = "/patterns/rows"
)

func (a *API) registerPatterns(mux, queries *http.ServeMux, admitted http.Handler) {
	source, ok := a.captures.source.(PatternSource)
	if !ok {
		return
	}
	add := func(path string, html bool) {
		queries.HandleFunc(path, withScopedProjectSearch(func(w http.ResponseWriter, r *http.Request) {
			a.servePatterns(w, r, source, html)
		}))
		mux.Handle(path, queryGET(admitted))
	}
	add(patternsRowsPath, false)
	if a.hasPatternsPage() {
		add(patternsPath, true)
	}
}

func (a *API) hasPatternsPage() bool {
	_, ok := a.captures.source.(PatternSource)
	return ok && patternsPage != nil
}

type patternRequest struct {
	start, end                time.Time
	limit                     int
	pattern, field, op, value string
	search                    bool
}

func parsePatterns(r *http.Request, html bool) (req patternRequest, err error) {
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return req, errors.New("invalid query")
	}
	if err := checkQueryFields(q, "start", "end", "limit", "pattern", "field", "op", "value"); err != nil {
		return req, err
	}
	req.pattern, req.field, req.op, req.value = q.Get("pattern"), q.Get("field"), q.Get("op"), q.Get("value")
	if html && req.field == "" && req.value == "" && req.op == "eq" {
		req.op = ""
	}
	if req.field != "" {
		if req.pattern == "" || (req.op != "eq" && req.op != "gte") || !q.Has("value") {
			return req, errors.New("field filters require pattern, field, op=eq or op=gte, and value")
		}
	} else if req.op != "" || req.value != "" || !html && (q.Has("field") || q.Has("op") || q.Has("value")) {
		return req, errors.New("field filters require a field")
	}
	if len(req.pattern) > 32 || len(req.field) > 8 || len(req.value) > 8<<10 || !utf8.ValidString(req.value) {
		return req, errors.New("invalid pattern filter")
	}
	// Opening the page without a window shows the inferred catalog.
	if html && !q.Has("start") && !q.Has("end") && !q.Has("limit") && req.field == "" {
		req.limit = 500
		return req, nil
	}
	req.start, req.end, req.limit, err = parseQueryBounds(q)
	req.search = true
	return req, err
}

type patternRow struct {
	TS      string           `json:"ts"`
	Line    string           `json:"line"`
	Pattern string           `json:"pattern"`
	Fields  []patterns.Value `json:"fields"`
}

type patternMatch struct {
	patternRow
	position TimelineWatchPosition
	bytes    uint64
}

// A max heap retains the earliest matching rows even when the pinned source
// visits its checkpoint runs, WAL, or paired members out of timestamp order.
type patternMatches []patternMatch

func (h patternMatches) Len() int           { return len(h) }
func (h patternMatches) Less(i, j int) bool { return h[i].position.Compare(h[j].position) > 0 }
func (h patternMatches) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *patternMatches) Push(row any)      { *h = append(*h, row.(patternMatch)) }
func (h *patternMatches) Pop() any {
	last := len(*h) - 1
	row := (*h)[last]
	(*h)[last] = patternMatch{}
	*h = (*h)[:last]
	return row
}

func (a *API) servePatterns(w http.ResponseWriter, r *http.Request, source PatternSource, html bool) {
	req, err := parsePatterns(r, html)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if !a.captures.startQuery() {
		writeQueryError(w, ErrQueryCapacityExhausted)
		return
	}
	defer a.captures.finishQuery()

	model := source.PatternModel()
	predicate, err := model.Predicate(req.pattern, req.field, req.op, req.value)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	work := store.NewQueryWork(r.Context(), a.queryWorkBudget)
	serve := func(rows patternMatches, memory *queryReservation) error {
		if html {
			return a.renderPatterns(w, r, req, model, rows, memory, work)
		}
		return a.writePatternRows(w, rows, work)
	}
	if !req.search || !req.start.Before(req.end) || model.Through() == 0 {
		memory := queryReservation{budget: &a.initResources().scan}
		defer memory.release()
		err = serve(nil, &memory)
	} else {
		err = a.withPatternRows(r.Context(), source, work, func(capture PatternRows, memory *queryReservation) error {
			var observed PatternQueryObserver
			rows, err := matchPatternRows(r.Context(), capture, model, predicate, req, memory, work, &observed)
			a.patternQuery.add(&observed)
			if err != nil {
				return err
			}
			return serve(rows, memory)
		})
	}
	if err != nil {
		writeQueryError(w, err)
	}
}

func (a *API) withPatternRows(ctx context.Context, source PatternSource, work *store.QueryWork, use func(PatternRows, *queryReservation) error) error {
	resources := a.initResources()
	slot, err := a.captures.reserve(resources.captures)
	if err != nil {
		return err
	}
	defer a.captures.done(slot, true)
	capture, err := source.OpenPatternRows(ctx, work)
	if err != nil {
		return err
	}
	defer func() {
		if err := capture.Close(); err != nil {
			log.Printf("release pattern capture: %v", err)
			a.captures.mu.Lock()
			a.captures.err = errors.Join(a.captures.err, err)
			a.captures.mu.Unlock()
		}
	}()
	memory := queryReservation{budget: &resources.scan}
	defer memory.release()
	return use(capture, &memory)
}

func matchPatternRows(ctx context.Context, capture PatternRows, model *patterns.Model, predicate patterns.Predicate, req patternRequest, memory *queryReservation, work *store.QueryWork, observer *PatternQueryObserver) (patternMatches, error) {
	if model.Through() > capture.NextOrdinal() {
		return nil, errPageSourceContract
	}
	// One tokenizer and one set of temporary field values, plus the heap's
	// headers. Charge the raw line and field copies as matches enter the heap.
	scratch := queryReservation{budget: memory.budget}
	defer scratch.release()
	if err := scratch.grow(capture.ScanBytes()); err != nil {
		return nil, err
	}
	if err := scratch.grow(32 << 10); err != nil {
		return nil, err
	}
	if err := memory.grow(uint64(req.limit) * 256); err != nil {
		return nil, err
	}
	rows := make(patternMatches, 0, req.limit)
	visit := func(ordinal uint64, row store.Row) error {
		position := TimelineWatchPosition{Time: row.TS, Ordinal: ordinal}
		if err := work.Charge(1); err != nil {
			return err
		}
		full := len(rows) == req.limit
		if full && position.Compare(rows[0].position) >= 0 {
			return nil
		}
		if err := work.Charge(uint64(len(row.Line)), model.MatchWork(row.Line)); err != nil {
			return err
		}
		id, fields, ok := model.Match(row.Line, predicate)
		if !ok {
			return nil
		}
		size := patternRowBytes(row.Line, fields)
		if err := work.Charge(16, queryDeliveryWork(int(size))); err != nil {
			return err
		}
		if err := memory.grow(size); err != nil {
			return err
		}
		for i := range fields {
			if value, ok := fields[i].Value.(string); ok {
				fields[i].Value = strings.Clone(value)
			}
		}
		match := patternMatch{
			patternRow: patternRow{
				TS: row.TS.UTC().Format(time.RFC3339Nano), Line: strings.Clone(row.Line), Pattern: id, Fields: fields,
			},
			position: position, bytes: size,
		}
		if full {
			memory.ReleaseQueryBytes(rows[0].bytes)
			rows[0] = match
			heap.Fix(&rows, 0)
		} else {
			heap.Push(&rows, match)
		}
		return nil
	}
	var err error
	if matching, ok := capture.(PatternMatchingRows); ok {
		err = matching.VisitMatching(ctx, req.start, req.end, 0, model.Through(), model, predicate, work, observer, visit)
	} else {
		err = capture.Visit(ctx, req.start, req.end, 0, model.Through(), work, func(ordinal uint64, row store.Row) error {
			observer.RawRowReconstructed()
			return visit(ordinal, row)
		})
	}
	if err != nil {
		return nil, err
	}
	if err := work.Charge(uint64(len(rows)) * 16); err != nil {
		return nil, err
	}
	slices.SortFunc(rows, func(a, b patternMatch) int { return a.position.Compare(b.position) })
	return rows, nil
}

func patternRowBytes(line string, fields []patterns.Value) uint64 {
	n := uint64(len(line) + 128 + 96*cap(fields))
	for _, field := range fields {
		if s, ok := field.Value.(string); ok {
			n += uint64(len(s))
		}
	}
	return n
}

func (a *API) writePatternRows(w http.ResponseWriter, rows patternMatches, work *store.QueryWork) error {
	response := a.newQueryResponse()
	defer response.release()
	scratch := queryReservation{budget: response.reserved.budget}
	defer scratch.release()
	for _, row := range rows {
		// Marshal uses an escaped buffer and a copy of its output. Reserve
		// both before allocating, then admit just the complete NDJSON record.
		bound := 32 * row.bytes
		if err := scratch.grow(bound); err != nil {
			return err
		}
		if err := work.Charge(queryDeliveryWork(int(bound))); err != nil {
			return err
		}
		encoded, err := json.Marshal(row.patternRow)
		if err != nil {
			return err
		}
		size := len(encoded) + 1
		if size > response.maxBytes-response.size {
			if response.size == 0 {
				return &oversizedQueryRecord{response.maxBytes, size}
			}
			break
		}
		if err := response.reserved.grow(uint64(size)); err != nil {
			return err
		}
		record := make([]byte, size)
		copy(record, encoded)
		record[size-1] = '\n'
		response.rows = append(response.rows, record)
		response.size += size
		scratch.release()
	}
	if err := response.reserveDelivery(work); err != nil {
		return err
	}
	response.write(w, "")
	return nil
}
