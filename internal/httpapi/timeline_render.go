package httpapi

import (
	"context"
	"encoding/base64"
	"errors"
	"html/template"
	"io"
	"iter"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"bog/internal/store"
)

var timelineTemplate = parseTimelineTemplate("timeline.html")

func parseTimelineTemplate(name string) *template.Template {
	return template.Must(template.New(name).
		Funcs(template.FuncMap{
			"pivot":            timelinePivot,
			"rawChunks":        timelineRawChunks,
			"rawTextChunks":    timelineRawTextChunks,
			"rawContainsNUL":   timelineRawContainsNUL,
			"rawPayloadChunks": timelineRawPayloadChunks,
		}).
		ParseFS(browserAssets, "browser/"+name, "browser/timeline-fields.html"))
}

var timelineWatchEnabled = func() bool { _, err := browserAssets.ReadFile("browser/timeline-watch.js"); return err == nil }()

type timelineView struct {
	Start, End, Key, Value              string
	Prefix                              string
	Rows                                []timelineRow
	Omitted, Searched, Watch, CanReport bool
	Shared                              bool
	ReportProjects                      map[string]bool
}

func (v timelineView) CanSelect(row timelineRow) bool {
	if v.Shared {
		return v.ReportProjects[row.ProjectID()]
	}
	return v.CanReport
}

func (v timelineView) HasReportRows() bool {
	for _, row := range v.Rows {
		if v.CanSelect(row) {
			return true
		}
	}
	return false
}

func (v timelineView) ReportRowID(row timelineRow) string {
	if v.Shared {
		return projectTimelineReportRowID(row)
	}
	return timelineReportRowID(row.Position)
}

type timelineReportView struct {
	timelineView
	RestoreRawLines bool
}

func timelinePivot(prefix, start, end, key, value string) string {
	q := url.Values{"start": {start}, "end": {end}, "key": {key}, "value": {value}}
	return prefix + "/timeline?" + q.Encode()
}

const timelineRawChunkBytes = 4 << 10

var timelineRawEscaper = strings.NewReplacer(
	"&", "&amp;",
	"<", "&lt;",
	">", "&gt;",
	`"`, "&#34;",
	"'", "&#39;",
	"\r", "&#13;",
)

func timelineRawChunks(line string) iter.Seq[template.HTML] {
	return func(yield func(template.HTML) bool) {
		// The parser discards an initial LF in pre.
		if strings.HasPrefix(line, "\n") && !yield("\n") {
			return
		}
		timelineRawTextChunks(line)(yield)
	}
}

func timelineRawTextChunks(line string) iter.Seq[template.HTML] {
	return func(yield func(template.HTML) bool) {
		for len(line) > 0 {
			n := min(len(line), timelineRawChunkBytes)
			// HTML text writes are consecutive bytes, including when a UTF-8
			// sequence straddles two chunks.
			if !yield(template.HTML(timelineRawEscaper.Replace(line[:n]))) {
				return
			}
			line = line[n:]
		}
	}
}

func timelineRawContainsNUL(line string) bool {
	return strings.IndexByte(line, 0) >= 0
}

func timelineRawPayloadChunks(line string) iter.Seq[string] {
	return func(yield func(string) bool) {
		// HTML parsing drops or replaces NUL. Encode the original UTF-8 bytes
		// in an attribute for restoration as text by the browser.
		// Multiples of three keep Base64 padding at the end of the attribute.
		const chunkBytes = timelineRawChunkBytes - timelineRawChunkBytes%3
		for len(line) > 0 {
			n := min(len(line), chunkBytes)
			if !yield(base64.URLEncoding.EncodeToString([]byte(line[:n]))) {
				return
			}
			line = line[n:]
		}
	}
}

func (a *API) renderTimeline(w http.ResponseWriter, v timelineView, memory *queryReservation, work *store.QueryWork) {
	body, err := a.prepareTimelineHTML(timelineTemplate, v, memory, work)
	if err != nil {
		writeTimelineRenderError(w, err)
		return
	}
	writeTimelineHTML(w, body)
}

func (a *API) prepareTimelineHTML(page *template.Template, v timelineView, memory *queryReservation, work *store.QueryWork) ([]byte, error) {
	return prepareTimelineHTML(page, v, memory, work, a.maxResponseBytes)
}

func prepareTimelineHTML(page *template.Template, v timelineView, memory *queryReservation, work *store.QueryWork, maxResponseBytes int) ([]byte, error) {
	// Raw text reaches the template one chunk at a time. Other expressions
	// can hold escaped fields, percent-encoded pivots, and formatter copies.
	largestText := max(timelineEscapedTextBytes(v.Value), timelineEscapedTextBytes(v.Start), timelineEscapedTextBytes(v.End))
	var largestRawChunk, largestID uint64
	report := page == timelineReportTemplate
	restoreRawLines := false
	for _, row := range v.Rows {
		rawWork := queryDeliveryWork(len(row.Row.Line) + len(row.Previous) + len(row.Next))
		if report || v.Shared {
			// Reserve the raw input passes for NUL detection here and in
			// the template, and for escaping or Base64 encoding.
			rawWork *= 3
		}
		if err := work.Charge(rawWork, 1+cursorBlockWork(len(row.Position))); err != nil {
			return nil, err
		}
		if report && !restoreRawLines {
			restoreRawLines = timelineRawContainsNUL(row.Row.Line) ||
				timelineRawContainsNUL(row.Previous) || timelineRawContainsNUL(row.Next)
		}
		largestRawChunk = max(largestRawChunk, uint64(min(timelineRawChunkBytes,
			max(len(row.Row.Line), len(row.Previous), len(row.Next)))))
		event := row.Event
		largestText = max(largestText, timelineEscapedTextBytes(string(row.Position)),
			timelineEscapedTextBytes(event.User), timelineEscapedTextBytes(event.SourceIP),
			timelineEscapedTextBytes(event.ActorUID), timelineEscapedTextBytes(event.UserUID),
			timelineEscapedTextBytes(event.CommandLine), timelineEscapedTextBytes(event.Method), timelineEscapedTextBytes(event.Path))
		if page == timelineTemplate {
			for _, ids := range row.IDs {
				for _, id := range ids {
					largestID = max(largestID, uint64(len(id)))
				}
			}
		}
	}
	scratch := queryReservation{budget: memory.budget}
	defer scratch.release()
	pivotBytes := 32 * (largestID + uint64(len(v.Start)+len(v.End)))
	// Each input byte expands to at most five output bytes. Allow for the
	// encoder's buffer and string, plus template formatting and write copies.
	// Base64 chunks fit the same allowance, including the input byte slice.
	rawScratch := 4 * 5 * largestRawChunk
	if err := scratch.grow(2048 + max(rawScratch, 8*largestText, pivotBytes)); err != nil {
		return nil, err
	}
	body := timelineBuffer{limit: maxResponseBytes, memory: memory, work: work}
	var data any = v
	if report {
		data = timelineReportView{v, restoreRawLines}
	}
	if err := page.Execute(&body, data); err != nil {
		return nil, err
	}
	scratch.release()
	if err := work.Charge(queryDeliveryWork(len(body.data))); err != nil {
		return nil, err
	}
	return body.data, nil
}

func writeTimelineRenderError(w http.ResponseWriter, err error) {
	if errors.Is(err, ErrQueryResponseCapacityExhausted) || errors.Is(err, store.ErrQueryWorkExhausted) ||
		errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		writeQueryError(w, err)
		return
	}
	log.Printf("render timeline: %v", err)
	http.Error(w, "timeline unavailable", http.StatusInternalServerError)
}

func writeTimelineHTML(w http.ResponseWriter, body []byte) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	n, err := w.Write(body)
	if err == nil && n != len(body) {
		err = io.ErrShortWrite
	}
	if err != nil {
		log.Printf("serve timeline: %v", err)
	}
}

// Budget for html/template's text and quoted-attribute escaping.
func timelineEscapedTextBytes(s string) uint64 {
	n := uint64(len(s))
	for i := range len(s) {
		switch s[i] {
		case '&', '"', '\'', '+':
			n += 4
		case '<', '>':
			n += 3
		case 0:
			n += 2
		}
	}
	return n
}

// timelineBuffer admits output before allocating and refuses oversized HTML.
type timelineBuffer struct {
	data   []byte
	limit  int
	memory *queryReservation
	work   *store.QueryWork
}

func (b *timelineBuffer) Write(p []byte) (int, error) {
	if len(p) > b.limit-len(b.data) {
		return 0, ErrQueryResponseCapacityExhausted
	}
	if err := b.work.Charge(queryDeliveryWork(len(p))); err != nil {
		return 0, err
	}
	size := len(b.data) + len(p)
	if oldCap := cap(b.data); size > oldCap {
		newCap := max(size, oldCap+min(oldCap, b.limit-oldCap))
		if err := b.memory.grow(uint64(newCap)); err != nil {
			return 0, err
		}
		data := make([]byte, len(b.data), newCap)
		copy(data, b.data)
		b.data = data
		b.memory.ReleaseQueryBytes(uint64(oldCap))
	}
	b.data = append(b.data, p...)
	return len(p), nil
}
