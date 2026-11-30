package httpapi

import (
	"context"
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

var timelineTemplate = template.Must(template.New("timeline.html").
	Funcs(template.FuncMap{"pivot": timelinePivot, "rawChunks": timelineRawChunks}).
	ParseFS(browserAssets, "browser/timeline.html"))
var timelineWatchEnabled = func() bool { _, err := browserAssets.ReadFile("browser/timeline-watch.js"); return err == nil }()

type timelineView struct {
	Start, End, Key, Value   string
	Rows                     []timelineRow
	Omitted, Searched, Watch bool
}

func timelinePivot(start, end, key, value string) string {
	q := url.Values{"start": {start}, "end": {end}, "key": {key}, "value": {value}}
	return "/timeline?" + q.Encode()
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
		// The parser discards an initial LF in pre and normalizes literal CRs.
		// The extra LF and escaped CRs preserve the original text in the DOM.
		if strings.HasPrefix(line, "\n") && !yield("\n") {
			return
		}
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

func (a *API) renderTimeline(w http.ResponseWriter, v timelineView, memory *queryReservation, work *store.QueryWork) {
	// Raw text reaches the template one chunk at a time. Other expressions
	// can hold escaped fields, percent-encoded pivots, and formatter copies.
	largestText := max(timelineEscapedTextBytes(v.Value), timelineEscapedTextBytes(v.Start), timelineEscapedTextBytes(v.End))
	var largestRawChunk, largestID uint64
	for _, row := range v.Rows {
		if err := work.Charge(queryDeliveryWork(len(row.Row.Line) + len(row.Previous) + len(row.Next))); err != nil {
			writeQueryError(w, err)
			return
		}
		largestRawChunk = max(largestRawChunk, uint64(min(timelineRawChunkBytes,
			max(len(row.Row.Line), len(row.Previous), len(row.Next)))))
		event := row.Event
		largestText = max(largestText, timelineEscapedTextBytes(string(row.Position)),
			timelineEscapedTextBytes(event.User), timelineEscapedTextBytes(event.SourceIP),
			timelineEscapedTextBytes(event.ActorUID), timelineEscapedTextBytes(event.UserUID),
			timelineEscapedTextBytes(event.CommandLine), timelineEscapedTextBytes(event.Method), timelineEscapedTextBytes(event.Path))
		for _, ids := range row.IDs {
			for _, id := range ids {
				largestID = max(largestID, uint64(len(id)))
			}
		}
	}
	scratch := queryReservation{budget: memory.budget}
	defer scratch.release()
	pivotBytes := 32 * (largestID + uint64(len(v.Start)+len(v.End)))
	// Each input byte expands to at most five output bytes. Allow for the
	// replacer's buffer and string, plus template formatting and write copies.
	rawScratch := 4 * 5 * largestRawChunk
	if err := scratch.grow(2048 + max(rawScratch, 8*largestText, pivotBytes)); err != nil {
		writeQueryError(w, err)
		return
	}
	body := timelineBuffer{limit: a.maxResponseBytes, memory: memory, work: work}
	if err := timelineTemplate.Execute(&body, v); err != nil {
		if errors.Is(err, ErrQueryResponseCapacityExhausted) || errors.Is(err, store.ErrQueryWorkExhausted) ||
			errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			writeQueryError(w, err)
			return
		}
		log.Printf("render timeline: %v", err)
		http.Error(w, "timeline unavailable", 500)
		return
	}
	scratch.release()
	if err := work.Charge(queryDeliveryWork(len(body.data))); err != nil {
		writeQueryError(w, err)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Length", strconv.Itoa(len(body.data)))
	n, err := w.Write(body.data)
	if err == nil && n != len(body.data) {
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
