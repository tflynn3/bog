package httpapi

import (
	"errors"
	"fmt"
	"html/template"
	"net/http"
	"net/url"
	"time"

	"bog/internal/store"
)

const projectTimelineChangesPath = "/projects/timeline/changes"

var timelineChangesTemplate = template.Must(template.ParseFS(browserAssets, "browser/timeline-changes.html"))

type timelineChangesView struct {
	Start, Split, End string
	Searched          bool
	Changes           []*PatternChange
}

func parsePatternChangeWindow(q url.Values) (PatternChangeWindow, error) {
	var window PatternChangeWindow
	if len(q) != 3 {
		return window, errors.New("expected start, split, and end")
	}
	for _, field := range [...]struct {
		name string
		time *time.Time
	}{{"start", &window.Start}, {"split", &window.Split}, {"end", &window.End}} {
		values := q[field.name]
		if len(values) != 1 {
			return window, fmt.Errorf("expected one %s", field.name)
		}
		ts, err := store.ParseTime(values[0])
		if err != nil {
			return window, fmt.Errorf("invalid %s: expected an RFC3339 timestamp", field.name)
		}
		*field.time = ts
	}
	if !window.Start.Before(window.Split) || !window.Split.Before(window.End) {
		return window, errors.New("start, split, and end must be strictly increasing")
	}
	seconds, nanos := patternWindowSpan(window.Start, window.Split)
	incidentSeconds, incidentNanos := patternWindowSpan(window.Split, window.End)
	if seconds != incidentSeconds || nanos != incidentNanos {
		return window, errors.New("baseline and incident windows must have equal duration")
	}
	return window, nil
}

func patternWindowSpan(start, end time.Time) (seconds int64, nanos int) {
	// Unix-second differences fit across all supported RFC3339 years.
	// time.Duration and a single nanosecond count would overflow.
	seconds = end.Unix() - start.Unix()
	nanos = end.Nanosecond() - start.Nanosecond()
	if nanos < 0 {
		seconds--
		nanos += int(time.Second)
	}
	return seconds, nanos
}

func (h *projectHandler) serveProjectTimelineChanges(w http.ResponseWriter, r *http.Request, account string) {
	w.Header().Set("Cache-Control", "no-store")
	projects := h.searchableProjects(account)
	if len(projects) == 0 {
		projectError(w, r, "forbidden", http.StatusForbidden)
		return
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		projectError(w, r, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	if r.URL.RawQuery == "" {
		memory := queryReservation{budget: &h.timeline.resources.queries.response}
		defer memory.release()
		work := store.NewQueryWork(r.Context(), h.timeline.workBudget)
		if err := h.writeTimelineChanges(w, timelineChangesView{}, nil, &memory, work); err != nil {
			writeTimelineRenderError(w, err)
		}
		return
	}
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		http.Error(w, "invalid query", http.StatusBadRequest)
		return
	}
	window, err := parsePatternChangeWindow(q)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	queryAdmissionWithSlots(h.timeline.resources.querySlots, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		release, ok := h.admitProjectSearches(w, r, projects)
		if !ok {
			return
		}
		defer release()
		h.compareProjectTimelinePatterns(w, r, projects, window)
	})).ServeHTTP(w, r)
}

func (h *projectHandler) compareProjectTimelinePatterns(w http.ResponseWriter, r *http.Request, projects []string, window PatternChangeWindow) {
	memory := queryReservation{budget: &h.timeline.resources.queries.response}
	defer memory.release()
	ctx := r.Context()
	work := store.NewQueryWork(ctx, h.timeline.workBudget)
	if err := memory.grow(1024); err != nil {
		writeQueryError(w, err)
		return
	}
	comparison := patternChangeComparison{
		window: window, work: work, memory: &memory,
	}
	if h.patternChangeEvidence != nil {
		evidenceMemory := queryReservation{budget: memory.budget}
		defer evidenceMemory.release()
		evidence, err := h.patternChangeEvidence(ctx, window, work, &evidenceMemory)
		if err != nil {
			writeQueryError(w, err)
			return
		}
		comparison.evidence, comparison.evidenceMemory = evidence, &evidenceMemory
	}
	for _, id := range projects {
		if err := h.scanProjectPatternChanges(ctx, id, &comparison); err != nil {
			writeQueryError(w, err)
			return
		}
	}
	changes, err := comparison.results()
	if err != nil {
		writeQueryError(w, err)
		return
	}
	if comparison.evidence != nil {
		if err := comparison.evidence.Prepare(changes, work, comparison.evidenceMemory); err != nil {
			writeQueryError(w, err)
			return
		}
	}
	view := timelineChangesView{
		Start:    window.Start.Format(time.RFC3339Nano),
		Split:    window.Split.Format(time.RFC3339Nano),
		End:      window.End.Format(time.RFC3339Nano),
		Searched: true, Changes: changes,
	}
	examples, _ := comparison.evidence.(*patternChangeExamples)
	if err := h.writeTimelineChanges(w, view, examples, &memory, work); err != nil {
		writeTimelineRenderError(w, err)
	}
}

func (h *projectHandler) writeTimelineChanges(w http.ResponseWriter, view timelineChangesView, examples *patternChangeExamples, memory *queryReservation, work *store.QueryWork) error {
	page, data := timelineChangesTemplate, any(view)
	scratchBytes := uint64(8192)
	if examples != nil {
		page = timelineChangesEvidenceTemplate
		data = timelineChangesEvidenceView{view, examples.findings}
		scratchBytes += examples.renderScratch
	}
	// The writer charges the buffered output separately from template scratch.
	scratch := queryReservation{budget: memory.budget}
	defer scratch.release()
	if err := scratch.grow(scratchBytes); err != nil {
		return err
	}
	body := timelineBuffer{limit: h.timeline.maxResponseBytes, memory: memory, work: work}
	if err := page.Execute(&body, data); err != nil {
		return err
	}
	scratch.release()
	if err := work.Charge(queryDeliveryWork(len(body.data))); err != nil {
		return err
	}
	writeTimelineHTML(w, body.data)
	return nil
}
