package httpapi

import (
	"errors"
	"html/template"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"time"

	"bog/internal/ingest"
	"bog/internal/store"
)

const projectTimelineCountsPath = "/projects/timeline/counts"

var timelineCountsTemplate = template.Must(template.ParseFS(browserAssets, "browser/timeline-counts.html"))

type timelineCountClassOption struct {
	ID   int
	Name string
}

var timelineCountClasses = []timelineCountClassOption{
	{ingest.HTTPActivity, "HTTP Activity"},
	{ingest.Authentication, "Authentication"},
	{ingest.AccountChange, "Account Change"},
	{ingest.ProcessActivity, "Process Activity"},
}

type timelineCountFormField struct {
	Name    string
	Classes string
	Filter  bool
}

var timelineCountFormFields = func() []timelineCountFormField {
	var fields []timelineCountFormField
	for _, class := range timelineCountClasses {
		predicates := eventPredicateFields(class.ID)
		for _, name := range timelineCountGroupFields(class.ID) {
			i := slices.IndexFunc(fields, func(f timelineCountFormField) bool { return f.Name == name })
			if i < 0 {
				fields = append(fields, timelineCountFormField{Name: name, Filter: slices.Contains(predicates, name)})
				i = len(fields) - 1
			}
			fields[i].Classes += " " + strconv.Itoa(class.ID)
		}
	}
	return fields
}()

type timelineCountView struct {
	Start, End, Step, Group string
	Class                   int
	Searched                bool
	Filters                 url.Values
	Buckets                 []timelineCountBucket
	Series                  []*timelineCountSeries
	linkWork                *store.QueryWork
	predicateBytes          int
}

func (timelineCountView) Classes() []timelineCountClassOption { return timelineCountClasses }
func (timelineCountView) Fields() []timelineCountFormField {
	return timelineCountFormFields
}

func parseTimelineCounts(q url.Values) (timelineCountRequest, error) {
	var req timelineCountRequest
	class, err := parseEventClass(q)
	if err != nil {
		return req, err
	}
	if err := checkEventQueryFields(q, class, "start", "end", "step", "class_uid", "group"); err != nil {
		return req, err
	}
	req.events.Start, req.events.End, _, err = parseQueryBounds(q)
	if err != nil {
		return req, err
	}
	if !req.events.Start.Before(req.events.End) {
		return req, errors.New("invalid range: end must follow start")
	}
	step := q.Get("step")
	req.step, err = strconv.ParseUint(step, 10, 64)
	if err != nil || !decimal.MatchString(step) || req.step == 0 {
		return req, errors.New("invalid step: expected positive whole seconds")
	}
	if req.bucketCount() > maxTimelineCountBuckets {
		return req, errors.New("invalid range: maximum 120 buckets")
	}
	req.group = q.Get("group")
	if !validTimelineCountGroup(class, req.group) {
		return req, errors.New("invalid group for event class")
	}
	req.events.Filter, err = parseEventFilter(q, class)
	return req, err
}

func (h *projectHandler) serveProjectTimelineCounts(w http.ResponseWriter, r *http.Request, account string) {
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
	params, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		http.Error(w, "invalid query", http.StatusBadRequest)
		return
	}
	if len(params) == 0 {
		view := timelineCountView{Class: ingest.HTTPActivity, Step: "60", Group: timelineCountProject}
		memory := queryReservation{budget: &h.timeline.resources.queries.response}
		defer memory.release()
		work := store.NewQueryWork(r.Context(), h.timeline.workBudget)
		if err := h.writeTimelineCounts(w, view, &memory, work, 0); err != nil {
			writeTimelineRenderError(w, err)
		}
		return
	}
	req, err := parseTimelineCounts(params)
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

		memory := queryReservation{budget: &h.timeline.resources.queries.response}
		defer memory.release()
		work := store.NewQueryWork(r.Context(), h.timeline.workBudget)
		// Bucket descriptors and the accumulator's base allocations.
		if err := memory.grow(1024 + 64*req.bucketCount()); err != nil {
			writeQueryError(w, err)
			return
		}
		if err := work.Charge(req.bucketCount()); err != nil {
			writeQueryError(w, err)
			return
		}
		view := timelineCountView{
			Start: req.events.Start.Format(time.RFC3339Nano), End: req.events.End.Format(time.RFC3339Nano),
			Step: strconv.FormatUint(req.step, 10), Group: req.group, Class: req.events.Filter.ClassUID,
			Searched: true, Filters: params, Buckets: req.buckets(),
		}
		counts := timelineCountAccumulator{
			buckets: len(view.Buckets), byValue: make(map[timelineCountValue]*timelineCountSeries),
			memory: &memory, work: work,
		}
		for _, id := range projects {
			var project *timelineCountSeries
			if req.group == timelineCountProject {
				var err error
				project, err = counts.seriesFor(timelineCountValue{Text: id})
				if err != nil {
					writeQueryError(w, err)
					return
				}
			}
			if err := h.scanProjectEventValues(r.Context(), id, req.events, work, counts.visitor(req, project)); err != nil {
				writeEventSourceError(w, err)
				return
			}
		}
		if err := counts.sort(); err != nil {
			writeQueryError(w, err)
			return
		}
		view.Series = counts.series
		if err := h.writeTimelineCounts(w, view, &memory, work, counts.maxText); err != nil {
			writeTimelineRenderError(w, err)
		}
	})).ServeHTTP(w, r)
}

func (h *projectHandler) writeTimelineCounts(w http.ResponseWriter, view timelineCountView, memory *queryReservation, work *store.QueryWork, maxText int) error {
	view.linkWork = work
	for _, field := range timelineCountFormFields {
		value := view.Filters.Get(field.Name)
		if err := work.Charge(queryDeliveryWork(len(value))); err != nil {
			return err
		}
		if view.Filters.Has(field.Name) {
			view.predicateBytes += len(field.Name) + len(value)
		}
	}
	// One link at a time includes all predicates and the largest series
	// selector. Allow for URL encoding, template formatting and escaping.
	scratch := queryReservation{budget: memory.budget}
	if err := scratch.grow(8192 + 40*uint64(maxText+view.predicateBytes)); err != nil {
		return err
	}
	defer scratch.release()
	body := timelineBuffer{limit: h.timeline.maxResponseBytes, memory: memory, work: work}
	if err := timelineCountsTemplate.Execute(&body, view); err != nil {
		return err
	}
	scratch.release()
	if err := work.Charge(queryDeliveryWork(len(body.data))); err != nil {
		return err
	}
	writeTimelineHTML(w, body.data)
	return nil
}

func (v timelineCountView) CellLink(bucket int, series timelineCountValue) (string, error) {
	if err := v.linkWork.Charge(1, queryDeliveryWork(v.predicateBytes+len(series.Text))); err != nil {
		return "", err
	}
	link := timelineCountCell{
		bucket: v.Buckets[bucket], class: v.Class, group: v.Group, series: series,
	}.link(v.Filters)
	// The shared listener admits 16 KiB of request headers plus Go's
	// read-buffer allowance. Refuse a table with a link that cannot fit
	// alongside normal authentication and browser headers.
	if len(link) > 16<<10 {
		return "", ErrQueryResponseCapacityExhausted
	}
	return link, nil
}

func (v timelineCountValue) String() string {
	if v.Text != "" {
		return v.Text
	}
	return strconv.Itoa(v.Number)
}
