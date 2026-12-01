package httpapi

import (
	"errors"
	"html/template"
	"io/fs"
	"log"
	"net/http"
	"strconv"
	"time"

	"bog/internal/patterns"
	"bog/internal/store"
)

var patternTemplateFuncs = template.FuncMap{
	"rawTextChunks":    timelineRawTextChunks,
	"rawContainsNUL":   timelineRawContainsNUL,
	"rawPayloadChunks": timelineRawPayloadChunks,
}

var patternsPage = loadPatternsPage()

func loadPatternsPage() *template.Template {
	const path = "browser/patterns.html"
	t := template.New("patterns.html").Funcs(patternTemplateFuncs)
	raw, err := browserAssets.ReadFile(path)
	switch {
	case err == nil:
		return template.Must(t.Parse(string(raw)))
	case errors.Is(err, fs.ErrNotExist):
		// The index supplies a basic view until the standalone template is
		// present. Either template consumes the same runtime view.
		return template.Must(t.ParseFS(browserAssets, "browser/index.html")).Lookup("patterns.html")
	default:
		panic(err)
	}
}

type patternsView struct {
	Prefix, Start, End, Limit, Pattern, Field, Op, Value string
	Patterns                                             []patterns.Template
	Rows                                                 []patternRow
	Status                                               string
}

func (a *API) renderPatterns(w http.ResponseWriter, r *http.Request, req patternRequest, model *patterns.Model, rows patternMatches, scan *queryReservation, work *store.QueryWork) error {
	catalogWork, catalogBytes := model.CatalogBounds()
	if err := work.Charge(catalogWork); err != nil {
		return err
	}
	if err := scan.grow(catalogBytes + 256*uint64(len(rows))); err != nil {
		return err
	}
	v := patternsView{
		Prefix: browserProjectPrefix(r.Context()), Limit: strconv.Itoa(req.limit),
		Pattern: req.pattern, Field: req.field, Op: req.op, Value: req.value,
		Patterns: model.Catalog(), Rows: make([]patternRow, 0, len(rows)),
	}
	if req.search {
		v.Start, v.End = req.start.Format(time.RFC3339Nano), req.end.Format(time.RFC3339Nano)
		if len(rows) == 0 {
			v.Status = "No matching rows."
		}
	}
	if len(v.Patterns) == 0 {
		v.Status = "No recurring patterns learned yet."
	}
	var rawBytes uint64
	for _, row := range rows {
		v.Rows = append(v.Rows, row.patternRow)
		rawBytes = max(rawBytes, row.bytes)
	}
	memory := queryReservation{budget: &a.initResources().response}
	defer memory.release()
	scratch := queryReservation{budget: memory.budget}
	defer scratch.release()
	if err := scratch.grow(32 * (2048 + rawBytes + uint64(len(v.Value)))); err != nil {
		return err
	}
	body := timelineBuffer{limit: a.maxResponseBytes, memory: &memory, work: work}
	if err := patternsPage.Execute(&body, v); err != nil {
		log.Printf("render patterns: %v", err)
		return err
	}
	scratch.release()
	if err := work.Charge(queryDeliveryWork(len(body.data))); err != nil {
		return err
	}
	writeTimelineHTML(w, body.data)
	return nil
}
