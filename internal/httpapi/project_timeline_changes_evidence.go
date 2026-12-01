package httpapi

import (
	"context"
	"html/template"
	"strings"

	"bog/internal/ingest"
	"bog/internal/patterns"
	"bog/internal/store"
)

// PatternChangeRowProjector extends a live timeline capture with projection
// of a row supplied by its Delta scan. It reserves scratch before projection
// and visits the borrowed event once, using a zero event for an unmapped row.
type PatternChangeRowProjector interface {
	ProjectPatternChangeRow(row TimelineWatchRow, work *store.QueryWork, memory store.QueryMemory, visit func(ingest.OCSFEvent) error) error
}

var timelineChangesEvidenceTemplate = template.Must(template.New("timeline-changes.html").
	Funcs(template.FuncMap{
		"rawChunks":        timelineRawChunks,
		"rawContainsNUL":   timelineRawContainsNUL,
		"rawPayloadChunks": timelineRawPayloadChunks,
	}).
	ParseFS(browserAssets, "browser/timeline-changes.html", "browser/timeline-fields.html", "browser/timeline-changes-evidence.html"))

// NewPatternChangeExamples collects original lines and their available OCSF
// fields for one admitted comparison.
func NewPatternChangeExamples(_ context.Context, _ PatternChangeWindow, work *store.QueryWork, memory store.QueryMemory) (PatternChangeEvidence, error) {
	if err := work.Charge(1); err != nil {
		return nil, err
	}
	if err := memory.ReserveQueryBytes(256); err != nil {
		return nil, err
	}
	return &patternChangeExamples{}, nil
}

type patternChangeEvidenceKey struct {
	shape   patterns.ShapeKey
	project string
}

type patternChangeExample struct {
	TimelineWatchRow
	Project string
	Event   ingest.OCSFEvent
	bytes   uint64
}

type patternChangeEvidenceFinding struct {
	*PatternChange
	Examples        []*patternChangeExample
	IncludeAssets   bool
	RestoreRawLines bool
}

type timelineChangesEvidenceView struct {
	timelineChangesView
	Changes []patternChangeEvidenceFinding
}

type patternChangeExamples struct {
	candidates    map[patternChangeEvidenceKey]*patternChangeExample
	findings      []patternChangeEvidenceFinding
	renderScratch uint64
}

// Cover each map entry, including bucket slack and growth, independently
// of the candidate backing that can be replaced during the scan.
const patternChangeCandidateEntryBytes = 256

func (e *patternChangeExamples) Record(shape patterns.ShapeKey, project string, row TimelineWatchRow, capture TimelineWatchCapture, work *store.QueryWork, memory store.QueryMemory) error {
	if err := work.Charge(1); err != nil {
		return err
	}
	key := patternChangeEvidenceKey{shape, project}
	previous := e.candidates[key]
	if previous != nil && row.Position.Compare(previous.Position) >= 0 {
		return nil
	}
	projector, ok := capture.(PatternChangeRowProjector)
	if !ok {
		return errPageSourceContract
	}
	return projector.ProjectPatternChangeRow(row, work, memory, func(event ingest.OCSFEvent) error {
		fields := patternChangeEventText(&event)
		textBytes := uint64(len(row.Line))
		for _, field := range fields {
			textBytes += uint64(len(*field))
		}
		if err := work.Charge(textBytes); err != nil {
			return err
		}
		ownedBytes := 256 + textBytes
		reserve := ownedBytes
		if previous == nil {
			reserve += patternChangeCandidateEntryBytes
		}
		if err := memory.ReserveQueryBytes(reserve); err != nil {
			return err
		}
		row.Line = strings.Clone(row.Line)
		for _, field := range fields {
			*field = strings.Clone(*field)
		}
		if e.candidates == nil {
			e.candidates = make(map[patternChangeEvidenceKey]*patternChangeExample)
		}
		e.candidates[key] = &patternChangeExample{TimelineWatchRow: row, Project: project, Event: event, bytes: ownedBytes}
		if previous != nil {
			memory.ReleaseQueryBytes(previous.bytes)
		}
		return nil
	})
}

func (e *patternChangeExamples) Prepare(changes []*PatternChange, work *store.QueryWork, memory store.QueryMemory) error {
	if err := memory.ReserveQueryBytes(64 * uint64(len(changes))); err != nil {
		return err
	}
	e.findings = make([]patternChangeEvidenceFinding, len(changes))
	discard := patternChangeCandidateEntryBytes * uint64(len(e.candidates))
	var largestRawChunk, largestField uint64
	var restoreRawLines bool
	for i, change := range changes {
		if err := work.Charge(1); err != nil {
			return err
		}
		if err := memory.ReserveQueryBytes(8 * uint64(len(change.Projects))); err != nil {
			return err
		}
		finding := &e.findings[i]
		finding.PatternChange = change
		finding.Examples = make([]*patternChangeExample, 0, len(change.Projects))
		for _, project := range change.Projects {
			if err := work.Charge(1); err != nil {
				return err
			}
			if project.Incident == 0 {
				continue
			}
			key := patternChangeEvidenceKey{change.Shape, project.ID}
			example := e.candidates[key]
			if example == nil || example.Position.Compare(project.First) != 0 {
				return errPageSourceContract
			}
			// Cover raw-line inspection and encoding and field escape sizing
			// in addition to the output work charged by timelineBuffer.
			if err := work.Charge(3 * queryDeliveryWork(len(example.Line))); err != nil {
				return err
			}
			restoreRawLines = restoreRawLines || timelineRawContainsNUL(example.Line)
			largestRawChunk = max(largestRawChunk, uint64(min(timelineRawChunkBytes, len(example.Line))))
			for _, field := range patternChangeEventText(&example.Event) {
				if err := work.Charge(queryDeliveryWork(len(*field))); err != nil {
					return err
				}
				largestField = max(largestField, timelineEscapedTextBytes(*field))
			}
			finding.Examples = append(finding.Examples, example)
			delete(e.candidates, key)
		}
	}
	// The render holds only qualifying examples and no longer needs the map.
	for _, example := range e.candidates {
		if err := work.Charge(1); err != nil {
			return err
		}
		discard += example.bytes
	}
	e.candidates = nil
	memory.ReleaseQueryBytes(discard)
	e.renderScratch = max(20*largestRawChunk, 8*largestField)
	if len(e.findings) != 0 {
		e.findings[0].IncludeAssets = true
		e.findings[0].RestoreRawLines = restoreRawLines
	}
	return nil
}

func patternChangeEventText(event *ingest.OCSFEvent) [7]*string {
	return [7]*string{&event.User, &event.SourceIP, &event.ActorUID, &event.UserUID, &event.CommandLine, &event.Method, &event.Path}
}
