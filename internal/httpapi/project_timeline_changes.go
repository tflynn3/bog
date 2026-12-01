package httpapi

import (
	"cmp"
	"context"
	"errors"
	"log"
	"math"
	"slices"
	"strings"
	"time"

	"bog/internal/patterns"
	"bog/internal/store"
)

// PatternChangeWindow describes adjacent half-open baseline and incident
// windows. Start and End are the outer bounds and Split is their shared edge.
type PatternChangeWindow struct {
	Start, Split, End time.Time
}

type PatternChangeKind string

const (
	patternChangeNew    PatternChangeKind = "New"
	patternChangeRising PatternChangeKind = "Rising"
)

// PatternChange contains the merged counts and ordered project contributions.
type PatternChange struct {
	Shape              patterns.ShapeKey
	Label              string
	Kind               PatternChangeKind
	Baseline, Incident uint64
	Projects           []PatternChangeProject
}

// PatternChangeProject contains one project's contribution to a finding.
type PatternChangeProject struct {
	ID                 string
	Baseline, Incident uint64
	First              TimelineWatchPosition // Present when Incident is positive.
	Evidence           *PatternChangeProjectEvidence
}

// PatternChangeProjectEvidence is owned data from the originating capture.
// Example is the earliest incident match. Neighbors are optional.
type PatternChangeProjectEvidence struct {
	Example        TimelineWatchRow
	Previous, Next *TimelineWatchRow
}

// PatternChangeEvidenceFactory returns an optional collector for one comparison.
// The factory uses the request meters for any setup it allocates.
type PatternChangeEvidenceFactory func(context.Context, PatternChangeWindow, *store.QueryWork, store.QueryMemory) (PatternChangeEvidence, error)

// PatternChangeEvidence collects optional context for qualifying findings.
type PatternChangeEvidence interface {
	// Record runs when row becomes the earliest incident match for the shape
	// in project. The row and capture are borrowed for this call. Evidence
	// kept for Prepare must be copied and reserved before returning.
	Record(shape patterns.ShapeKey, project string, row TimelineWatchRow, capture TimelineWatchCapture, work *store.QueryWork, memory store.QueryMemory) error
	// Prepare runs after all captures close. It can attach owned, metered
	// evidence to the qualifying results, which are borrowed through render.
	Prepare(changes []*PatternChange, work *store.QueryWork, memory store.QueryMemory) error
}

type patternChangeComparison struct {
	window   PatternChangeWindow
	shapes   map[patterns.ShapeKey]*PatternChange
	work     *store.QueryWork
	memory   *queryReservation
	evidence PatternChangeEvidence
	// Evidence owns its reservation so replacing an example cannot release
	// bytes charged for the comparison or buffered response.
	evidenceMemory *queryReservation
}

func (h *projectHandler) scanProjectPatternChanges(ctx context.Context, id string, comparison *patternChangeComparison) (err error) {
	api := h.projects[id].API
	source, ok := api.captures.source.(TimelineWatchSource)
	if !ok {
		return errPageSourceContract
	}
	if err := comparison.work.Charge(1); err != nil {
		return err
	}
	if !api.captures.startQuery() {
		return ErrQueryCapacityExhausted
	}
	defer api.captures.finishQuery()

	resources := h.timeline.resources.queries
	if err := resources.reserveSharedCapture(); err != nil {
		return err
	}
	defer resources.releaseSharedCapture()
	scan := queryReservation{budget: &resources.scan}
	defer scan.release()
	capture, err := source.OpenTimelineWatch(ctx, comparison.work)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := capture.Close(); closeErr != nil {
			log.Printf("release pattern changes capture for project %q: %v", id, closeErr)
			err = errors.Join(err, closeErr)
		}
	}()
	through := capture.NextOrdinal()
	if through == 0 {
		return ctx.Err()
	}
	bound := capture.ScanBytes(false)
	if bound == math.MaxUint64 {
		return ErrQueryScanCapacityExhausted
	}
	if err := scan.grow(bound); err != nil {
		return err
	}
	filter := PageFilter{Start: comparison.window.Start, End: comparison.window.End}
	next, err := capture.Delta(ctx, filter, 0, through, through, comparison.work, func(row TimelineWatchRow) error {
		if row.Position.Ordinal >= through {
			return errPageSourceContract
		}
		return comparison.add(id, row, capture)
	})
	if err != nil {
		return err
	}
	if next != through {
		return errPageSourceContract
	}
	return ctx.Err()
}

func (c *patternChangeComparison) add(id string, row TimelineWatchRow, capture TimelineWatchCapture) error {
	ts := row.Position.Time
	if ts.Before(c.window.Start) || !ts.Before(c.window.End) {
		return errPageSourceContract
	}
	key, err := patterns.IdentifyShape(row.Line, c.work)
	if err != nil {
		return err
	}
	change := c.shapes[key]
	if change == nil {
		// Cover the result, map and result-slice growth, and bounded label
		// creation before copying anything from the borrowed row.
		if err := c.memory.grow(512 + 4*uint64(patterns.MaxShapeLabelBytes)); err != nil {
			return err
		}
		label, err := patterns.DescribeShape(row.Line, c.work)
		if err != nil {
			return err
		}
		change = &PatternChange{Shape: key, Label: label}
		if c.shapes == nil {
			c.shapes = make(map[patterns.ShapeKey]*PatternChange)
		}
		c.shapes[key] = change
	}
	// Projects are scanned serially. All visits for a project occur before
	// its successor begins, so the current project's counter is last.
	n := len(change.Projects)
	if n == 0 || change.Projects[n-1].ID != id {
		// Include capacity slack and old backing during slice growth.
		if err := c.memory.grow(256); err != nil {
			return err
		}
		change.Projects = append(change.Projects, PatternChangeProject{ID: id})
		n++
	}
	project := &change.Projects[n-1]
	if ts.Before(c.window.Split) {
		if change.Baseline == math.MaxUint64 {
			return ErrQueryCapacityExhausted
		}
		change.Baseline++
		project.Baseline++
		return nil
	}
	if change.Incident == math.MaxUint64 {
		return ErrQueryCapacityExhausted
	}
	if project.Incident == 0 || row.Position.Compare(project.First) < 0 {
		project.First = row.Position
		if c.evidence != nil {
			if err := c.evidence.Record(key, id, row, capture, c.work, c.evidenceMemory); err != nil {
				return err
			}
		}
	}
	change.Incident++
	project.Incident++
	return nil
}

func classifyPatternChange(baseline, incident uint64) PatternChangeKind {
	switch {
	case baseline == 0 && incident >= 5:
		return patternChangeNew
	case baseline > 0 && incident/3 >= baseline && incident-baseline >= 5:
		return patternChangeRising
	default:
		return ""
	}
}

func (c *patternChangeComparison) results() ([]*PatternChange, error) {
	var results []*PatternChange
	for _, change := range c.shapes {
		if err := c.work.Charge(1); err != nil {
			return nil, err
		}
		change.Kind = classifyPatternChange(change.Baseline, change.Incident)
		if change.Kind == "" {
			continue
		}
		if err := c.sortProjects(change.Projects); err != nil {
			return nil, err
		}
		results = append(results, change)
	}

	var err error
	slices.SortFunc(results, func(a, b *PatternChange) int {
		if err != nil {
			return 0
		}
		err = c.work.Charge(1, queryDeliveryWork(min(len(a.Label), len(b.Label))))
		if err != nil {
			return 0
		}
		if order := cmp.Compare(a.Kind, b.Kind); order != 0 {
			return order
		}
		if order := cmp.Compare(b.Incident, a.Incident); order != 0 {
			return order
		}
		if order := strings.Compare(a.Label, b.Label); order != 0 {
			return order
		}
		return a.Shape.Compare(b.Shape)
	})
	return results, err
}

func (c *patternChangeComparison) sortProjects(projects []PatternChangeProject) error {
	var err error
	slices.SortFunc(projects, func(a, b PatternChangeProject) int {
		if err != nil {
			return 0
		}
		err = c.work.Charge(1, queryDeliveryWork(min(len(a.ID), len(b.ID))))
		if err != nil {
			return 0
		}
		if a.Incident > 0 && b.Incident > 0 {
			if order := a.First.Time.Compare(b.First.Time); order != 0 {
				return order
			}
		} else if a.Incident > 0 {
			return -1
		} else if b.Incident > 0 {
			return 1
		}
		return strings.Compare(a.ID, b.ID)
	})
	return err
}
