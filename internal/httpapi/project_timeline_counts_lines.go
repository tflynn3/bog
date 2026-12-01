package httpapi

import (
	"errors"
	"math"
	"sort"
	"strings"

	"bog/internal/store"
)

type timelineCountLine struct {
	Raw     store.Row
	Project string
}

func (r timelineCountLine) compare(other timelineCountLine) int {
	if order := r.Raw.TS.Compare(other.Raw.TS); order != 0 {
		return order
	}
	return strings.Compare(r.Project, other.Project)
}

type timelineCountLines struct {
	rows   []timelineCountLine
	total  uint64
	memory *queryReservation
	work   *store.QueryWork
}

func (a *timelineCountLines) visitor(cell timelineCountCell, project string) func(EventRow) error {
	return func(row EventRow) error {
		if err := a.work.Charge(1); err != nil {
			return err
		}
		if row.Raw.TS.Before(cell.bucket.Start) || !row.Raw.TS.Before(cell.bucket.End) {
			return errPageSourceContract
		}
		// Scan has already applied the exact predicates. A project cell
		// restricts admission to that project, and a field cell also checks
		// the typed value of the projected field.
		if cell.group != timelineCountProject {
			value := timelineCountField(row.Event, cell.group)
			if err := a.work.Charge(queryDeliveryWork(min(len(value.Text), len(cell.series.Text)))); err != nil {
				return err
			}
			if value != cell.series {
				return nil
			}
		}
		if a.total == math.MaxUint64 {
			return errors.New("event count overflow")
		}
		a.total++
		return a.retain(timelineCountLine{Raw: row.Raw, Project: project})
	}
}

func (a *timelineCountLines) retain(row timelineCountLine) error {
	full := len(a.rows) == timelineMatchLimit
	if full && row.compare(a.rows[0]) < 0 {
		return nil
	}
	// Scan visits each project's timestamp ties in append order. Insert
	// after all existing ties to preserve that order, including duplicates.
	if err := a.work.Charge(8); err != nil { // At most 7 comparisons for 100 rows.
		return err
	}
	i := sort.Search(len(a.rows), func(i int) bool { return row.compare(a.rows[i]) < 0 })
	moves := len(a.rows) - i
	if full {
		moves = i - 1
	}
	if err := a.work.Charge(uint64(moves), queryDeliveryWork(len(row.Raw.Line))); err != nil {
		return err
	}
	if a.rows == nil {
		const rowBytes = 64 // Row, timestamp, and project string headers.
		if err := a.memory.grow(timelineMatchLimit * rowBytes); err != nil {
			return err
		}
		a.rows = make([]timelineCountLine, 0, timelineMatchLimit)
	}
	if err := a.memory.grow(uint64(len(row.Raw.Line))); err != nil {
		return err
	}
	row.Raw.Line = strings.Clone(row.Raw.Line)
	if full {
		oldBytes := uint64(len(a.rows[0].Raw.Line))
		copy(a.rows[:i-1], a.rows[1:i])
		a.rows[i-1] = row
		a.memory.ReleaseQueryBytes(oldBytes)
	} else {
		a.rows = append(a.rows, timelineCountLine{})
		copy(a.rows[i+1:], a.rows[i:])
		a.rows[i] = row
	}
	return nil
}
