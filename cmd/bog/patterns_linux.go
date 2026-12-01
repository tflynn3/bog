//go:build linux

package main

import (
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/history"
	"bog/internal/httpapi"
	"bog/internal/patterns"
	"bog/internal/store"
)

type patternRuntime struct {
	servingSearchSource
	learner *patterns.Learner
}

var _ httpapi.PatternSource = (*patternRuntime)(nil)

func startPatterns(ctx context.Context, source servingSearchSource, slots chan struct{}) *patternRuntime {
	p := &patternRuntime{servingSearchSource: source}
	var scratch history.WatchScanScratch
	p.learner = patterns.Start(ctx, func(ctx context.Context, work *store.QueryWork) (patterns.CommittedRows, error) {
		return p.openPatternRows(ctx, work, &scratch)
	}, slots)
	return p
}

func (p *patternRuntime) PatternModel() *patterns.Model {
	// Keep interactive reads responsive while allowing an idle learner to
	// see commits that arrived since its last poll.
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	return p.learner.Refresh(ctx)
}

func (p *patternRuntime) PatternLag() uint64 { return p.learner.Lag() }

func (p *patternRuntime) OpenPatternRows(ctx context.Context, work *store.QueryWork) (httpapi.PatternRows, error) {
	return p.openPatternRows(ctx, work, nil)
}

func (p *patternRuntime) openPatternRows(ctx context.Context, work *store.QueryWork, scratch *history.WatchScanScratch) (httpapi.PatternRows, error) {
	capture, err := p.OpenTimelineWatch(ctx, work)
	if err != nil {
		return nil, err
	}
	if watch, ok := capture.(*timelineWatchCapture); ok {
		watch.scratch = scratch
	}
	return patternRows{capture}, nil
}

type patternRows struct{ httpapi.TimelineWatchCapture }

var _ httpapi.PatternMatchingRows = patternRows{}

func (c patternRows) ScanBytes() uint64 {
	return min(c.TimelineWatchCapture.ScanBytes(false), math.MaxUint64-patterns.PackedBindingScratchBytes) + patterns.PackedBindingScratchBytes
}

func (c patternRows) Visit(ctx context.Context, start, end time.Time, from, through uint64, work *store.QueryWork, visit patterns.Visitor) error {
	return c.visit(ctx, start, end, from, through, work, history.WatchScanOptions{}, visit)
}

func (c patternRows) VisitMatching(ctx context.Context, start, end time.Time, from, through uint64, model *patterns.Model, predicate patterns.Predicate, work *store.QueryWork, observer *httpapi.PatternQueryObserver, visit patterns.Visitor) error {
	var options history.WatchScanOptions
	if observer != nil {
		options.LineRead = observer.RawRowReconstructed
	}
	if kind, ip, text := predicate.PackedEquality(); kind != "" {
		selector := packedPatternSelector{model: model, predicate: predicate, work: work, kind: kind, ip: ip, text: text}
		options.Select = selector.selectRow
	}
	return c.visit(ctx, start, end, from, through, work, options, visit)
}

func (c patternRows) visit(ctx context.Context, start, end time.Time, from, through uint64, work *store.QueryWork, options history.WatchScanOptions, visit patterns.Visitor) error {
	if from > through || through > c.NextOrdinal() {
		return errors.New("invalid committed ordinal range")
	}
	if from == through {
		return ctx.Err()
	}
	filter := httpapi.PageFilter{Start: start, End: end}
	deliver := func(row httpapi.TimelineWatchRow) error {
		return visit(row.Position.Ordinal, store.Row{TS: row.Position.Time, Line: row.Line})
	}
	var next uint64
	var err error
	if watch, ok := c.TimelineWatchCapture.(*timelineWatchCapture); ok {
		next, err = watch.delta(ctx, filter, from, through, through-from, work, options, deliver)
	} else {
		next, err = c.Delta(ctx, filter, from, through, through-from, work, func(row httpapi.TimelineWatchRow) error {
			if options.LineRead != nil {
				options.LineRead()
			}
			return deliver(row)
		})
	}
	if err == nil && next != through {
		return errors.New("incomplete committed ordinal range")
	}
	return err
}

type packedPatternSelector struct {
	model     *patterns.Model
	predicate patterns.Predicate
	work      *store.QueryWork
	kind      patterns.Type
	ip        uint32
	text      string

	// A scan only keeps the last layout, including failed bindings. Literal
	// strings are immutable. The borrowed PackedFields view never escapes.
	parts   [33]patterns.PackedPart
	count   int
	binding patterns.PackedBinding
}

func (s *packedPatternSelector) selectRow(cur *checkpoint.BlockCursor, _ checkpoint.BlockRecord) (bool, error) {
	row, ok := cur.PackedFields()
	if !ok {
		return true, nil
	}
	n := row.SlotCount()
	if n >= len(s.parts) {
		return true, nil
	}
	// Cover inspection of every lane, including hex digit classification,
	// and formatting the selected token's lane bytes if needed.
	if err := s.work.Charge(1, 48*uint64(n)); err != nil {
		return false, err
	}
	var parts [33]patterns.PackedPart
	var literalBytes uint64
	for i := 0; i <= n; i++ {
		part, _ := row.Literal(i)
		literalBytes += uint64(len(part))
		parts[i].Literal = part
		if i < n {
			field, _ := row.Slot(i)
			parts[i].Representative = packedFieldRepresentative(field)
		}
	}
	if err := s.work.Charge(2 * literalBytes); err != nil {
		return false, err
	}
	if !slices.Equal(parts[:n+1], s.parts[:s.count]) {
		binding, err := s.model.BindPacked(s.predicate, parts[:n+1], s.work)
		if err != nil {
			return false, err
		}
		s.parts, s.count, s.binding = parts, n+1, binding
	}
	b := s.binding
	if !b.Valid {
		return true, nil
	}
	if s.kind == patterns.IPv4 {
		field, ok := row.Slot(b.First)
		if !ok || b.End != b.First+1 || b.Prefix != "" || b.Suffix != "" || field.Kind != checkpoint.PackedIPv4 {
			return true, nil
		}
		return field.Value == uint64(s.ip), nil
	}
	return s.matchText(row, b), nil
}

func (s *packedPatternSelector) matchText(row checkpoint.PackedFields, b patterns.PackedBinding) bool {
	text, ok := strings.CutPrefix(s.text, b.Prefix)
	if !ok {
		return false
	}
	var scratch [20]byte
	for i := b.First; i < b.End; i++ {
		if i != b.First {
			text, ok = strings.CutPrefix(text, s.parts[i].Literal)
			if !ok {
				return false
			}
		}
		field, _ := row.Slot(i)
		text, ok = strings.CutPrefix(text, string(field.AppendText(scratch[:0])))
		if !ok {
			return false
		}
	}
	return text == b.Suffix
}

func packedFieldRepresentative(f checkpoint.PackedField) string {
	switch f.Kind {
	case checkpoint.PackedIPv4:
		return "1.1.1.1"
	case checkpoint.PackedDecimal:
		return "1"
	default: // Hex, including leading zeros and either letter case.
		n := int(f.Width)
		leadingDigit := f.Value>>(4*(n-1)) < 10
		var hasDigit, hasLetter bool
		for i := range n {
			digit := f.Value>>(4*i)&15 < 10
			hasDigit = hasDigit || digit
			hasLetter = hasLetter || !digit
		}
		switch {
		case !hasLetter:
			return "1111111111111111"[:n]
		case !hasDigit:
			return "aaaaaaaaaaaaaaaa"[:n]
		case leadingDigit:
			return "1aaaaaaaaaaaaaaa"[:n]
		default:
			return "a111111111111111"[:n]
		}
	}
}
