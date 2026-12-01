//go:build linux

package main

import (
	"context"
	"errors"
	"time"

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

func (c patternRows) ScanBytes() uint64 { return c.TimelineWatchCapture.ScanBytes(false) }

func (c patternRows) Visit(ctx context.Context, start, end time.Time, from, through uint64, work *store.QueryWork, visit patterns.Visitor) error {
	if from > through || through > c.NextOrdinal() {
		return errors.New("invalid committed ordinal range")
	}
	if from == through {
		return ctx.Err()
	}
	next, err := c.Delta(ctx, httpapi.PageFilter{Start: start, End: end}, from, through, through-from, work, func(row httpapi.TimelineWatchRow) error {
		return visit(row.Position.Ordinal, store.Row{TS: row.Position.Time, Line: row.Line})
	})
	if err == nil && next != through {
		return errors.New("incomplete committed ordinal range")
	}
	return err
}
