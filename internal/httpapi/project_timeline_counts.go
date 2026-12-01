package httpapi

import (
	"cmp"
	"errors"
	"math"
	"slices"
	"strings"
	"time"

	"bog/internal/ingest"
	"bog/internal/store"
)

const (
	maxTimelineCountBuckets = 120
	timelineCountProject    = "project"
	timelineCountHTTPMethod = "http_request.http_method"
)

func timelineCountGroupFields(class int) []string {
	fields := eventPredicateFields(class)
	if class == ingest.HTTPActivity {
		return append(fields, timelineCountHTTPMethod)
	}
	return fields
}

func validTimelineCountGroup(class int, group string) bool {
	return group == timelineCountProject || slices.Contains(timelineCountGroupFields(class), group)
}

type timelineCountRequest struct {
	events EventRequest
	step   uint64
	group  string
}

type timelineCountBucket struct {
	Start, End time.Time
}

// Unix seconds are safe over the full supported RFC3339 range. time.Duration
// would saturate for ranges of more than about 292 years.
func (q timelineCountRequest) bucketCount() uint64 {
	start, end := q.events.Start, q.events.End
	seconds := uint64(end.Unix() - start.Unix())
	count := seconds / q.step
	if seconds%q.step != 0 || end.Nanosecond() > start.Nanosecond() {
		return count + 1
	}
	return count
}

func (q timelineCountRequest) buckets() []timelineCountBucket {
	buckets := make([]timelineCountBucket, q.bucketCount())
	start := q.events.Start
	for i := range buckets {
		end := q.events.End
		if i+1 < len(buckets) {
			end = time.Unix(start.Unix()+int64(q.step), int64(start.Nanosecond())).UTC()
		}
		buckets[i] = timelineCountBucket{start, end}
		start = end
	}
	return buckets
}

func (q timelineCountRequest) bucketIndex(ts time.Time) int {
	start := q.events.Start
	seconds := ts.Unix() - start.Unix()
	if ts.Nanosecond() < start.Nanosecond() {
		seconds--
	}
	return int(uint64(seconds) / q.step)
}

// A series key is scoped to the request's group. Exact text, including
// numeric-looking UIDs, remains text. Present numeric OCSF IDs are positive.
// The zero value represents an absent projected field and has no series.
type timelineCountValue struct {
	Text   string
	Number int
}

type timelineCountSeries struct {
	Value  timelineCountValue
	Counts []uint64 // Indexed by bucket, including empty cells.
}

func timelineCountField(event ingest.OCSFEvent, group string) timelineCountValue {
	switch group {
	case "activity_id":
		return timelineCountValue{Number: event.ActivityID}
	case "status_id":
		return timelineCountValue{Number: event.Status}
	case "http_response.code":
		return timelineCountValue{Number: event.Code}
	case "actor.user.uid":
		return timelineCountValue{Text: event.ActorUID}
	case "user.uid":
		return timelineCountValue{Text: event.UserUID}
	case "user.name":
		return timelineCountValue{Text: event.User}
	case "process.cmd_line":
		return timelineCountValue{Text: event.CommandLine}
	case "src_endpoint.ip":
		return timelineCountValue{Text: event.SourceIP}
	case "http_request.url.path":
		return timelineCountValue{Text: event.Path}
	case timelineCountHTTPMethod:
		return timelineCountValue{Text: event.Method}
	default:
		return timelineCountValue{}
	}
}

type timelineCountAccumulator struct {
	buckets int
	byValue map[timelineCountValue]*timelineCountSeries
	series  []*timelineCountSeries
	maxText int
	memory  *queryReservation
	work    *store.QueryWork
}

func (a *timelineCountAccumulator) seriesFor(value timelineCountValue) (*timelineCountSeries, error) {
	if err := a.work.Charge(1, queryDeliveryWork(len(value.Text))); err != nil {
		return nil, err
	}
	if s := a.byValue[value]; s != nil {
		return s, nil
	}
	// Include the owned text, zero-filled cells, map growth and ordered
	// slice backing. Charge before copying a field borrowed from the scan.
	if err := a.work.Charge(uint64(a.buckets), queryDeliveryWork(len(value.Text))); err != nil {
		return nil, err
	}
	if err := a.memory.grow(256 + 8*uint64(a.buckets) + uint64(len(value.Text))); err != nil {
		return nil, err
	}
	value.Text = strings.Clone(value.Text)
	s := &timelineCountSeries{Value: value, Counts: make([]uint64, a.buckets)}
	a.byValue[value] = s
	a.series = append(a.series, s)
	a.maxText = max(a.maxText, len(value.Text))
	return s, nil
}

func (a *timelineCountAccumulator) visitor(q timelineCountRequest, project *timelineCountSeries) func(time.Time, ingest.OCSFEvent) error {
	return func(ts time.Time, event ingest.OCSFEvent) error {
		if err := a.work.Charge(1); err != nil {
			return err
		}
		if ts.Before(q.events.Start) || !ts.Before(q.events.End) {
			return errPageSourceContract
		}
		s := project
		if s == nil {
			value := timelineCountField(event, q.group)
			if value == (timelineCountValue{}) {
				return nil
			}
			var err error
			s, err = a.seriesFor(value)
			if err != nil {
				return err
			}
		}
		i := q.bucketIndex(ts)
		if s.Counts[i] == math.MaxUint64 {
			return errors.New("event count overflow")
		}
		s.Counts[i]++
		return nil
	}
}

func (a *timelineCountAccumulator) sort() error {
	// Meter comparisons, including common prefixes in text keys. Keep sort
	// cancellable through the same work meter used for the scan.
	var err error
	slices.SortFunc(a.series, func(x, y *timelineCountSeries) int {
		if err != nil {
			return 0
		}
		err = a.work.Charge(1, queryDeliveryWork(min(len(x.Value.Text), len(y.Value.Text))))
		if err != nil {
			return 0
		}
		if x.Value.Text != "" {
			return strings.Compare(x.Value.Text, y.Value.Text)
		}
		return cmp.Compare(x.Value.Number, y.Value.Number)
	})
	return err
}
