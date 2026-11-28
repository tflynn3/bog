package httpapi

import (
	"strconv"

	"bog/internal/ingest"
	"bog/internal/store"
)

type eventPart struct {
	text   string
	escape bool
}

func literal(s string) eventPart { return eventPart{text: s} }
func quoted(s string) eventPart  { return eventPart{text: s, escape: true} }

func (b *queryResponse) appendEvent(row EventRow, work *store.QueryWork) error {
	stamp, err := row.Raw.TS.MarshalJSON()
	if err != nil {
		return err
	}

	e := row.Event
	parts := []eventPart{
		literal(queryRecordPrefix), literal(string(stamp)), literal(`,"line":`), quoted(row.Raw.Line),
		literal(`,"event":{"class_uid":`), literal(strconv.Itoa(e.ClassUID)),
		literal(`,"src_endpoint":{"ip":`), quoted(e.SourceIP), literal(`}`),
	}
	switch e.ClassUID {
	case ingest.Authentication:
		parts = append(parts, literal(`,"user":{"name":`), quoted(e.User),
			literal(`},"status_id":`), literal(strconv.Itoa(e.Status)))
	case ingest.HTTPActivity:
		parts = append(parts, literal(`,"http_request":{"http_method":`), quoted(e.Method),
			literal(`,"url":{"path":`), quoted(e.Path),
			literal(`}},"http_response":{"code":`), literal(strconv.Itoa(e.Code)), literal(`}`))
	default:
		return errPageSourceContract
	}
	parts = append(parts, literal("}}\n"))

	size := 0
	for _, part := range parts {
		if !part.escape {
			size += len(part.text)
			continue
		}
		size += 2
		for value := part.text; len(value) != 0; {
			if b.size != 0 && len(value) > b.maxBytes-b.size-size {
				return errEventResponseFull
			}
			n := queryChunkEnd(value)
			if err := work.Charge(uint64(n)); err != nil {
				return err
			}
			payload, err := b.escapeChunk(value[:n])
			if err != nil {
				return err
			}
			size += len(payload)
			value = value[n:]
		}
	}
	if size > b.maxBytes-b.size {
		if b.size == 0 {
			return &oversizedQueryRecord{b.maxBytes, size}
		}
		return errEventResponseFull
	}
	if err := work.Charge(queryDeliveryWork(size)); err != nil {
		return err
	}
	if err := b.reserved.grow(uint64(size)); err != nil {
		return err
	}
	record := make([]byte, 0, size)
	for _, part := range parts {
		if !part.escape {
			record = append(record, part.text...)
			continue
		}
		record = append(record, '"')
		for value := part.text; len(value) != 0; {
			if err := work.Charge(); err != nil {
				return err
			}
			n := queryChunkEnd(value)
			payload, err := b.escapeChunk(value[:n])
			if err != nil {
				return err
			}
			record = append(record, payload...)
			value = value[n:]
		}
		record = append(record, '"')
	}
	b.rows = append(b.rows, record)
	b.size += size
	return nil
}
