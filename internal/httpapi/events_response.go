package httpapi

import (
	"strconv"

	"bog/internal/ingest"
	"bog/internal/store"
)

const eventResponseChunkBytes = 16 << 10

// Keep an exact-size backing array for delivery, covered by the per-record
// reservations already taken during encoding.
func (b *queryResponse) flushEventChunk() {
	if len(b.eventChunk) != 0 {
		body := make([]byte, len(b.eventChunk))
		copy(body, b.eventChunk)
		b.rows = append(b.rows, body)
		b.eventChunk = b.eventChunk[:0]
	}
}

type eventPart struct {
	text   string
	escape bool
	plain  bool
}

func literal(s string) eventPart { return eventPart{text: s} }
func quoted(s string) eventPart  { return eventPart{text: s, escape: true} }

func (b *queryResponse) appendEvent(row EventRow, work *store.QueryWork) error {
	stamp, err := row.Raw.TS.AppendText(append(b.stamp[:0], '"'))
	if err != nil {
		return err
	}
	stamp = append(stamp, '"')

	e := row.Event
	var class string
	switch e.ClassUID {
	case ingest.ProcessActivity:
		class = "1007"
	case ingest.AccountChange:
		class = "3001"
	case ingest.Authentication:
		class = "3002"
	case ingest.HTTPActivity:
		class = "4002"
	default:
		return errPageSourceContract
	}
	var eventParts [24]eventPart
	parts := append(eventParts[:0],
		literal(`,"line":`), quoted(row.Raw.Line),
		literal(`,"event":{"class_uid":`), literal(class),
	)
	if e.SourceIP != "" {
		parts = append(parts, literal(`,"src_endpoint":{"ip":`), quoted(e.SourceIP), literal(`}`))
	}
	switch e.ClassUID {
	case ingest.ProcessActivity, ingest.AccountChange:
		parts = append(parts, literal(`,"activity_id":`), literal(strconv.Itoa(e.ActivityID)))
		if e.Status != 0 {
			parts = append(parts, literal(`,"status_id":`), literal(strconv.Itoa(e.Status)))
		}
		if e.ActorUID != "" {
			parts = append(parts, literal(`,"actor":{"user":{"uid":`), quoted(e.ActorUID), literal(`}}`))
		}
		if e.ClassUID == ingest.ProcessActivity {
			parts = append(parts, literal(`,"process":{"cmd_line":`), quoted(e.CommandLine), literal(`}`))
		} else if e.UserUID != "" || e.User != "" {
			parts = append(parts, literal(`,"user":{`))
			if e.UserUID != "" {
				parts = append(parts, literal(`"uid":`), quoted(e.UserUID))
			}
			if e.User != "" {
				if e.UserUID != "" {
					parts = append(parts, literal(","))
				}
				parts = append(parts, literal(`"name":`), quoted(e.User))
			}
			parts = append(parts, literal(`}`))
		}
	case ingest.Authentication:
		parts = append(parts, literal(`,"user":{"name":`), quoted(e.User),
			literal(`},"status_id":`), literal(strconv.Itoa(e.Status)))
	case ingest.HTTPActivity:
		parts = append(parts, literal(`,"http_request":{"http_method":`), quoted(e.Method),
			literal(`,"url":{"path":`), quoted(e.Path),
			literal(`}},"http_response":{"code":`), literal(strconv.Itoa(e.Code)), literal(`}`))
	}
	parts = append(parts, literal("}}\n"))

	size := len(queryRecordPrefix) + len(stamp)
	for i := range parts {
		part := &parts[i]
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
			if n == len(part.text) && plainEventText(value) {
				part.plain = true
				size += n
				break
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
	if size > cap(b.eventChunk)-len(b.eventChunk) {
		b.flushEventChunk()
	}
	inChunk := size <= cap(b.eventChunk)
	var record []byte
	if inChunk {
		record = b.eventChunk[len(b.eventChunk):]
	} else {
		record = make([]byte, 0, size)
	}
	record = append(record, queryRecordPrefix...)
	record = append(record, stamp...)
	for _, part := range parts {
		if !part.escape {
			record = append(record, part.text...)
			continue
		}
		record = append(record, '"')
		value := part.text
		if part.plain {
			record = append(record, value...)
		} else {
			for len(value) != 0 {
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
		}
		record = append(record, '"')
	}
	if inChunk {
		b.eventChunk = b.eventChunk[:len(b.eventChunk)+len(record)]
	} else {
		b.rows = append(b.rows, record)
	}
	b.size += size
	return nil
}

// Plain ASCII needs no transformation under the query encoder's JSON,
// HTML and JavaScript escaping rules. Other strings use the same encoder
// as raw responses, including its handling of malformed UTF-8.
var plainEventASCII = func() (plain [256]bool) {
	for c := ' '; c < 0x7f; c++ {
		plain[c] = true
	}
	for _, c := range `"\<>&` {
		plain[c] = false
	}
	return plain
}()

func plainEventText(s string) bool {
	for i := 0; i < len(s); i++ {
		if !plainEventASCII[s[i]] {
			return false
		}
	}
	return true
}
