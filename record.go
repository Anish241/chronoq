package chronoq

import (
	"encoding/binary"
	"errors"
	"time"
)

// Header is an application-defined key/value pair carried with a message.
type Header struct {
	Key   string
	Value []byte
}

// Record is what a producer sends.
type Record struct {
	Key     []byte // used for partitioning (same key -> same partition); nil = round-robin
	Value   []byte
	Headers []Header
	// DeliverAt is when the message becomes visible to consumers.
	// Zero or a time in the past means "deliver now".
	DeliverAt time.Time
}

// Message is what a consumer receives.
type Message struct {
	Topic     string
	Partition int
	Offset    uint64 // offset in the partition's ready log; commit Offset+1
	Key       []byte
	Value     []byte
	Headers   []Header
	// ProducedAt is when the broker accepted the record.
	ProducedAt time.Time
	// DeliverAt is the requested delivery time (== ProducedAt for immediate records).
	DeliverAt time.Time
	// ReadyAt is when the scheduler actually released it to consumers.
	ReadyAt time.Time
}

// storedRecord is the on-disk form, shared by the delay and ready logs.
type storedRecord struct {
	producedAt int64 // unix nanos
	deliverAt  int64
	readyAt    int64 // 0 while still in the delay log
	source     int64 // delay-log offset this ready record came from, -1 if direct
	key        []byte
	value      []byte
	headers    []Header
}

const recordVersion = 1

var errBadRecord = errors.New("chronoq: malformed record")

func (r *storedRecord) encode() []byte {
	n := 1 + 4*binary.MaxVarintLen64 + len(r.key) + len(r.value) + 3*binary.MaxVarintLen64
	for _, h := range r.headers {
		n += 2*binary.MaxVarintLen64 + len(h.Key) + len(h.Value)
	}
	b := make([]byte, 0, n)
	b = append(b, recordVersion)
	b = binary.AppendVarint(b, r.producedAt)
	b = binary.AppendVarint(b, r.deliverAt)
	b = binary.AppendVarint(b, r.readyAt)
	b = binary.AppendVarint(b, r.source)
	b = appendBytes(b, r.key)
	b = appendBytes(b, r.value)
	b = binary.AppendVarint(b, int64(len(r.headers)))
	for _, h := range r.headers {
		b = appendBytes(b, []byte(h.Key))
		b = appendBytes(b, h.Value)
	}
	return b
}

func appendBytes(b, v []byte) []byte {
	if v == nil {
		return binary.AppendVarint(b, -1)
	}
	b = binary.AppendVarint(b, int64(len(v)))
	return append(b, v...)
}

type decoder struct {
	b   []byte
	err error
}

func (d *decoder) varint() int64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Varint(d.b)
	if n <= 0 {
		d.err = errBadRecord
		return 0
	}
	d.b = d.b[n:]
	return v
}

func (d *decoder) bytes() []byte {
	l := d.varint()
	if d.err != nil || l < 0 {
		return nil
	}
	if int64(len(d.b)) < l {
		d.err = errBadRecord
		return nil
	}
	v := d.b[:l:l]
	d.b = d.b[l:]
	return v
}

func decodeRecord(b []byte) (*storedRecord, error) {
	if len(b) == 0 || b[0] != recordVersion {
		return nil, errBadRecord
	}
	d := &decoder{b: b[1:]}
	r := &storedRecord{
		producedAt: d.varint(),
		deliverAt:  d.varint(),
		readyAt:    d.varint(),
		source:     d.varint(),
		key:        d.bytes(),
		value:      d.bytes(),
	}
	nh := d.varint()
	if d.err == nil && (nh < 0 || nh > int64(len(d.b))) {
		return nil, errBadRecord
	}
	for i := int64(0); i < nh && d.err == nil; i++ {
		k := d.bytes()
		v := d.bytes()
		r.headers = append(r.headers, Header{Key: string(k), Value: v})
	}
	if d.err != nil {
		return nil, d.err
	}
	return r, nil
}

func (r *storedRecord) toMessage(topic string, partition int, offset uint64) Message {
	return Message{
		Topic:      topic,
		Partition:  partition,
		Offset:     offset,
		Key:        r.key,
		Value:      r.value,
		Headers:    r.headers,
		ProducedAt: time.Unix(0, r.producedAt),
		DeliverAt:  time.Unix(0, r.deliverAt),
		ReadyAt:    time.Unix(0, r.readyAt),
	}
}
