# chronoq

An embeddable Go library that works like Kafka — topics, partitions, an
append-only log, consumer groups, committed offsets — with one addition:
**every message has a `DeliverAt` time, and consumers only see it once that
time has passed.**

```go
b, _ := chronoq.Open(chronoq.Options{Dir: "./data"})
b.CreateTopic("reminders", 3)

b.Publish("reminders", []byte("user-4"), []byte("now"))
b.Schedule("reminders", []byte("user-1"), []byte("later"), time.Now().Add(time.Hour))

c, _ := b.Subscribe("notifier", "reminders", chronoq.ConsumerOptions{})
for {
    msgs, err := c.Poll(ctx, 100) // blocks until something is due
    ...process...
    c.Commit()                    // at-least-once
}
```

## Design

```
            Produce(rec)
                 │ key → partition (FNV hash, or round-robin)
                 ▼
   ┌─────────────── partition ────────────────────────────────────┐
   │                                                              │
   │  DeliverAt ≤ now ──────────────────────────────┐             │
   │                                                ▼             │
   │  DeliverAt > now ─► delay log ─► scheduler ─► ready log ──────┼─► consumer groups
   │                     (append)     min-heap     (append,       │   (offset per group
   │                                  (at, off)     source=off)   │    per partition)
   └──────────────────────────────────────────────────────────────┘
```

Each partition has **two append-only logs**:

| log   | contents                                   | order               |
|-------|--------------------------------------------|---------------------|
| delay | records produced with a future `DeliverAt` | arrival order       |
| ready | what consumers read                        | order they came due |

A **per-partition scheduler goroutine** keeps a min-heap of
`(deliverAt, delayOffset)` — 16 bytes per pending message, not the payload.
It sleeps until the head is due (or until a producer schedules something
earlier and wakes it), then copies the record from the delay log into the
ready log.

Why two logs instead of one log with a timestamp filter? Consumers keep
**pure Kafka semantics** on the ready log: monotonically increasing offsets,
sequential reads, a single committed offset per partition per group,
replay by resetting the offset. No "skip over not-yet-due records" logic,
no per-message acks.

### Crash safety (exactly-once hand-off from delay → ready)

Each ready record carries `source` = the delay-log offset it came from.
Periodically (and on Close) the scheduler writes `sched.ckpt`:

- `delay_low` — every delay offset below this has been released
- `fired` — released offsets ≥ `delay_low` (out-of-order releases)
- `ready_from` — ready-log end at checkpoint time

Both logs are fsynced before the checkpoint is written (atomic rename).
On restart: `fired` ∪ {`source` of every ready record from `ready_from`} is
the set already released; every delay record ≥ `delay_low` not in it goes
back on the heap. A crash between "append to ready" and "checkpoint" can
therefore never release the same message twice, and nothing is lost.
Delay-log segments entirely below `delay_low` are deleted after each
checkpoint.

### Storage

`internal/wal` is a segmented log: `00000000000000000000.seg` files of
`[len][crc32c][payload]` frames. Opening a log scans segments to rebuild an
in-memory offset index and truncates a torn tail on the active segment.

```
data/
  topics/<topic>/meta.json
  topics/<topic>/<partition>/delay/*.seg
  topics/<topic>/<partition>/ready/*.seg
  topics/<topic>/<partition>/sched.ckpt
  groups/<group>.json        committed offsets
```

### Semantics

- **Delivery**: at-least-once. Commit after processing; anything polled but
  not committed is redelivered after a restart or rebalance.
- **Timing**: never early. Lateness is scheduler wake-up latency
  (sub-millisecond normally) plus how fast consumers poll.
- **Ordering**: per partition, by `(DeliverAt, produce order)` among
  scheduled messages. Immediate messages skip the delay log, so they can
  interleave with scheduled ones that came due at the same moment.
- **Consumer groups**: partitions are split round-robin among a group's
  members; joining/leaving rebalances. `Commit` after a rebalance returns
  `ErrRebalanced`. Different groups each receive every message.
- **Durability**: `SyncWrites: true` fsyncs every produce and release.
  Otherwise data is fsynced at segment roll and each checkpoint.

## Layout

| file | what |
|------|------|
| `broker.go` | `Open`, `CreateTopic`, `Produce`/`Publish`/`Schedule`, `Stats`, `Close` |
| `partition.go` | delay/ready logs, scheduler loop, recovery, checkpointing |
| `consumer.go` | consumer groups, `Poll`, `Commit`, offset store |
| `record.go` | `Record`, `Message`, binary encoding |
| `clock.go` | injectable clock (tests use a fake one) |
| `internal/wal` | segmented append-only log |
| `proto/chronoq/v1/chronoq.proto` | gRPC API |
| `gen/chronoqv1` | generated gRPC code |
| `server` | gRPC service on top of a `Broker` |
| `cmd/chronoqd` | standalone server binary |
| `kafkabridge`, `cmd/chronoq-kafka` | scheduled delivery for an existing Kafka cluster |
| `examples/kafka` | plain Kafka producer/consumer using the bridge |
| `cmd/chronoqbench` | benchmark |
| `client` | Go client: `Produce`/`Schedule`, `Subscribe`/`Ack`, `Consume` with retries |
| `demo/orders` | example app (see below) |

```bash
go test -race ./...
go run ./examples/basic
```

## Use it with your existing Kafka

Kafka has no built-in way to deliver a message later. `chronoq-kafka` adds
it without replacing Kafka or changing your consumers. You keep using your
normal Kafka client, in any language, and add two headers:

```
Produce to topic "chronoq.schedule" with headers:
  chronoq-target:      orders                 the topic it should land in
  chronoq-deliver-at:  1767225600000          unix ms, or RFC 3339 "2026-01-01T00:00:00Z"
    or chronoq-delay:  15m                    after the record's timestamp ("30s", "2h", or ms)
```

At that time the record appears on `orders` with its original key, value and
headers, plus `chronoq-scheduled-for` and `chronoq-source`. Records that
can't be scheduled (no target, a bad time) or delivered (e.g. a target topic
that doesn't exist) go to `chronoq.invalid` with a `chronoq-error` header,
so nothing is dropped silently.

```
 your producer ──► chronoq.schedule ──► chronoq-kafka ──(at deliver-at)──► orders ──► your consumers
  (any client)        (Kafka)           holds records        (Kafka)        (unchanged)
                                        on disk until due
```

Run it next to your cluster:

```bash
go run ./cmd/chronoq-kafka -brokers kafka-1:9092,kafka-2:9092 -data /var/lib/chronoq-kafka
```

**See it in a browser.** This command runs an in-memory Kafka and the
bridge in one process, with a web page showing all three steps: the plain
Kafka producer (with the exact headers it sends), what chronoq is holding,
and what the plain Kafka consumer receives and how late. Payments fail on
their first attempt to show retry with backoff, and a button schedules
10,000 messages for the same instant.

```bash
go run ./demo/kafka      # open http://localhost:8082
```

No Kafka handy? `-dev` also starts an in-memory Kafka on `localhost:9092`:

```bash
go run ./cmd/chronoq-kafka -dev     # terminal 1
go run ./examples/kafka             # terminal 2: plain Kafka producer + consumer
```

### From your language

**Java** (kafka-clients)
```java
var rec = new ProducerRecord<>("chronoq.schedule", orderId, payload);
rec.headers().add("chronoq-target", "orders".getBytes(UTF_8));
rec.headers().add("chronoq-delay", "15m".getBytes(UTF_8));
producer.send(rec);
```

**Python** (confluent-kafka)
```python
producer.produce("chronoq.schedule", key=order_id, value=payload,
                 headers=[("chronoq-target", "orders"),
                          ("chronoq-deliver-at", str(int(send_at.timestamp() * 1000)))])
```

**Node** (kafkajs)
```js
await producer.send({ topic: "chronoq.schedule", messages: [{
  key: orderId, value: payload,
  headers: { "chronoq-target": "orders", "chronoq-delay": "15m" },
}]});
```

**Go** (franz-go; any Go client works the same way)
```go
cl.Produce(ctx, &kgo.Record{
    Topic: "chronoq.schedule", Key: key, Value: payload,
    Headers: kafkabridge.ScheduleAfter("orders", 15*time.Minute),
}, nil)
```

### Retries with backoff in plain Kafka

When processing fails, produce the record to `chronoq.schedule` with
`chronoq-target` set to the original topic and `chronoq-delay: 30s`. It comes
back to the same topic in 30 seconds, with no retry topics or sleeping
consumers.

### Guarantees and operation

- **At-least-once.** The bridge commits Kafka offsets only after the batch is
  fsynced to its store, and marks a record done only after Kafka has accepted
  it on the target topic. A graceful restart causes no duplicates. A crash
  can cause a few, so consumers that must not double-process can
  de-duplicate on the `chronoq-source` header.
- **Ordering.** Records with the same key are delivered in due-time order.
- **Long delays (hours, days, months).** Any delay works, and it doesn't
  depend on Kafka's retention: once ingested, the record lives in the
  bridge's data dir, not on the schedule topic. Restarts are fine. If the
  bridge is down when a record comes due, it is delivered as soon as the
  bridge is back. The scheduler re-checks the wall clock at least every 5 s,
  so a machine that sleeps, or a clock correction, delays delivery by at most
  about 5 s after waking.
- **Scale out.** Run several bridges with the same `-group` and their own
  `-data` dirs, and Kafka splits the schedule topic's partitions between them.
  Each bridge delivers what it ingested, so keep its data dir on a
  persistent disk.
- **Security.** Pass TLS/SASL settings through `kafkabridge.Config.KafkaOpts`.
  The command-line tool doesn't expose them yet.

## gRPC server

Run chronoq as a service so any language can use it:

```bash
go run ./cmd/chronoqd -addr :7070 -data ./chronoq-data -topics orders:3
```

API (`proto/chronoq/v1/chronoq.proto`):

| RPC | what |
|-----|------|
| `CreateTopic` | idempotent |
| `Produce` | `deliver_at` unset = now |
| `Subscribe` | bidirectional stream: send `join`, receive message batches, send `commit`s. Group membership lasts as long as the stream. |
| `Stats` | scheduled count and next due time per partition |

Server reflection is on, so `grpcurl -plaintext localhost:7070 list` works.
For other languages, generate a client from the `.proto` file.

Go client:

```go
c, _ := client.Dial("localhost:7070")
c.Schedule(ctx, "orders", []byte(orderID), payload, time.Now().Add(15*time.Minute))

// Runs the handler for each due message, reconnecting if the server restarts.
// If the handler returns an error, the message is scheduled again with
// backoff (1s, 2s, 4s, …). After 5 failed attempts it goes to "orders.dlq".
c.Consume(ctx, "order-worker", "orders", client.ConsumeOptions{}, handle)
```

Regenerate the gRPC code after editing the `.proto` file:

```bash
protoc -I proto --go_out=gen --go_opt=module=github.com/Anish241/chronoq/gen \
  --go-grpc_out=gen --go-grpc_opt=module=github.com/Anish241/chronoq/gen \
  proto/chronoq/v1/chronoq.proto
```

## Demo: order reminders and expiry

`demo/orders` is a small shop backend with a web page. Placing an order
schedules two chronoq messages: a payment reminder (default after 15s) and
an expiry check (default after 30s). The worker checks the order's state
when each one comes due. An unpaid order gets a reminder email (logged) and
is then cancelled. A paid order is left alone, so paying never has to
cancel anything in chronoq.

```bash
go run ./cmd/chronoqd -data ./chronoq-data          # terminal 1
go run ./demo/orders -remind 15s -expire 30s        # terminal 2
open http://localhost:8080
```

Run a second copy of the demo with another `-http` port and both copies
share the work through the `order-worker` consumer group.

## Demo: schedule send

`demo/messages` is a "schedule send" page. You write a message, pick when it
should go out (in 10 s, 30 s, 1 min, 5 min, or an exact time), and optionally
make it repeat. chronoq holds the message until its send time, and then it
appears in the recipient's inbox, labelled with how late it arrived
(usually about 1 ms).

- The chronoq record carries the whole message, so scheduled messages
  survive a restart of the demo. chronoq still delivers them on time.
- Each time a repeating message is sent, the worker schedules the next one.
  The next time is based on the scheduled time, not the actual send time,
  so repeats don't drift.
- Cancelling never touches chronoq: the worker skips cancelled messages.
- Sends are de-duplicated by message ID and repeat number, because chronoq
  can deliver a message more than once.

```bash
go run ./cmd/chronoqd -data ./chronoq-data   # terminal 1
go run ./demo/messages                       # terminal 2
open http://localhost:8081
```

## Performance

`cmd/chronoqbench` schedules N messages, consumes them, and reports
throughput, memory, lateness and restart time.

```bash
go run ./cmd/chronoqbench -n 1000000 -window 30s   # spread over 30 seconds
go run ./cmd/chronoqbench -n 100000 -window 0      # all due at the same instant
```

Results on an Apple M5 laptop (10 cores) with 100-byte messages, the
library used in-process, the default settings (no fsync per write), and
8 consumers committing after every batch:

| scenario | result |
|----------|--------|
| produce 1M scheduled messages | 2.4 s (~410K msg/s) |
| memory with 1M pending | ~30 MB heap; 143 MB on disk |
| 1M spread over 30 s: release delay | p50 10 µs, p99 7 ms |
| 1M spread over 30 s: received by consumer | p50 0.5 ms, p99 156 ms |
| 100K due at the same instant | all released within 0.24 s, all received within 0.27 s |
| 100K at once, 32 partitions | all received within 0.19 s |
| 1M due at the same instant | all released within 1.8 s, all received within 2.4 s |
| restart with 1M pending | 1.5 s to reopen |
| messages delivered early | 0 in every run |

A burst is limited by throughput: about 550–650K releases per second on this
machine. Messages in a burst come out in order of due time, then produce
order. More partitions spread the work over more cores.

## Limits and next steps

- **No auth or TLS** on the gRPC server yet. Keep it on a private network,
  or add `grpc.Creds` and an auth interceptor in `cmd/chronoqd`.
- **No replication.** For HA, replicate the ready+delay logs (Raft per
  partition) or run on replicated storage.
- **Heap memory** is 16 B × pending messages per partition (10 M pending ≈
  160 MB). For billions of far-future messages, swap the heap for a
  hierarchical timing wheel that only loads the next time bucket from disk.
- **Far-future messages pin delay segments** (a segment is deleted only when
  everything in it is released). Fix: periodically rewrite still-pending
  records into a fresh segment.
- **No ready-log retention yet.** Add age/size-based `TruncateBefore` on the
  ready log; consumers already skip truncated offsets.
- **Cancel/reschedule** could be added with a tombstone set checked at
  release time.
