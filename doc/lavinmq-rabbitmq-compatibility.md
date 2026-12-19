# LavinMQ and RabbitMQ Compatibility in the amqp091 Provider

## Purpose

The `amqp091` provider connects arke to RabbitMQ and to
[LavinMQ](https://lavinmq.com), a Crystal implementation of AMQP
0-9-1 positioned as a RabbitMQ replacement. This document records
the current compatibility state of each broker: what works, what is
emulated, and where behavior differs. It is based on the provider
code in `internal/provider/connectors/amqp091/` and on integration
runs against RabbitMQ 4.4.1 and LavinMQ 2.12.1 (see
[Verification evidence](#verification-evidence)).

## Status summary

| Capability | RabbitMQ 4.4.1 | LavinMQ 2.12.1 |
| --- | --- | --- |
| AMQP 0-9-1 queues, exchanges, bindings | Yes | Yes |
| TLS (`amqps` + HTTPS management) | Yes | Yes |
| Publisher confirms | Yes | Yes |
| Quorum queues | Native | Accepted, downgraded to default type |
| Streams | RabbitMQ Streams protocol (5552) | AMQP stream queues via shim |
| Stream deduplication | Protocol publishing ID | Client-side filter in shim |
| Stream consumer groups | Native stored offsets | Durable offset queues in arke |
| Single-active-consumer (streams) | Yes | Not supported; option ignored |
| `timestamp_in_ms` header | Broker interceptor | Synthesized by arke |
| Management API used by arke | Yes | Yes (see limitations) |
| Redelivery cap (`x-acquired-count`) | Yes | Not verified |

## How the provider tells the brokers apart

Flavor detection reads the `product` property from the AMQP
connection handshake (`serverProductFromProperties` in
`amqp091helpers.go`, stored on the connection in
`amqp091shim.go`). RabbitMQ reports `RabbitMQ`; LavinMQ reports
`LavinMQ`. `(*BrokerDetails).brokerIsLavinMQ` in `amqp091.go`
compares case-insensitively.

Unknown or empty products are treated as RabbitMQ. This keeps the
existing RabbitMQ path, unit-test mocks, and any unrecognized
AMQP broker on today's behavior; only an explicit LavinMQ product
diverts to the LavinMQ branches.

## Queues, exchanges, and bindings

Queue and exchange traffic uses one shared AMQP path
(`amqp091shim.go`) for both brokers:

- Queues and exchanges are always declared durable, and queues are
  bound durable, as before.
- Queue arguments pass through, including `x-queue-type`,
  `x-message-ttl`, `x-expires`, dead-letter settings,
  `x-delivery-limit`, `x-max-length`, and
  `x-single-active-consumer`. Source names gain a `.quorum` suffix
  for quorum sources, as before.
- Exchanges of type direct, topic, fanout, and headers, plus
  exchange-to-exchange bindings, work on both brokers.

Two LavinMQ differences matter:

- **Quorum queues are downgraded.** LavinMQ 2.12.1 does not
  implement quorum queues. Declaring `x-queue-type: quorum`
  succeeds, is logged as unsupported, and the queue falls back to
  LavinMQ's default type. Functionality (declare, publish,
  consume, stats) is unaffected in tests, but there is no quorum
  replication or HA guarantee; the single-node test setup cannot
  verify HA behavior either way.
- **Empty header tables are dropped.** RabbitMQ round-trips an
  empty AMQP header table; LavinMQ delivers `Headers == nil`.
  Consumers assign tracing headers into that map, so
  `fromAmqpMessage` substitutes an empty map when conversion
  yields nil. Without this fix, LavinMQ deliveries panicked with
  "assignment to entry in nil map".

Management operations go through the RabbitMQ-compatible HTTP API
on both brokers (admin port defaults to broker port + 10000, so
5671 pairs with 15671 under TLS):

- `GET /api/queues/{vhost}/{queue}` for `SourceStats`
- `GET /api/exchanges/{vhost}` to preload known exchanges
- `GET /api/bindings/{vhost}/e/{exchange}/q/{queue}/` and the
  per-key variant for binding cleanup

LavinMQ answers these endpoints with compatible shapes for the
fields arke reads (`consumers`, `messages`, `message_stats`).
One observed difference: the queue object's `type` field is null
on LavinMQ even for queues declared with `x-queue-type: quorum`.
Arke does not read that field, so this is cosmetic today.

## Headers and timestamps

RabbitMQ's `set_header_timestamp` message interceptor stamps
`timestamp_in_ms` on delivery. LavinMQ has no interceptors, so
arke synthesizes the header on the LavinMQ path only, and only
when absent (`addReceivedTimestampHeader` in
`amqp091helpers.go`); an existing value is never overwritten.
RabbitMQ deliveries are untouched.

For streams, both brokers expose
`x-opt-rabbitmq-received-time`, which arke copies to
`timestamp_in_ms`; the LavinMQ shim sets it from the AMQP
delivery timestamp. The `x-current-offset` stream header is
populated on both paths.

## Streams

Streams are where the brokers diverge most. Arke's stream API
(produce, consume, offsets, consumer groups, dedup, stats) is
implemented twice behind `streamConnectionShim`
(`streamshim.go`).

### RabbitMQ

The original implementation over `rabbitmq-stream-go-client`:
native Streams protocol on port 5552 (TLS variant uses the
stream SSL listener), reliable producers, protocol-level
publishing IDs for dedup, server-side stored offsets, and
`SingleActiveConsumer` support.

### LavinMQ

LavinMQ has no Streams listener and rejects `stream` exchanges.
Its stream queues are AMQP-native append-only queues
(`x-queue-type: stream`) with independent per-consumer read
positions and an `x-stream-offset` delivery header, so
`lavinstreamshim.go` implements the same shim interface over
AMQP 0-9-1:

- **Declare.** `DeclareStream` declares a durable stream queue;
  a positive source TTL becomes `x-max-age: "<ttl>s"`. LavinMQ
  stream queues are always durable and cannot be exclusive,
  auto-delete, dead-lettered, or given a delivery limit; arke
  already rejects `AutoDelete`/`Exclusive` stream options before
  the shim, so the restrictions align.
- **Publish.** Pooled AMQP channels with optional publisher
  confirms, persistent delivery. Publishing to a missing stream
  is rejected via passive declare, matching the RabbitMQ
  client's behavior.
- **Consume.** `basic.consume` with an `x-stream-offset`
  argument. LavinMQ offsets are 1-based; arke and RabbitMQ
  Streams offsets are 0-based. Translation happens at the shim
  boundary: `first` and `last` pass through, `next`/empty pass
  through, numeric `n` becomes `n + 1`, and `continue` becomes
  the stored 0-based offset + 2. Deliveries convert the
  `x-stream-offset` header back by subtracting 1. Because the
  shared stream handler reads offsets from a
  `stream.ConsumerContext`, the shim presents a stand-in
  `stream.Consumer` whose offset field it sets per delivery
  (the client type exposes no setter).
- **Offsets.** Instead of LavinMQ's automatic offset tracking —
  which stores the last *delivered* message on ack, and in
  2.12.1 probing sometimes resumed from the beginning or
  replayed the backlog — arke stores offsets itself:
  `StoreOffset` publishes the decimal offset to a durable
  single-message per-(stream, consumer) queue
  (`x-max-length: 1`, `x-overflow: drop-head`, so each publish
  atomically replaces the stored value and an interrupted store
  cannot empty the record) named
  `arke.streamoffsets.<stream>.<consumer>` (sanitized, with a
  hash suffix when sanitization changes a name, hashed outright
  if over 255 characters), confirmed by the broker, with a
  per-connection monotonic guard so out-of-order concurrent
  acks cannot rewind an offset. `GetConsumerOffset` reads it
  back (basic.get + republish) and returns the exact
  `Offset not found` error text the RabbitMQ client produces,
  which stats handling and tests assert on. A `basic.get` that
  does not answer within 5s abandons the offset channel and
  marks that queue *settling*: `GetConsumerOffset` and
  `StoreOffset` refuse the queue with a retryable
  "is still settling ... please retry" error until the
  abandoned channel closes, and the newest refused ack offset
  is kept and stored by that close (retried up to 3 times
  after a failure). If the connection goes away first the
  deferred offset is dropped, so reconnect replays that span
  instead of skipping it.
  `GetStreamOffset` passive-declares the stream queue and
  returns `messages - 1`.
- **Ack semantics.** The AMQP delivery is acked once the
  handler accepts it; the durable resume position is arke's
  stored offset, written when the client acks (or slightly
  later while a timed-out offset read settles, see Offsets).
  Stream messages are never removed by acking on either broker. If the shim's
  AMQP connection closes (broker restart, TCP drop), the next
  stream call rebuilds the stream connection and publishers are
  recreated on demand. A dead consumer signals closure, the
  subscription returns a "connection closed" error, and the
  client re-subscribes; the consumer itself is not reconnected
  in place (RabbitMQ's HA clients do reconnect in place). An
  intentional client disconnect still ends the subscription
  cleanly (EOF) as before.
- **Consumer groups** map to the consumer name used as the
  offset-queue key, as on RabbitMQ.
- **Single-active-consumer is not emulated.** The shim accepts
  and ignores the option (`_ = singleActive`); LavinMQ stream
  queues have no SAC support, so competing consumers in a group
  can both receive messages.

Shared arke-level stream behavior is identical on both brokers:
`PublisherName` is required when `PublishID > 0`, gzip
`transfer-encoding` is decompressed above the shim, the prefetch
latch applies, and nack releases the latch without redelivery.

### Deduplication

On RabbitMQ, dedup uses the stream protocol publishing ID. On
LavinMQ, broker-side dedup (`x-message-deduplication` with a
dedup header) works on classic queues but is silently ignored
on stream queues in 2.12.1 — duplicate publishes are stored and
delivered. The shim therefore stamps `publisherName:PublishID`
in an `x-arke-dedup-id` header at publish time and filters
repeats per consumer, stripping the header before delivery.
Dedup state lives for one consumer's lifetime (see
[Limitations](#known-limitations)).

## Known limitations

These are recorded as `shortcut:` comments in
`lavinstreamshim.go` where they apply:

1. **`last` starts at the last chunk.** LavinMQ's `last`
   consume argument begins at the last segment, not provably
   the last message, so a `last` consumer may receive more
   than one message.
2. **`LastOffset` is count-based on LavinMQ.** It is derived
   as `messages - 1`, which equals the last offset only while
   retention (`x-max-age`, `x-max-length`, …) has not dropped
   messages from the head. Retention on LavinMQ is evaluated
   per whole segment, so counts also move in steps.
3. **Dedup memory is bounded per consumer.** The dedup cache
   holds the last 100000 publisher/publishing-id pairs for one
   consumer's lifetime; restarting a consumer (or arke), or
   exceeding the bound, can let duplicates through that
   RabbitMQ would suppress by publishing ID.
4. **No single-active-consumer on LavinMQ streams** (above).
5. **Offset monotonicity is per connection.** Two arke
   instances sharing a consumer group can still race their
   offset stores; the same exposure exists on RabbitMQ.
6. **Quorum queues have no HA semantics on LavinMQ** (above).
7. **Redelivery cap needs a broker header.** Queue nack
   handling caps redelivery via the RabbitMQ-provided
   `x-acquired-count` header (`ARKE_MAX_ACQUIRED_COUNT`,
   default 20). Whether LavinMQ classic queues set this header
   was not verified; if absent, the cap never triggers there.
8. **A stuck offset read parks its channel for the life of
   the connection.** The abandoned-channel close has no hard
   bound: a broker that keeps heartbeating but never answers
   the wedged `basic.get` keeps that close goroutine parked,
   its offset record unacked, and that queue refused as
   settling until the connection goes away. Repeated timeouts
   add one parked goroutine each until then.
9. **Not verified:** broker failover and clustering on either
   broker, multi-node LavinMQ, and exclusive-queue semantics
   (`TestProduceManyConsumeManyExclusive` is skipped on both
   brokers). MQTT, federation, and other LavinMQ features are
   out of scope for this provider.

## Verification evidence

The unmodified integration suite in `tests/integration/` was run
against both brokers, plain and TLS, with the arke binary built
from this branch. The integration tests were not changed for
this work (`git diff main...HEAD -- tests/integration/` is
empty). Three tests skip on every broker and configuration;
they are pre-existing skips unrelated to this change.

| Broker | Transport | Result | Duration |
| --- | --- | --- | --- |
| LavinMQ 2.12.1 | AMQP 5672, management 15672 | 52 pass, 3 skip | 192.6s |
| LavinMQ 2.12.1 | TLS 5671 / 15671 | 52 pass, 3 skip | 193.1s |
| RabbitMQ 4.4.1 | AMQP 5672, Streams 5552 | 52 pass, 3 skip | 214.5s |
| RabbitMQ 4.4.1 | TLS 5671 / 15671, Streams TLS | 52 pass, 3 skip | 219.6s |

Stream-specific coverage passing on LavinMQ includes:
produce/consume plain, compressed, confirmed, and prefetched;
`TestConsumeContinueOffset`; deduplication and its
missing-producer-name failure; topic-exchange streams;
`TestConsumeSourceStats` and `TestConsumeSourceStatsGroup`;
`TestConsumeDeclareOnly`; and
`TestStreamHeaderReceivedTimeEqualsTimestampInMs`.

Representative invocation (TLS variant shown in parentheses):

```sh
ARKE_BROKER_HOSTNAME=127.0.0.1 \
ARKE_BROKER_PORT=5672 \            # (5671 with ARKE_PROVIDER_TLS=true)
ARKE_BROKER_ADMIN_PORT=15672 \     # (15671)
GOFLAGS=-mod=mod go test -count=1 -timeout 12m \
  -tags=integration -v ./tests/integration/
```

CI on the pull request is green (go-lint, go-test including
govulncheck, lint-other-files including secret scanning, and
DCO). CI also runs the LavinMQ and RabbitMQ stream integration
subsets above as dedicated jobs (LavinMQ release binary;
RabbitMQ official Docker image), and the amqp091 package unit
tests under `-race`. Unit gates: `go build ./...`,
`go test -race ./...`, and
`golangci-lint run` with the repo config all pass;
`govulncheck` is clean under the pinned Go 1.27.5 with
`golang.org/x/net` v0.64.0.

Environment notes from the test runs: brokers ran from release
binaries outside the working tree (no Docker in the sandbox),
sequentially, since both bind the same ports. RabbitMQ ran as
`rabbit@localhost` so its advertised stream broker hostname
resolves locally; with the default hostname, stream publisher
creation fails name resolution before reaching the provider.
Arke was launched with the docker-compose rate-limit envs
(`ARKE_RATE_LIMIT_BUCKET_SIZE=20`, refill 10s, max-age 600s),
which `TestRateLimits` depends on, and, for TLS runs,
`ARKE_TRUSTED_CA_CERTIFICATES_PEM_FILE` pointing at the test CA.

## Re-verification checklist for broker upgrades

When upgrading either broker, re-probe these behaviors before
trusting compatibility; several were only established
empirically for the versions above:

- Handshake `product` property value and spelling.
- Empty header table handling on delivery.
- Presence of `set_header_timestamp` (RabbitMQ) or a
  replacement mechanism (LavinMQ).
- Broker-side dedup on stream queues (LavinMQ ignored it in
  2.12.1; if fixed upstream, the client-side filter becomes
  redundant but harmless).
- `last` consume-argument semantics and offset numbering
  (1-based) on LavinMQ stream queues.
- Automatic offset tracking resume behavior, if the shim ever
  switches to it.
- Management API response shapes for queues, exchanges, and
  bindings, including the queue `type` field.
- Quorum queue support and log behavior on LavinMQ.
- Presence of `x-acquired-count` on LavinMQ classic queues.
- Passive-declare message counts under retention, which
  `GetStreamOffset` depends on.
