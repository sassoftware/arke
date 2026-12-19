// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package amqp091

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"errors"
	"fmt"
	"math"
	"net"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"
	"unsafe"

	amqp "github.com/rabbitmq/amqp091-go"
	streamamqp "github.com/rabbitmq/rabbitmq-stream-go-client/pkg/amqp"
	"github.com/rabbitmq/rabbitmq-stream-go-client/pkg/message"
	"github.com/rabbitmq/rabbitmq-stream-go-client/pkg/stream"
	"github.com/sassoftware/arke/internal/util"
)

// LavinMQ has no RabbitMQ Streams listener, but its stream queues are AMQP
// native: declare with x-queue-type=stream, consume with an x-stream-offset
// argument, and each delivery carries its position in an x-stream-offset
// header. lavinStreamConnection implements the same streamConnectionShim
// interface as the RabbitMQ Streams client on top of plain AMQP 0-9-1, so
// the rest of the provider (subscribe/publish/stats) is broker-agnostic.
//
// Offsets seen by arke stay 0-based (RabbitMQ Streams numbering); LavinMQ
// offsets are 1-based, so the shim converts at the boundary. Consumer
// offsets are kept in a small durable queue per (stream, consumer) pair
// rather than using LavinMQ automatic offset tracking, whose
// stores-the-last-delivered semantics would skip unacked messages.

const lavinDedupHeaderName = "x-arke-dedup-id"

// maxSeenDedupIDs bounds the per-consumer dedup cache so a long-running
// consumer's memory does not grow with the number of distinct
// publisher/publishing-id pairs it has seen.
const maxSeenDedupIDs = 100000

// lavinStreamOffsetArg is the AMQP consume argument and delivery header
// LavinMQ uses for stream queue offsets.
const lavinStreamOffsetArg = "x-stream-offset"

// Shared with the RabbitMQ stream client so errors.Is matches on both paths.
var errOffsetNotFound = stream.OffsetNotFoundError

// lavinConfirmTimeout bounds publisher and offset confirm waits, matching the
// RabbitMQ stream producer's confirmation timeout.
const lavinConfirmTimeout = 5 * time.Second

// errOffsetSettling marks a refusal while an abandoned offset queue settles.
// The ack path defers these offsets, so it logs them below Warn.
var errOffsetSettling = errors.New("offset settling")

// Swappable in tests, which have no broker to answer the shim's RPCs.
var (
	lavinOffsetReadTimeout = lavinConfirmTimeout

	lavinChannelGet = func(ch *amqp.Channel, queue string) (amqp.Delivery, bool, error) {
		return ch.Get(queue, false)
	}
	lavinChannelClose      = func(ch *amqp.Channel) error { return ch.Close() }
	lavinGetConsumerOffset = func(c *lavinStreamConnection, streamName string, consumerName string) (int64, error) {
		return c.GetConsumerOffset(streamName, consumerName)
	}
)

type lavinStreamConnection struct {
	connStr          string
	tlsCfg           *tls.Config
	clientIdentifier string

	mu         sync.Mutex
	conn       *amqp.Connection
	closed     bool
	publishers map[string][]*lavinStreamPublisher

	offsetMu sync.Mutex
	// offsetIOMu serializes offset channel RPCs so offsetMu is never held
	// across a broker round trip.
	offsetIOMu     sync.Mutex
	offsetCh       *amqp.Channel
	offsetMax      map[string]int64
	offsetDeclared map[string]bool
	// offsetAbandoned holds offset queues whose get was abandoned mid-flight;
	// their record is unacked until the abandoned channel closes.
	offsetAbandoned map[string]bool
	// offsetPending keeps the newest ack offset refused for each abandoned
	// queue, so the close goroutine can store it once the queue settles.
	offsetPending map[string]lavinPendingOffset
}

type lavinPendingOffset struct {
	streamName string
	offset     int64
}

type lavinStreamPublisher struct {
	streamName    string
	publisherName string
	ch            *amqp.Channel
	pcChan        chan streamMessageResponseShim
}

type lavinStreamConsumer struct {
	ch        *amqp.Channel
	tag       string
	done      chan struct{}
	closeOnce sync.Once
}

type lavinStreamStatus struct {
	confirmed    bool
	publishingID int64
	err          error
	msg          message.StreamMessage
}

// NewLavinStreamConnection creates a stream connection backed by AMQP
// stream queues on a LavinMQ broker. Swappable in tests like NewStreamConn.
var NewLavinStreamConnection = newLavinStreamConnection

func newLavinStreamConnection(bd *BrokerDetails) streamConnectionShim {
	cf := bd.connectionConfig
	scheme := "amqp"
	if bd.tlsEnabled {
		scheme = "amqps"
	}
	tenant := cf.GetTenant()
	if tenant == "" {
		tenant = "/"
	}
	// Build with net/url so credentials and vhost are escaped: a password
	// containing @ : / # or a vhost such as "my/vhost" must survive parsing.
	u := url.URL{
		Scheme: scheme,
		User:   url.UserPassword(cf.GetCredentials().GetUsername(), cf.GetCredentials().GetPassword()),
		Host:   net.JoinHostPort(cf.GetHost(), strconv.Itoa(int(cf.GetPort()))),
		Path:   "/" + tenant,
	}
	connStr := u.String()
	return &lavinStreamConnection{
		connStr:          connStr,
		tlsCfg:           bd.tlsConfig,
		clientIdentifier: bd.ClientIdentifier,
		publishers:       make(map[string][]*lavinStreamPublisher),
	}
}

func (c *lavinStreamConnection) Connect() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn != nil {
		return nil
	}
	conn, err := amqp.DialConfig(c.connStr, amqpConfig(c.clientIdentifier, c.tlsCfg))
	if err != nil {
		return err
	}
	c.conn = conn
	return nil
}

func (c *lavinStreamConnection) Close() error {
	c.mu.Lock()
	c.closed = true
	publishers := c.publishers
	c.publishers = make(map[string][]*lavinStreamPublisher)
	conn := c.conn
	c.conn = nil
	c.mu.Unlock()

	// Tear the AMQP connection down before waiting on offset I/O: a basic.get
	// stuck on a slow broker is unblocked by connection shutdown, so Close()
	// must not queue behind it.
	// CloseDeadline bounds the close handshake; without it a broker that keeps
	// heartbeating but never answers connection.close hangs teardown while
	// getStreamConnection holds bd.streamConnMu.
	var closeErr error
	if conn != nil {
		closeErr = conn.CloseDeadline(time.Now().Add(lavinConfirmTimeout))
	}
	for _, pool := range publishers {
		for _, pub := range pool {
			_ = pub.ch.Close()
		}
	}
	// offsetCh is guarded by offsetMu, not mu; dropOffsetChannel takes
	// offsetMu and waits out any in-flight offset store. Taking mu first
	// and offsetMu second would invert the lock order offsetChannel uses.
	c.dropOffsetChannel()
	return closeErr
}

func (c *lavinStreamConnection) IsClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed || c.conn == nil || c.conn.IsClosed()
}

// isShutdown reports whether Close has run. Unlike IsClosed it ignores a nil
// connection, so a retry loop in tests (no connection) is not cut short.
func (c *lavinStreamConnection) isShutdown() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

func (c *lavinStreamConnection) channel() (*amqp.Channel, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.conn == nil {
		return nil, errors.New(errMsgConnectionClosed)
	}
	return c.conn.Channel()
}

func (c *lavinStreamConnection) DeclareStream(streamName string, ttl int64) error {
	ch, err := c.channel()
	if err != nil {
		return err
	}
	defer func() { _ = ch.Close() }()

	args := amqp.Table{"x-queue-type": "stream"}
	if ttl > 0 {
		args["x-max-age"] = fmt.Sprintf("%ds", ttl)
	}
	_, err = ch.QueueDeclare(streamName, true, false, false, false, args)
	return err
}

func (c *lavinStreamConnection) GetPublisher(streamName string, publisherName string, confirm bool) streamPublisherShim {
	key := genPublisherKey(streamName, publisherName, confirm)

	c.mu.Lock()
	if pool := c.publishers[key]; len(pool) > 0 {
		pub := pool[len(pool)-1]
		c.publishers[key] = pool[:len(pool)-1]
		c.mu.Unlock()
		return pub
	}
	c.mu.Unlock()

	// Like the RabbitMQ Streams producer, refuse to publish to a stream
	// that does not exist.
	ch, err := c.channel()
	if err != nil {
		util.Logger.Debugf("Error creating publisher : %v\n", err)
		return nil
	}
	defer func() { _ = ch.Close() }()
	if _, err := ch.QueueDeclarePassive(streamName, false, false, false, false, nil); err != nil {
		util.Logger.Debugf("Error creating publisher : %v\n", err)
		return nil
	}

	pubCh, err := c.channel()
	if err != nil {
		util.Logger.Debugf("Error creating publisher : %v\n", err)
		return nil
	}
	var pcChan chan streamMessageResponseShim
	if confirm {
		if err := pubCh.Confirm(false); err != nil {
			_ = pubCh.Close()
			util.Logger.Debugf("Error creating publisher : %v\n", err)
			return nil
		}
		pcChan = make(chan streamMessageResponseShim, 1)
	}

	pub := &lavinStreamPublisher{streamName: streamName, publisherName: publisherName, ch: pubCh, pcChan: pcChan}

	// Not pooled here: the caller owns the publisher until PutPublisher.
	// Pooling it now too would hand the same publisher (one channel, one
	// 1-slot pcChan) to two concurrent callers.
	return pub
}

func (c *lavinStreamConnection) PutPublisher(confirm bool, publisher streamPublisherShim) {
	pub, ok := publisher.(*lavinStreamPublisher)
	if !ok {
		return
	}
	// A failed or interrupted publish can leave a status queued in pcChan
	// (streamPrepareAndSend only drains it on success); drop it so the
	// next publish on this pooled publisher does not block forever
	// sending into the full 1-slot channel.
	select {
	case <-pub.pcChan:
	default:
	}
	key := genPublisherKey(pub.streamName, pub.publisherName, confirm)
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.publishers[key]) >= maxPoolProducers {
		_ = pub.ch.Close()
		return
	}
	c.publishers[key] = append(c.publishers[key], pub)
}

func (p *lavinStreamPublisher) Publish(ctx context.Context, msg streamMessage) error {
	compressedMsg, err := compressMessage(msg)
	if err == nil {
		msg = compressedMsg
	} else {
		util.Logger.Debugf("Compression failed, sending uncompressed message: %v", err)
	}

	headers := make(amqp.Table, len(msg.Headers)+1)
	for name, value := range msg.Headers {
		headers[name] = value
	}
	// LavinMQ stream queues ignore its own deduplication arguments, so
	// carry the (publisher, publishing id) pair for consumer-side filtering.
	// shortcut: dedup only holds within one consumer's lifetime, and only
	// for the last maxSeenDedupIDs ids; upgrade if LavinMQ dedups stream
	// queues or cross-restart dedup is required.
	if msg.PublishID > 0 {
		headers[lavinDedupHeaderName] = fmt.Sprintf("%s:%d", p.publisherName, msg.PublishID)
	}

	pub := amqp.Publishing{
		Headers:         headers,
		Body:            msg.Body,
		ContentType:     msg.ContentType,
		ContentEncoding: msg.ContentEncoding,
		DeliveryMode:    amqp.Persistent,
		Timestamp:       time.Now(),
	}

	ctx, cancel := context.WithTimeout(ctx, lavinConfirmTimeout)
	defer cancel()
	if p.pcChan == nil {
		return p.ch.PublishWithContext(ctx, "", p.streamName, false, false, pub)
	}

	// On publish error, return the error without queueing a status:
	// streamPrepareAndSend already surfaces it, and a queued status
	// would sit in the 1-slot pcChan when this publisher is pooled.
	dc, err := p.ch.PublishWithDeferredConfirmWithContext(ctx, "", p.streamName, false, false, pub)
	if err != nil {
		return err
	}
	confirmed, err := dc.WaitContext(ctx)
	if err != nil {
		return err
	}
	if !confirmed {
		return errors.New("message nacked by broker")
	}
	p.pcChan <- lavinStreamStatus{confirmed: true, publishingID: msg.PublishID, msg: toStreamMessage(msg)}
	return nil
}

func (p *lavinStreamPublisher) GetPCChannel() chan streamMessageResponseShim {
	return p.pcChan
}

func (p *lavinStreamPublisher) GetStreamName() string {
	return p.streamName
}

func (p *lavinStreamPublisher) GetPublisherName() string {
	return p.publisherName
}

func (p *lavinStreamPublisher) Close() error {
	return p.ch.Close()
}

func (s lavinStreamStatus) IsConfirmed() bool {
	return s.confirmed
}

func (s lavinStreamStatus) GetPublishingId() int64 {
	return s.publishingID
}

func (s lavinStreamStatus) GetError() error {
	return s.err
}

func (s lavinStreamStatus) GetMessage() message.StreamMessage {
	return s.msg
}

func (c *lavinStreamConnection) NewConsumer(streamName string, consumerName string, offset string, prefetch int, handler stream.MessagesHandler, singleActive bool) (streamConsumerShim, error) {
	// LavinMQ stream queues have no single-active-consumer support; the
	// consumer name (group) still keys the stored offset.
	if singleActive {
		util.Logger.Warn(fmt.Sprintf("SingleActiveConsumer is not supported on LavinMQ stream queues: stream %s consumer %s gets competing consumers",
			streamName, consumerName))
	}

	lastOffset, err := lavinGetConsumerOffset(c, streamName, consumerName)
	switch {
	case err == nil:
	case errors.Is(err, errOffsetNotFound):
		lastOffset = -1
	default:
		// A failed read (closed connection, unconfirmed restore) must not
		// be mistaken for "never consumed": that would replay the stream
		// from the beginning for a continue consumer.
		return nil, err
	}
	args, err := lavinStreamConsumeArgs(offset, lastOffset)
	if err != nil {
		return nil, err
	}
	// The monotonic ack guard only orders acks within one live consumer.
	// A new subscription may deliberately rewind, so start it fresh: the
	// durable offset record is the source of truth at subscribe time.
	c.resetAckGuard(streamName, consumerName)

	ch, err := c.channel()
	if err != nil {
		return nil, err
	}
	// Without a QoS window the broker pushes the whole stream backlog into
	// amqp091-go's unbounded consumer buffer while the handler waits on the
	// arke latch.
	if err := ch.Qos(lavinPrefetch(prefetch), 0, false); err != nil {
		_ = ch.Close()
		return nil, err
	}
	msgs, err := ch.Consume(streamName, consumerName, false, false, false, false, args)
	if err != nil {
		_ = ch.Close()
		return nil, err
	}

	consumer := &lavinStreamConsumer{ch: ch, tag: consumerName, done: make(chan struct{})}
	go c.consumeLoop(msgs, handler, consumer)
	return consumer, nil
}

// lavinPrefetch clamps a source prefetch to the AMQP basic.qos range: at least
// 1 (0 means no window) and at most 65535 (the uint16 limit; values above it
// wrap or are rejected). RabbitMQ streams ignore prefetch, so without the
// clamp the same source would fail to subscribe only on LavinMQ.
func lavinPrefetch(prefetch int) int {
	if prefetch < 1 {
		return 1
	}
	if prefetch > math.MaxUint16 {
		return math.MaxUint16
	}
	return prefetch
}

func (c *lavinStreamConnection) consumeLoop(msgs <-chan amqp.Delivery, handler stream.MessagesHandler, consumer *lavinStreamConsumer) {
	defer consumer.markClosed()
	fake := newLavinStreamConsumer()
	ctx := stream.ConsumerContext{Consumer: fake}
	seenDedup := make(map[string]bool)
	var nextOffset int64

	for delivery := range msgs {
		offset, ok := deliveryStreamOffset(delivery)
		if !ok {
			offset = nextOffset
		}
		nextOffset = offset + 1

		props := make(map[string]any, len(delivery.Headers)+1)
		for name, value := range delivery.Headers {
			if name == lavinStreamOffsetArg {
				continue
			}
			props[name] = headerValueToString(value)
		}
		if !delivery.Timestamp.IsZero() {
			props[rabbitReceivedTimeHeaderName] = strconv.FormatInt(delivery.Timestamp.UnixMilli(), 10)
		}
		if dedupID, isDedup := props[lavinDedupHeaderName].(string); isDedup {
			delete(props, lavinDedupHeaderName)
			if seenDedup[dedupID] {
				_ = delivery.Ack(false)
				continue
			}
			if len(seenDedup) >= maxSeenDedupIDs {
				// shortcut: older ids are forgotten at the bound, so a
				// duplicate can slip through after a reset; bounded
				// memory wins over perfect dedup.
				seenDedup = make(map[string]bool)
			}
			seenDedup[dedupID] = true
		}

		setStreamConsumerOffset(fake, offset)
		msg := &streamamqp.Message{
			Data:                  [][]byte{delivery.Body},
			ApplicationProperties: props,
			Properties: &streamamqp.MessageProperties{
				ContentType:     delivery.ContentType,
				ContentEncoding: delivery.ContentEncoding,
			},
		}
		handler(ctx, msg)
		// The arke-level ack (which stores the offset) happens later via
		// streamSubscribe; acking the delivery here only clears it broker
		// side. Redelivery is driven by the stored offset on reconnect.
		_ = delivery.Ack(false)
	}
}

func (s *lavinStreamConsumer) Close() error {
	defer s.markClosed()
	_ = s.ch.Cancel(s.tag, false)
	return s.ch.Close()
}

// Closed is closed when the consume loop ends (broker connection or
// channel lost), so streamSubscribe can fail the subscription instead
// of blocking forever on a consumer that will never deliver again.
func (s *lavinStreamConsumer) Closed() <-chan struct{} {
	return s.done
}

func (s *lavinStreamConsumer) markClosed() {
	s.closeOnce.Do(func() {
		if s.done != nil {
			close(s.done)
		}
	})
}

// lavinStreamConsumeArgs maps an arke stream offset (0-based, RabbitMQ
// Streams numbering) to LavinMQ's x-stream-offset consume argument
// (1-based). shortcut: LavinMQ "last" starts at the last chunk, not the
// last message; upgrade if a test needs exact last-message semantics.
func lavinStreamConsumeArgs(offset string, lastOffset int64) (amqp.Table, error) {
	switch strings.ToLower(offset) {
	case streamOffsetFirst:
		return amqp.Table{lavinStreamOffsetArg: streamOffsetFirst}, nil
	case streamOffsetContinue:
		return amqp.Table{lavinStreamOffsetArg: lastOffset + 2}, nil
	case streamOffsetLast:
		return amqp.Table{lavinStreamOffsetArg: streamOffsetLast}, nil
	case streamOffsetNext, "":
		return amqp.Table{lavinStreamOffsetArg: streamOffsetNext}, nil
	}
	n, err := strconv.ParseInt(offset, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("invalid offset: %s", offset)
	}
	return amqp.Table{lavinStreamOffsetArg: n + 1}, nil
}

func deliveryStreamOffset(delivery amqp.Delivery) (int64, bool) {
	switch v := delivery.Headers[lavinStreamOffsetArg].(type) {
	case int64:
		return v - 1, true
	case int32:
		return int64(v) - 1, true
	case int:
		return int64(v) - 1, true
	case float64:
		return int64(v) - 1, true
	case string:
		n, err := strconv.ParseInt(v, 10, 64)
		return n - 1, err == nil
	}
	return 0, false
}

func headerValueToString(value any) string {
	switch v := value.(type) {
	case string:
		return v
	case []byte:
		return string(v)
	default:
		return fmt.Sprint(v)
	}
}

// newLavinStreamConsumer creates a stream.Consumer stand-in carrying
// per-message offsets for the shared stream handler. The stream client
// only constructs Consumer values attached to a live connection and
// keeps its fields unexported, so initialize what the getters touch.
func newLavinStreamConsumer() *stream.Consumer {
	consumer := &stream.Consumer{}
	field := reflect.ValueOf(consumer).Elem().FieldByName("mutex")
	if !field.IsValid() {
		panic("rabbitmq-stream-go-client Consumer.mutex not found: library layout changed, update the LavinMQ stream shim")
	}
	reflect.NewAt(field.Type(), unsafe.Pointer(field.UnsafeAddr())).Elem().Set(reflect.ValueOf(&sync.RWMutex{}))
	return consumer
}

// setStreamConsumerOffset sets the current offset on a stream.Consumer.
// The stream client exposes no setter, and its offset field is unexported,
// so poke it directly under the same mutex GetOffset locks; the write runs
// on the consume goroutine while arke reads GetOffset on ack goroutines.
func setStreamConsumerOffset(consumer *stream.Consumer, offset int64) {
	elem := reflect.ValueOf(consumer).Elem()
	field := elem.FieldByName("currentOffset")
	if !field.IsValid() {
		panic("rabbitmq-stream-go-client Consumer.currentOffset not found: library layout changed, update the LavinMQ stream shim")
	}
	if mutex := elem.FieldByName("mutex"); mutex.IsValid() {
		mv := reflect.NewAt(mutex.Type(), unsafe.Pointer(mutex.UnsafeAddr())).Elem()
		if !mv.IsNil() {
			mv.MethodByName("Lock").Call(nil)
			defer mv.MethodByName("Unlock").Call(nil)
		}
	}
	reflect.NewAt(field.Type(), unsafe.Pointer(field.UnsafeAddr())).Elem().SetInt(offset)
}

const lavinOffsetQueuePrefix = "arke.streamoffsets."

// lavinOffsetQueueArgs makes each offset queue hold exactly one message:
// publishing a new offset drop-head replaces the old one atomically, so
// a failed or interrupted store can never leave the record empty.
func lavinOffsetQueueArgs() amqp.Table {
	return amqp.Table{"x-max-length": 1, "x-overflow": "drop-head"}
}

func lavinOffsetQueueName(streamName string, consumerName string) string {
	sanitizedStream := sanitizeOffsetName(streamName)
	sanitizedConsumer := sanitizeOffsetName(consumerName)
	name := lavinOffsetQueuePrefix + sanitizedStream + "." + sanitizedConsumer
	if sanitizedStream != streamName || sanitizedConsumer != consumerName ||
		strings.Contains(streamName, ".") || strings.Contains(consumerName, ".") {
		// Sanitization is many-to-one ("a/b" and "a:b" both become
		// "a_b"), and joining with '.' is ambiguous when either side
		// contains one ("a.b"/"c" vs "a"/"b.c"); suffix a hash of the
		// originals so distinct streams or consumer groups never share
		// an offset record. Plain names keep their queue, so existing
		// records stay valid.
		sum := sha256.Sum256([]byte(streamName + "\x00" + consumerName))
		name += fmt.Sprintf("-%x", sum[:4])
	}
	if len(name) > 255 {
		sum := sha256.Sum256([]byte(streamName + "\x00" + consumerName))
		name = fmt.Sprintf("%s%x", lavinOffsetQueuePrefix, sum)
	}
	return name
}

func sanitizeOffsetName(name string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '.', r == '_', r == '-':
			return r
		default:
			return '_'
		}
	}, name)
}

func (c *lavinStreamConnection) offsetChannel() (*amqp.Channel, error) {
	c.offsetMu.Lock()
	defer c.offsetMu.Unlock()
	if c.offsetCh != nil && !c.offsetCh.IsClosed() {
		return c.offsetCh, nil
	}
	ch, err := c.channel()
	if err != nil {
		return nil, err
	}
	if err := ch.Confirm(false); err != nil {
		_ = ch.Close()
		return nil, err
	}
	c.offsetCh = ch
	return ch, nil
}

func (c *lavinStreamConnection) dropOffsetChannel() {
	c.offsetIOMu.Lock()
	defer c.offsetIOMu.Unlock()
	c.offsetMu.Lock()
	ch := c.offsetCh
	c.offsetCh = nil
	c.offsetMu.Unlock()
	if ch != nil {
		_ = ch.Close()
	}
}

func (c *lavinStreamConnection) declareOffsetQueue(ch *amqp.Channel, queue string) error {
	c.offsetMu.Lock()
	declared := c.offsetDeclared[queue]
	c.offsetMu.Unlock()
	if declared {
		return nil
	}
	if _, err := ch.QueueDeclare(queue, true, false, false, false, lavinOffsetQueueArgs()); err != nil {
		return err
	}
	c.offsetMu.Lock()
	if c.offsetDeclared == nil {
		c.offsetDeclared = make(map[string]bool)
	}
	c.offsetDeclared[queue] = true
	c.offsetMu.Unlock()
	return nil
}

func (c *lavinStreamConnection) StoreOffset(streamName string, consumerName string, offset int64) error {
	util.Logger.Tracef("StoreOffset (%s)(%s)(%d)", consumerName, streamName, offset)
	c.offsetIOMu.Lock()
	defer c.offsetIOMu.Unlock()
	queue := lavinOffsetQueueName(streamName, consumerName)
	// Publishing into this one-message queue while an abandoned get still holds
	// its record unacked lets drop-head keep the stale record. Refuse until
	// the abandoned channel closes and remember the newest refused offset: the
	// close goroutine stores it, so acks are not silently frozen.
	if c.offsetAbandonedQueue(queue) {
		c.deferOffsetStore(queue, streamName, offset)
		return offsetSettlingError(streamName, consumerName)
	}
	return c.storeOffsetLocked(queue, offset)
}

// storeOffsetLocked publishes the offset record. The caller holds offsetIOMu.
func (c *lavinStreamConnection) storeOffsetLocked(queue string, offset int64) error {
	// Acks are processed concurrently; a stale store must not overwrite a
	// newer offset. RabbitMQ Streams records offsets in arrival order. A
	// pending deferred offset at or below maxSeen is already covered, so drop
	// it: otherwise a later abandon could publish it over the newer record. A
	// pending offset above maxSeen has not been stored yet and must survive.
	c.offsetMu.Lock()
	maxSeen, seen := c.offsetMax[queue]
	pending, hasPending := c.offsetPending[queue]
	if seen && offset < maxSeen {
		if hasPending && pending.offset <= maxSeen {
			delete(c.offsetPending, queue)
		}
		c.offsetMu.Unlock()
		return nil
	}
	c.offsetMu.Unlock()
	ch, err := c.offsetChannel()
	if err != nil {
		return err
	}
	if err := c.declareOffsetQueue(ch, queue); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), lavinConfirmTimeout)
	defer cancel()
	dc, err := ch.PublishWithDeferredConfirmWithContext(ctx, "", queue, false, false,
		amqp.Publishing{Body: []byte(strconv.FormatInt(offset, 10)), DeliveryMode: amqp.Persistent})
	if err != nil {
		return err
	}
	confirmed, err := dc.WaitContext(ctx)
	if err != nil {
		return err
	}
	if !confirmed {
		return errors.New("offset store publish not confirmed")
	}
	c.recordStoredOffset(queue, offset)
	return nil
}

// recordStoredOffset records a confirmed store in the ack guard. A pending
// deferred offset above the stored one is kept: the higher ack has not reached
// the broker yet, and dropping it would replay that span on reconnect. The
// guard only ever rises, so a stale deferred store cannot lower it.
func (c *lavinStreamConnection) recordStoredOffset(queue string, offset int64) {
	c.offsetMu.Lock()
	defer c.offsetMu.Unlock()
	if c.offsetMax == nil {
		c.offsetMax = make(map[string]int64)
	}
	if maxSeen, seen := c.offsetMax[queue]; !seen || offset > maxSeen {
		c.offsetMax[queue] = offset
	}
	if pending, ok := c.offsetPending[queue]; !ok || c.offsetMax[queue] >= pending.offset {
		delete(c.offsetPending, queue)
	}
}

func (c *lavinStreamConnection) GetConsumerOffset(streamName string, consumerName string) (int64, error) {
	c.offsetIOMu.Lock()
	defer c.offsetIOMu.Unlock()
	queue := lavinOffsetQueueName(streamName, consumerName)
	// A timed-out get leaves this queue's record unacked until the abandoned
	// channel closes. Reading it now would report errOffsetNotFound, which
	// NewConsumer reads as "never consumed" and replays the whole stream
	// (on this connection; another instance sharing the group can still see
	// the unacked record as missing). Fail loudly instead.
	if c.offsetAbandonedQueue(queue) {
		return 0, offsetSettlingError(streamName, consumerName)
	}
	ch, err := c.offsetChannel()
	if err != nil {
		return 0, err
	}
	if err := c.declareOffsetQueue(ch, queue); err != nil {
		return 0, err
	}
	// Read without consuming: hold the delivery unacked, publish the same
	// value back (max-length 1 drop-head keeps exactly one copy), and ack
	// only once the replacement is confirmed. A failed restore therefore
	// leaves the durable record intact instead of silently emptying it.
	delivery, ok, err := c.getMessage(ch, queue)
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, errOffsetNotFound
	}
	offset, err := strconv.ParseInt(string(delivery.Body), 10, 64)
	if err != nil {
		_ = delivery.Ack(false) // discard the corrupt record
		return 0, errOffsetNotFound
	}
	ctx, cancel := context.WithTimeout(context.Background(), lavinConfirmTimeout)
	defer cancel()
	dc, err := ch.PublishWithDeferredConfirmWithContext(ctx, "", queue, false, false,
		amqp.Publishing{Body: delivery.Body, DeliveryMode: amqp.Persistent})
	if err != nil {
		_ = delivery.Reject(true)
		return 0, err
	}
	confirmed, err := dc.WaitContext(ctx)
	if err != nil {
		_ = delivery.Reject(true)
		return 0, err
	}
	if !confirmed {
		_ = delivery.Reject(true)
		return 0, errors.New("offset restore publish not confirmed")
	}
	_ = delivery.Ack(false)
	c.offsetMu.Lock()
	if c.offsetMax == nil {
		c.offsetMax = make(map[string]int64)
	}
	if maxSeen, ok := c.offsetMax[queue]; !ok || offset > maxSeen {
		c.offsetMax[queue] = offset
	}
	c.offsetMu.Unlock()
	return offset, nil
}

// getMessage bounds a basic.get, which amqp091-go offers only without a
// context. A get that has not answered within lavinConfirmTimeout leaves the
// channel wedged, so the offset channel is dropped and the pending RPC fails
// instead of stalling subscription setup and every concurrent offset store.
func (c *lavinStreamConnection) getMessage(ch *amqp.Channel, queue string) (amqp.Delivery, bool, error) {
	return getBounded(lavinOffsetReadTimeout,
		func() (amqp.Delivery, bool, error) { return lavinChannelGet(ch, queue) },
		func() { c.abandonOffsetChannel(ch, queue) })
}

func getBounded(timeout time.Duration, get func() (amqp.Delivery, bool, error), onTimeout func()) (amqp.Delivery, bool, error) {
	type getResult struct {
		delivery amqp.Delivery
		ok       bool
		err      error
	}
	// Buffered so the goroutine never leaks when the timer wins the race.
	resultCh := make(chan getResult, 1)
	go func() {
		d, ok, err := get()
		resultCh <- getResult{delivery: d, ok: ok, err: err}
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case r := <-resultCh:
		return r.delivery, r.ok, r.err
	case <-timer.C:
		onTimeout()
		return amqp.Delivery{}, false, errors.New("offset read timed out")
	}
}

// resetAckGuard drops the per-queue monotonic ack guard so a newly started
// consumer can store offsets below the previous consumer's high water mark.
func (c *lavinStreamConnection) resetAckGuard(streamName string, consumerName string) {
	c.offsetMu.Lock()
	delete(c.offsetMax, lavinOffsetQueueName(streamName, consumerName))
	c.offsetMu.Unlock()
}

// abandonOffsetChannel forgets the offset channel and closes it on its own
// goroutine, so a caller that is already giving up on this channel never
// blocks in the unbounded channel.close RPC. The caller holds offsetIOMu,
// so only offsetMu is taken here.
// shortcut: a broker that keeps heartbeating but never answers the get keeps
// the close goroutine parked and the queue's record unacked until the
// connection goes away; GetConsumerOffset refuses those queues until the
// close finishes. Upgrade if this needs a hard bound.
func (c *lavinStreamConnection) abandonOffsetChannel(ch *amqp.Channel, queue string) {
	c.armAbandonedQueue(ch, queue)
	go func() {
		_ = lavinChannelClose(ch)
		c.settleAbandonedQueue(queue, nil)
	}()
}

// armAbandonedQueue marks the queue as settling and forgets the offset channel.
// The caller holds offsetIOMu, so only offsetMu is taken here.
func (c *lavinStreamConnection) armAbandonedQueue(ch *amqp.Channel, queue string) {
	c.offsetMu.Lock()
	if c.offsetCh == ch {
		c.offsetCh = nil
	}
	if c.offsetAbandoned == nil {
		c.offsetAbandoned = make(map[string]bool)
	}
	c.offsetAbandoned[queue] = true
	c.offsetMu.Unlock()
}

// settleAbandonedQueue clears the abandoned flag and stores the deferred offset
// in one offsetIOMu critical section: released separately, a fresh reader could
// restore the stale record before the newer offset lands, and the ack guard
// would then drop that consumer's lower acks. store defaults to
// storeOffsetLocked; tests swap it to observe the attempt under the same lock.
func (c *lavinStreamConnection) settleAbandonedQueue(queue string, store func(queue string, offset int64) error) {
	c.offsetIOMu.Lock()
	defer c.offsetIOMu.Unlock()
	c.offsetMu.Lock()
	delete(c.offsetAbandoned, queue)
	pending, hasPending := c.offsetPending[queue]
	c.offsetMu.Unlock()
	// Store the newest ack offset that was refused while the queue was
	// settling; otherwise the durable offset stays behind and every reconnect
	// replays that span.
	if !hasPending {
		return
	}
	if store == nil {
		store = c.storeOffsetLocked
	}
	if err := store(queue, pending.offset); err != nil {
		// Keep the pending entry and retry a bounded number of times: a
		// transient failure must not leave the durable record behind for the
		// rest of the connection's life. The ack guard stops an older value
		// from regressing the record.
		util.Logger.Warn(fmt.Sprintf("Failed to store deferred offset for %s : %v", pending.streamName, err))
		go c.retryDeferredStore(queue, store)
		return
	}
	c.recordStoredOffset(queue, pending.offset)
}

// Bounded retry of a failed deferred offset store; vars so tests run fast.
var (
	lavinDeferredRetryAttempts = 3
	lavinDeferredRetryDelay    = 200 * time.Millisecond
)

// retryDeferredStore re-attempts a deferred offset store a bounded number of
// times, so a transient failure does not lose the acked span on this
// connection.
func (c *lavinStreamConnection) retryDeferredStore(queue string, store func(queue string, offset int64) error) {
	var streamName string
	for range lavinDeferredRetryAttempts {
		if c.isShutdown() {
			return
		}
		time.Sleep(lavinDeferredRetryDelay)
		if c.isShutdown() {
			return
		}
		c.offsetIOMu.Lock()
		c.offsetMu.Lock()
		pending, ok := c.offsetPending[queue]
		c.offsetMu.Unlock()
		// A re-armed queue has an unacked record again, so publishing now
		// could lose to drop-head. Leave the pending entry for its settle.
		if !ok || c.offsetAbandonedQueue(queue) {
			c.offsetIOMu.Unlock()
			return
		}
		streamName = pending.streamName
		err := store(queue, pending.offset)
		if err == nil {
			c.recordStoredOffset(queue, pending.offset)
		}
		c.offsetIOMu.Unlock()
		if err == nil {
			return
		}
	}
	util.Logger.Warn(fmt.Sprintf("Could not store the deferred offset for stream %s after %d attempts", streamName, lavinDeferredRetryAttempts))
}

// deferOffsetStore remembers the newest ack offset refused for an abandoned
// queue. The caller holds offsetIOMu, so only offsetMu is taken here.
func (c *lavinStreamConnection) deferOffsetStore(queue string, streamName string, offset int64) {
	c.offsetMu.Lock()
	defer c.offsetMu.Unlock()
	if c.offsetPending == nil {
		c.offsetPending = make(map[string]lavinPendingOffset)
	}
	if pending, ok := c.offsetPending[queue]; ok && pending.offset > offset {
		return
	}
	c.offsetPending[queue] = lavinPendingOffset{streamName: streamName, offset: offset}
}

func (c *lavinStreamConnection) offsetAbandonedQueue(queue string) bool {
	c.offsetMu.Lock()
	defer c.offsetMu.Unlock()
	return c.offsetAbandoned[queue]
}

// offsetSettlingError is client-facing: it names the stream and consumer group
// and says a retry is enough, instead of leaking the internal queue name.
func offsetSettlingError(streamName string, consumerName string) error {
	return offsetSettlingErr{streamName: streamName, consumerName: consumerName}
}

type offsetSettlingErr struct {
	streamName   string
	consumerName string
}

func (e offsetSettlingErr) Error() string {
	return fmt.Sprintf("offset for stream %s consumer group %s is still settling after a timed-out read, please retry",
		e.streamName, e.consumerName)
}

func (e offsetSettlingErr) Is(target error) bool {
	return target == errOffsetSettling
}

func (c *lavinStreamConnection) GetStreamOffset(streamName string) (int64, error) {
	util.Logger.Debugf("GetStreamOffset (%s)", streamName)
	ch, err := c.channel()
	if err != nil {
		return 0, err
	}
	defer func() { _ = ch.Close() }()

	q, err := ch.QueueDeclarePassive(streamName, false, false, false, false, nil)
	if err != nil {
		return 0, err
	}
	// shortcut: message count only equals the last offset while nothing
	// has been dropped from the head by retention; upgrade if needed.
	if q.Messages == 0 {
		return 0, errOffsetNotFound
	}
	return int64(q.Messages) - 1, nil
}
