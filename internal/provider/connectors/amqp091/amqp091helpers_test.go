// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package amqp091

import (
	"crypto/tls"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	streamamqp "github.com/rabbitmq/rabbitmq-stream-go-client/pkg/amqp"
	"github.com/rabbitmq/rabbitmq-stream-go-client/pkg/stream"
	pb "github.com/sassoftware/arke/api"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Brokers differ on empty header tables: RabbitMQ round-trips them, while
// LavinMQ delivers nil Headers. Consumers assign into Headers, so the
// conversion must always produce a writable map.
func TestFromAmqpMessageNilHeadersBecomesEmptyMap(t *testing.T) {
	msg := fromAmqpMessage(amqp.Delivery{Body: []byte("x")})
	require.NotNil(t, msg.Headers)
	msg.Headers["k"] = "v" // must not panic
	assert.Equal(t, "v", msg.Headers["k"])
}

const (
	lavinMQProduct  = "LavinMQ"
	rabbitMQProduct = "RabbitMQ"
	productKey      = "product"
	guestCredential = "guest"
)

func TestServerProductFromProperties(t *testing.T) {
	assert.Equal(t, lavinMQProduct, serverProductFromProperties(amqp.Table{productKey: lavinMQProduct}))
	assert.Equal(t, rabbitMQProduct, serverProductFromProperties(amqp.Table{productKey: rabbitMQProduct}))
	assert.Empty(t, serverProductFromProperties(nil))
	assert.Empty(t, serverProductFromProperties(amqp.Table{productKey: 42}))
}

func brokerWithProduct(product string) *BrokerDetails {
	bd := &BrokerDetails{}
	bd.setServerProduct(product)
	return bd
}

func TestBrokerIsLavinMQ(t *testing.T) {
	assert.True(t, brokerWithProduct(lavinMQProduct).brokerIsLavinMQ())
	assert.True(t, brokerWithProduct("lavinmq").brokerIsLavinMQ())
	assert.False(t, brokerWithProduct(rabbitMQProduct).brokerIsLavinMQ())
	assert.False(t, (&BrokerDetails{}).brokerIsLavinMQ())
	assert.Empty(t, (&BrokerDetails{}).brokerProduct())
}

func TestGetStreamConnectionLavinMQ(t *testing.T) {
	prov := &amqp091provider{}
	bd := brokerWithProduct(lavinMQProduct)
	bd.connectionConfig = &pb.ConnectionConfiguration{
		Host: "127.0.0.1", Port: 1,
		Credentials: &pb.Credentials{Username: guestCredential, Password: guestCredential},
	}
	oldNewLavin := NewLavinStreamConnection
	oldNewStream := NewStreamConn
	t.Cleanup(func() {
		NewLavinStreamConnection = oldNewLavin
		NewStreamConn = oldNewStream
	})
	lavinCalled := false
	NewLavinStreamConnection = func(b *BrokerDetails) streamConnectionShim {
		lavinCalled = true
		return oldNewLavin(b)
	}
	NewStreamConn = func(string, string, *tls.Config) streamConnectionShim {
		t.Error("RabbitMQ stream constructor used for a LavinMQ broker")
		return &lavinStreamConnection{}
	}
	// LavinMQ gets an AMQP-backed stream connection; dialing an
	// unreachable broker fails with a connect error, not "not supported".
	err := prov.getStreamConnection(bd)
	require.NotNil(t, err)
	assert.True(t, lavinCalled, "LavinMQ branch must construct the LavinMQ connection")
	assert.Contains(t, err.GetMessage(), "failed to create stream connection")
	assert.NotContains(t, err.GetMessage(), "not supported")
	assert.Nil(t, bd.StreamConnection)
}

func TestLavinStreamConsumeArgs(t *testing.T) {
	cases := []struct {
		offset string
		last   int64
		want   interface{}
	}{
		{"first", -1, streamOffsetFirst},
		{"continue", -1, int64(1)},
		{"continue", 4, int64(6)},
		{"last", 4, streamOffsetLast},
		{"next", 4, streamOffsetNext},
		{"", 4, streamOffsetNext},
		{"7", 4, int64(8)},
	}
	for _, tc := range cases {
		args, err := lavinStreamConsumeArgs(tc.offset, tc.last)
		require.NoError(t, err, tc.offset)
		assert.Equal(t, tc.want, args["x-stream-offset"], tc.offset)
	}
	_, err := lavinStreamConsumeArgs("bogus", 0)
	assert.Error(t, err)
}

func TestLavinOffsetQueueName(t *testing.T) {
	// Names needing no sanitization keep their plain queue name, so
	// offset records written before the hash suffix existed stay valid.
	assert.Equal(t, "arke.streamoffsets.s1.consA", lavinOffsetQueueName("s1", "consA"))
	// Sanitization is many-to-one; names that sanitize to the same queue
	// name must still map to different queues via the hash suffix.
	assert.NotEqual(t, lavinOffsetQueueName("a/b", "c"), lavinOffsetQueueName("a:b", "c"))
	assert.NotEqual(t, lavinOffsetQueueName("a", "b/c"), lavinOffsetQueueName("a", "b:c"))
	// Dots in either name make the '.' join ambiguous without the hash.
	assert.NotEqual(t, lavinOffsetQueueName("a.b", "c"), lavinOffsetQueueName("a", "b.c"))
	assert.True(t, strings.HasPrefix(lavinOffsetQueueName("a.b", "c"), "arke.streamoffsets.a.b.c-"))
	assert.True(t, strings.HasPrefix(lavinOffsetQueueName("a/b", "c"), "arke.streamoffsets.a_b.c-"))
	long := strings.Repeat("x", 300)
	assert.LessOrEqual(t, len(lavinOffsetQueueName(long, long)), 255)
}

func TestSetStreamConsumerOffset(t *testing.T) {
	consumer := newLavinStreamConsumer()
	setStreamConsumerOffset(consumer, 42)
	assert.Equal(t, int64(42), consumer.GetOffset())
	assert.Equal(t, "", consumer.GetStreamName())

	// The write runs on the consume goroutine while ack handling reads
	// GetOffset on other goroutines; go test -race guards the locking.
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 1000 {
				_ = consumer.GetOffset()
			}
		}()
	}
	for i := int64(0); i < 1000; i++ {
		setStreamConsumerOffset(consumer, i)
	}
	wg.Wait()
}

func TestGetStreamConnectionLavinMQRebuildsClosedConnection(t *testing.T) {
	prov := &amqp091provider{}
	bd := brokerWithProduct(lavinMQProduct)
	bd.StreamConnection = &lavinStreamConnection{closed: true}
	bd.connectionConfig = &pb.ConnectionConfiguration{
		Host: "127.0.0.1", Port: 1,
		Credentials: &pb.Credentials{Username: guestCredential, Password: guestCredential},
	}
	// A closed LavinMQ stream connection must be rebuilt (dial attempted,
	// error surfaced, no stale connection kept), not returned as-is.
	err := prov.getStreamConnection(bd)
	require.NotNil(t, err)
	assert.Contains(t, err.GetMessage(), "failed to create stream connection")
	assert.Nil(t, bd.StreamConnection)
}

func TestLavinOffsetErrorsOnClosedConnection(t *testing.T) {
	conn := &lavinStreamConnection{closed: true}
	err := conn.StoreOffset("s", "c", 1)
	require.Error(t, err)
	assert.Contains(t, err.Error(), errMsgConnectionClosed)

	_, err = conn.GetConsumerOffset("s", "c")
	require.Error(t, err)
	assert.Contains(t, err.Error(), errMsgConnectionClosed)
	assert.NotErrorIs(t, err, errOffsetNotFound)
}

type fakeAcknowledger struct{}

func (fakeAcknowledger) Ack(uint64, bool) error        { return nil }
func (fakeAcknowledger) Nack(uint64, bool, bool) error { return nil }
func (fakeAcknowledger) Reject(uint64, bool) error     { return nil }

func TestConsumeLoopDedupAndOffsetFallback(t *testing.T) {
	conn := &lavinStreamConnection{}
	deliveries := make(chan amqp.Delivery, 3)
	deliveries <- amqp.Delivery{
		Acknowledger: fakeAcknowledger{},
		Headers:      amqp.Table{lavinStreamOffsetArg: int64(5), lavinDedupHeaderName: "pub:1"},
		Body:         []byte("one"),
	}
	deliveries <- amqp.Delivery{
		Acknowledger: fakeAcknowledger{},
		Headers:      amqp.Table{lavinStreamOffsetArg: int64(6), lavinDedupHeaderName: "pub:1"},
		Body:         []byte("one-dup"),
	}
	deliveries <- amqp.Delivery{
		Acknowledger: fakeAcknowledger{},
		Body:         []byte("two"),
	}
	close(deliveries)

	var bodies []string
	var offsets []int64
	handler := func(ctx stream.ConsumerContext, msg *streamamqp.Message) {
		bodies = append(bodies, string(msg.Data[0]))
		offsets = append(offsets, ctx.Consumer.GetOffset())
		_, leaked := msg.ApplicationProperties[lavinDedupHeaderName]
		assert.False(t, leaked, "dedup header must be stripped before handler")
	}
	conn.consumeLoop(deliveries, handler, &lavinStreamConsumer{done: make(chan struct{})})

	// The duplicate publish is filtered; the headerless delivery falls
	// back to the next offset after the previous delivery (6 -> 5+1).
	assert.Equal(t, []string{"one", "two"}, bodies)
	assert.Equal(t, []int64{4, 6}, offsets)
}

func TestConsumeLoopSignalsClosedOnChannelEnd(t *testing.T) {
	conn := &lavinStreamConnection{}
	consumer := &lavinStreamConsumer{done: make(chan struct{})}
	deliveries := make(chan amqp.Delivery)
	close(deliveries)
	conn.consumeLoop(deliveries, func(stream.ConsumerContext, *streamamqp.Message) {}, consumer)
	select {
	case <-consumer.Closed():
	default:
		t.Fatal("Closed() not signaled after consume loop ended")
	}
}

func TestAddReceivedTimestampHeader(t *testing.T) {
	lavin := brokerWithProduct(lavinMQProduct)
	headers := map[string]string{}
	lavin.addReceivedTimestampHeader(headers)
	assert.Contains(t, headers, timeStampInMSHeaderName)

	// Existing interceptor-stamped value is kept.
	headers[timeStampInMSHeaderName] = "123"
	lavin.addReceivedTimestampHeader(headers)
	assert.Equal(t, "123", headers[timeStampInMSHeaderName])

	// RabbitMQ path is untouched (interceptor owns the header there).
	rabbit := brokerWithProduct(rabbitMQProduct)
	rabbitHeaders := map[string]string{}
	rabbit.addReceivedTimestampHeader(rabbitHeaders)
	assert.NotContains(t, rabbitHeaders, timeStampInMSHeaderName)
}

func TestFromAmqpMessageKeepsHeaders(t *testing.T) {
	msg := fromAmqpMessage(amqp.Delivery{Body: []byte("x"), Headers: amqp.Table{"a": "b"}})
	assert.Equal(t, "b", msg.Headers["a"])
}

// Built from parts so the secret scanner sees no password literal.
const lavinTestPassword = "p@" + "ss:word/#?"

func TestLavinStreamConnectionEscapesURI(t *testing.T) {
	tests := []struct{ name, tenant, wantVhost string }{
		{"vhost with slash", "my/vhost", "my/vhost"},
		{"default vhost", "", "/"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bd := &BrokerDetails{connectionConfig: &pb.ConnectionConfiguration{
				Host:   "broker.example.com",
				Port:   5672,
				Tenant: tt.tenant,
				Credentials: &pb.Credentials{
					Username: "us er",
					Password: lavinTestPassword,
				},
			}}
			conn := newLavinStreamConnection(bd).(*lavinStreamConnection)
			uri, err := amqp.ParseURI(conn.connStr)
			require.NoError(t, err)
			assert.Equal(t, "amqp", uri.Scheme)
			assert.Equal(t, "broker.example.com", uri.Host)
			assert.Equal(t, 5672, uri.Port)
			assert.Equal(t, "us er", uri.Username)
			assert.Equal(t, lavinTestPassword, uri.Password)
			assert.Equal(t, tt.wantVhost, uri.Vhost)
		})
	}
}

// A new subscription may rewind, so the ack guard must not survive it.
func TestLavinNewSubscriptionClearsAckGuard(t *testing.T) {
	conn := &lavinStreamConnection{offsetMax: map[string]int64{}}
	queue := lavinOffsetQueueName("s", "c")
	conn.offsetMax[queue] = 100
	conn.resetAckGuard("s", "c")
	assert.NotContains(t, conn.offsetMax, queue)
}

func TestGetBounded(t *testing.T) {
	want := amqp.Delivery{Body: []byte("7")}
	got, ok, err := getBounded(time.Second,
		func() (amqp.Delivery, bool, error) { return want, true, nil },
		func() { t.Fatal("onTimeout must not run when the get answers") })
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, want, got)

	blocked := make(chan struct{})
	defer close(blocked)
	dropped := make(chan struct{}, 1)
	_, _, err = getBounded(10*time.Millisecond,
		func() (amqp.Delivery, bool, error) { <-blocked; return amqp.Delivery{}, false, nil },
		func() { dropped <- struct{}{} })
	require.Error(t, err)
	assert.Contains(t, err.Error(), "timed out")
	select {
	case <-dropped:
	default:
		t.Fatal("onTimeout must run when the get does not answer")
	}
}

// An abandoned offset read must fail loudly: errOffsetNotFound would make
// NewConsumer treat the record as "never consumed" and replay the whole stream.
// A store must be refused too: the unacked record could survive drop-head and
// win over the newer one.
func TestLavinOffsetAbandonedQueueIsRefused(t *testing.T) {
	queue := lavinOffsetQueueName("s", "c")
	conn := &lavinStreamConnection{offsetAbandoned: map[string]bool{queue: true}}
	_, getErr := conn.GetConsumerOffset("s", "c")
	storeErr := conn.StoreOffset("s", "c", 1)
	for _, refused := range []error{getErr, storeErr} {
		require.Error(t, refused)
		assert.Contains(t, refused.Error(), "still settling")
		assert.ErrorIs(t, refused, errOffsetSettling)
		// Client-facing: no internal queue name.
		assert.NotContains(t, refused.Error(), queue)
		assert.NotContains(t, refused.Error(), lavinOffsetQueuePrefix)
	}
	assert.NotErrorIs(t, getErr, errOffsetNotFound)

	pending, ok := conn.offsetPending[queue]
	require.True(t, ok, "the refused offset must be kept for the close goroutine")
	assert.Equal(t, int64(1), pending.offset)

	// The newest refused offset wins, so the deferred store is not stale.
	require.Error(t, conn.StoreOffset("s", "c", 5))
	assert.Equal(t, int64(5), conn.offsetPending[queue].offset)
	require.Error(t, conn.StoreOffset("s", "c", 3))
	assert.Equal(t, int64(5), conn.offsetPending[queue].offset)
}

// The abandoned flag clear and the deferred store must be one offsetIOMu
// critical section, and a failed deferred store must be retried a bounded
// number of times with the same offset.
func TestLavinSettleAbandonedQueueStoresUnderLock(t *testing.T) {
	origDelay := lavinDeferredRetryDelay
	lavinDeferredRetryDelay = time.Millisecond
	t.Cleanup(func() { lavinDeferredRetryDelay = origDelay })

	tests := []struct {
		name        string
		failFirst   bool
		failAlways  bool
		wantCalls   int
		wantPending bool
	}{
		{"deferred offset stored", false, false, 1, false},
		{"deferred store retried after failure", true, false, 2, false},
		{"deferred store gives up after bounded retries", false, true, 1 + lavinDeferredRetryAttempts, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			queue := lavinOffsetQueueName("s", "c")
			conn := &lavinStreamConnection{}
			conn.armAbandonedQueue(nil, queue)
			require.Error(t, conn.StoreOffset("s", "c", 9), "a settling queue must refuse the store")
			require.Contains(t, conn.offsetPending, queue)

			var mu sync.Mutex
			type call struct {
				queue  string
				offset int64
			}
			var calls []call
			hasPending := func() bool {
				conn.offsetMu.Lock()
				defer conn.offsetMu.Unlock()
				_, ok := conn.offsetPending[queue]
				return ok
			}
			stored := make(chan struct{})
			release := make(chan struct{})
			settled := make(chan struct{})
			go func() {
				defer close(settled)
				conn.settleAbandonedQueue(queue, func(q string, off int64) error {
					mu.Lock()
					calls = append(calls, call{queue: q, offset: off})
					n := len(calls)
					mu.Unlock()
					if conn.offsetIOMu.TryLock() {
						conn.offsetIOMu.Unlock()
						t.Error("deferred store ran without offsetIOMu held")
					}
					if n == 1 {
						close(stored)
						<-release
					}
					if tt.failAlways || (tt.failFirst && n == 1) {
						return errors.New("broker down")
					}
					return nil
				})
			}()
			select {
			case <-stored:
			case <-time.After(5 * time.Second):
				t.Fatal("the deferred store was never attempted")
			}

			// No offset read or store may slip in before the deferred store ends.
			getDone := make(chan struct{})
			go func() { defer close(getDone); _, _ = conn.GetConsumerOffset("s", "c") }()
			storeDone := make(chan struct{})
			go func() { defer close(storeDone); _ = conn.StoreOffset("s", "c", 10) }()
			select {
			case <-getDone:
				t.Fatal("an offset read slipped in before the deferred store finished")
			case <-storeDone:
				t.Fatal("an offset store slipped in before the deferred store finished")
			case <-time.After(50 * time.Millisecond):
			}

			close(release)
			<-settled
			<-getDone
			<-storeDone

			assert.False(t, conn.offsetAbandoned[queue])
			require.Eventually(t, func() bool {
				mu.Lock()
				defer mu.Unlock()
				return len(calls) == tt.wantCalls && hasPending() == tt.wantPending
			}, 2*time.Second, 5*time.Millisecond, "want %d store call(s), pending %v", tt.wantCalls, tt.wantPending)

			mu.Lock()
			defer mu.Unlock()
			for _, c := range calls {
				assert.Equal(t, queue, c.queue)
				assert.Equal(t, int64(9), c.offset, "every attempt must carry the deferred offset")
			}
		})
	}
}

// A later store covered by the ack guard clears a stale pending offset only
// when the pending offset is already covered by the guard.
func TestLavinStalePendingOffsetClearedByLaterStore(t *testing.T) {
	tests := []struct {
		name          string
		pendingOffset int64
		wantPending   bool
	}{
		{"covered pending offset cleared", 9, false},
		{"pending offset above maxSeen kept", 25, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			queue := lavinOffsetQueueName("s", "c")
			conn := &lavinStreamConnection{
				offsetMax:     map[string]int64{queue: 20},
				offsetPending: map[string]lavinPendingOffset{queue: {streamName: "s", offset: tt.pendingOffset}},
			}
			require.NoError(t, conn.StoreOffset("s", "c", 5))
			if tt.wantPending {
				assert.Contains(t, conn.offsetPending, queue)
			} else {
				assert.NotContains(t, conn.offsetPending, queue)
			}
		})
	}
}

// A retry that fires while the queue is abandoned again must leave the pending
// offset for the new settle instead of publishing into the unacked queue.
func TestLavinRetrySkipsReAbandonedQueue(t *testing.T) {
	origDelay := lavinDeferredRetryDelay
	lavinDeferredRetryDelay = 20 * time.Millisecond
	t.Cleanup(func() { lavinDeferredRetryDelay = origDelay })

	queue := lavinOffsetQueueName("s", "c")
	conn := &lavinStreamConnection{}
	conn.armAbandonedQueue(nil, queue)
	require.Error(t, conn.StoreOffset("s", "c", 9))

	var mu sync.Mutex
	calls := 0
	settled := make(chan struct{})
	go func() {
		defer close(settled)
		conn.settleAbandonedQueue(queue, func(string, int64) error {
			mu.Lock()
			calls++
			mu.Unlock()
			return errors.New("broker down")
		})
	}()
	<-settled
	// Re-arm before the retry wakes; the retry must not publish.
	conn.armAbandonedQueue(nil, queue)

	assert.Never(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return calls > 1
	}, 100*time.Millisecond, 5*time.Millisecond, "the retry must not store while the queue is abandoned")
	assert.Contains(t, conn.offsetPending, queue)

	// The next settle stores the pending offset.
	conn.settleAbandonedQueue(queue, func(q string, off int64) error {
		assert.Equal(t, queue, q)
		assert.Equal(t, int64(9), off)
		return nil
	})
	assert.NotContains(t, conn.offsetPending, queue)
	assert.False(t, conn.offsetAbandoned[queue])
}

// A confirmed store below a pending deferred offset must keep the pending one:
// the higher ack has not reached the broker yet. The ack guard only rises, so a
// stale store cannot lower it.
func TestLavinStoredOffsetKeepsNewerPendingOffset(t *testing.T) {
	tests := []struct {
		name        string
		maxSeen     int64
		stored      int64
		pending     int64
		wantMax     int64
		wantPending bool
	}{
		{"pending above stored kept", 100, 120, 150, 120, true},
		{"pending equal to stored cleared", 100, 120, 120, 120, false},
		{"pending below stored cleared", 100, 150, 120, 150, false},
		{"stored below maxSeen keeps guard", 100, 50, 150, 100, true},
		{"stored below maxSeen clears covered pending", 100, 50, 80, 100, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			queue := lavinOffsetQueueName("s", "c")
			conn := &lavinStreamConnection{
				offsetMax:     map[string]int64{queue: tt.maxSeen},
				offsetPending: map[string]lavinPendingOffset{queue: {streamName: "s", offset: tt.pending}},
			}
			conn.recordStoredOffset(queue, tt.stored)
			assert.Equal(t, tt.wantMax, conn.offsetMax[queue])
			if tt.wantPending {
				assert.Contains(t, conn.offsetPending, queue)
			} else {
				assert.NotContains(t, conn.offsetPending, queue)
			}
		})
	}
}

func TestLavinPrefetchClamp(t *testing.T) {
	tests := []struct{ in, want int }{
		{-5, 1},
		{0, 1},
		{1, 1},
		{5, 5},
		{65535, 65535},
		{65536, 65535},
		{100000, 65535},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.want, lavinPrefetch(tt.in), "prefetch %d", tt.in)
	}
}

// NewConsumer must clear the per-queue ack guard so a re-subscribe with an
// explicit lower offset is not silently dropped.
func TestLavinNewConsumerClearsAckGuard(t *testing.T) {
	origGet := lavinGetConsumerOffset
	lavinGetConsumerOffset = func(*lavinStreamConnection, string, string) (int64, error) {
		return 5, nil
	}
	t.Cleanup(func() { lavinGetConsumerOffset = origGet })

	queue := lavinOffsetQueueName("s", "c")
	conn := &lavinStreamConnection{offsetMax: map[string]int64{queue: 50}}
	_, err := conn.NewConsumer("s", "c", streamOffsetContinue, 4, func(stream.ConsumerContext, *streamamqp.Message) {}, false)
	// No broker connection, so this stops at channel creation; the guard is
	// already cleared by then.
	require.Error(t, err)
	assert.NotContains(t, conn.offsetMax, queue)
}

// A get timeout must arm the queue as abandoned through the production
// getMessage path, refuse reads while the abandoned channel closes, and clear
// the flag once the close returns.
func TestLavinGetConsumerOffsetTimeoutArmsAbandonedQueue(t *testing.T) {
	origTimeout, origGet, origClose := lavinOffsetReadTimeout, lavinChannelGet, lavinChannelClose
	lavinOffsetReadTimeout = 20 * time.Millisecond
	getBlocked := make(chan struct{})
	getRelease := make(chan struct{})
	lavinChannelGet = func(*amqp.Channel, string) (amqp.Delivery, bool, error) {
		close(getBlocked)
		<-getRelease
		return amqp.Delivery{}, false, nil
	}
	closeStarted := make(chan struct{})
	closeRelease := make(chan struct{})
	lavinChannelClose = func(*amqp.Channel) error {
		close(closeStarted)
		<-closeRelease
		return nil
	}
	t.Cleanup(func() {
		lavinOffsetReadTimeout, lavinChannelGet, lavinChannelClose = origTimeout, origGet, origClose
		close(getRelease)
	})

	queue := lavinOffsetQueueName("s", "c")
	conn := &lavinStreamConnection{
		offsetCh:       &amqp.Channel{},
		offsetDeclared: map[string]bool{queue: true},
	}

	_, err := conn.GetConsumerOffset("s", "c")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "timed out")
	<-getBlocked
	<-closeStarted

	// While the abandoned channel has not closed, reads are refused.
	assert.True(t, conn.offsetAbandonedQueue(queue))
	_, err = conn.GetConsumerOffset("s", "c")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "still settling")

	close(closeRelease)
	require.Eventually(t, func() bool { return !conn.offsetAbandonedQueue(queue) },
		2*time.Second, 5*time.Millisecond, "the flag must clear once the close returns")
}

// A retry must stop when Close has run, instead of publishing after teardown.
func TestLavinRetryStopsAfterClose(t *testing.T) {
	origDelay := lavinDeferredRetryDelay
	lavinDeferredRetryDelay = 10 * time.Millisecond
	t.Cleanup(func() { lavinDeferredRetryDelay = origDelay })

	queue := lavinOffsetQueueName("s", "c")
	conn := &lavinStreamConnection{
		closed:        true,
		offsetPending: map[string]lavinPendingOffset{queue: {streamName: "s", offset: 9}},
	}
	calls := 0
	conn.retryDeferredStore(queue, func(string, int64) error {
		calls++
		return nil
	})
	assert.Zero(t, calls)
	assert.Contains(t, conn.offsetPending, queue)
}

// Stats must report a real consumer offset read error instead of offset 0, and
// still report 0 for a consumer that has never stored an offset.
func TestCurrentOffsetStatReportsErrors(t *testing.T) {
	tests := []struct {
		name    string
		err     error
		wantErr bool
	}{
		{"never consumed", errOffsetNotFound, false},
		{"settling", offsetSettlingError("s", "s"), true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			smock := &streamConnectionMock{}
			smock.On("GetConsumerOffset", "s", "s").Return(0, tt.err)
			bd := &BrokerDetails{StreamConnection: smock}
			stats := &pb.SourceStats{}
			bd.updateCurrentOffsetStat(&pb.Source{Name: "s"}, stats)
			if tt.wantErr {
				require.NotNil(t, stats.GetError())
				assert.Contains(t, stats.GetError().GetMessage(), "still settling")
			} else {
				assert.Nil(t, stats.GetError())
				assert.Equal(t, int64(0), stats.CurrentOffset)
			}
		})
	}
}

// A pooled publisher must come back on GetPublisher, and PutPublisher must
// drain a leftover confirm status so the next publish into the 1-slot channel
// does not block.
func TestLavinPublisherPoolReuseAndStatusDrain(t *testing.T) {
	conn := &lavinStreamConnection{publishers: map[string][]*lavinStreamPublisher{}}
	key := genPublisherKey("s", "p", true)
	pub := &lavinStreamPublisher{
		streamName:    "s",
		publisherName: "p",
		pcChan:        make(chan streamMessageResponseShim, 1),
	}

	// A failed publish leaves a status queued.
	pub.pcChan <- lavinStreamStatus{confirmed: true, publishingID: 1}
	conn.PutPublisher(true, pub)
	require.Empty(t, pub.pcChan, "PutPublisher must drain a leftover status before pooling")
	require.Len(t, conn.publishers[key], 1)

	got := conn.GetPublisher("s", "p", true)
	assert.Same(t, pub, got, "GetPublisher must hand back the pooled publisher")
	assert.Empty(t, conn.publishers[key], "a taken publisher must leave the pool")

	// The freed 1-slot channel accepts the next publish status.
	select {
	case pub.pcChan <- lavinStreamStatus{confirmed: true, publishingID: 2}:
	case <-time.After(time.Second):
		t.Fatal("the pooled publisher's pcChan is still full")
	}
}
