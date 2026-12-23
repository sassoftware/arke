// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package amqp10

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"testing"
	"time"

	goamqp "github.com/Azure/go-amqp"
	ramqp "github.com/rabbitmq/rabbitmq-amqp-go-client/pkg/rabbitmqamqp"
	pb "github.com/sassoftware/arke/api"
	"github.com/sassoftware/arke/internal/provider"
	"github.com/sassoftware/arke/internal/provider/connectors/amqp"
	"github.com/sassoftware/arke/internal/util"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

const testPublisherClient = "publisher-test"

type publisherStub struct {
	closeStarted chan struct{}
	release      chan struct{}
	once         sync.Once

	mu        sync.Mutex
	sent      []*goamqp.Message
	publishFn func(context.Context, *goamqp.Message, ramqp.PublishAsyncCallback) error
}

func newPublisherStub(blockClose bool) *publisherStub {
	s := &publisherStub{closeStarted: make(chan struct{})}
	if blockClose {
		s.release = make(chan struct{})
	}
	return s
}

func (s *publisherStub) PublishAsync(ctx context.Context, msg *goamqp.Message, cb ramqp.PublishAsyncCallback) error {
	s.mu.Lock()
	s.sent = append(s.sent, msg)
	fn := s.publishFn
	s.mu.Unlock()
	if fn != nil {
		return fn(ctx, msg, cb)
	}
	go cb(&ramqp.PublishResult{Outcome: &ramqp.StateAccepted{}, Message: msg}, nil)
	return nil
}

func (s *publisherStub) sentMessages() []*goamqp.Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*goamqp.Message(nil), s.sent...)
}

func (s *publisherStub) Close(context.Context) error {
	s.once.Do(func() { close(s.closeStarted) })
	if s.release != nil {
		<-s.release
	}
	return nil
}

func (s *publisherStub) closed() bool {
	select {
	case <-s.closeStarted:
		return true
	default:
		return false
	}
}

func newTestPublisherBD(t *testing.T, stub rabbitMQAMQP10PublisherShim) (*BrokerDetails, *rabbitMQAMQP10ConnectionMock) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	connection := &rabbitMQAMQP10ConnectionMock{}
	connection.On("NewPublisher", mock.Anything, mock.Anything, mock.Anything).Return(stub, nil)
	bd := &BrokerDetails{
		ctx: ctx,
		CommonBrokerDetails: amqp.CommonBrokerDetails{
			ClientIdentifier: testPublisherClient,
		},
		Connection:              connection,
		consumerSessionManagers: util.NewConcurrentMap(),
		provider:                waitForConnectProviderStub{wait: func(context.Context) bool { return true }},
	}
	bd.setConnectionState(provider.CONNECTED)
	return bd, connection
}

func newTestPublisherManager(t *testing.T, stub rabbitMQAMQP10PublisherShim) *PublisherSessionManager {
	t.Helper()
	bd, _ := newTestPublisherBD(t, stub)
	return newPublisherSessionManager(bd)
}

// startPublisherManager runs the state machine until the manager is Running.
func startPublisherManager(t *testing.T, p *PublisherSessionManager) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- p.state.transitionState(sessionStateStarting) }()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	require.NoError(t, p.state.waitForStateCtx(ctx, sessionStateRunning))
	return done
}

func waitDone(t *testing.T, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		assert.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("state machine did not finish")
	}
}

func Test_PublisherSessionManagerStartingOpensCycle(t *testing.T) {
	p := newTestPublisherManager(t, newPublisherStub(false))
	done := startPublisherManager(t, p)

	p.mu.Lock()
	assert.True(t, p.active)
	assert.Equal(t, uint64(1), p.epoch)
	assert.NotNil(t, p.publisher)
	down := p.down
	p.mu.Unlock()
	select {
	case <-down:
		t.Fatal("down must be open while the cycle is active")
	default:
	}
	assert.Same(t, p, p.bd.currentPublisherSessionManager())

	p.bd.notifySessionManagers(sessionStateStopping, 0)
	waitDone(t, done)
}

func Test_PublisherSessionManagerRecoveringKeepsPublisher(t *testing.T) {
	stub := newPublisherStub(false)
	p := newTestPublisherManager(t, stub)
	done := startPublisherManager(t, p)
	signal := p.activeSignal()

	p.mu.Lock()
	down := p.down
	p.mu.Unlock()
	p.bd.notifySessionManagers(sessionStateRecovering, 1)

	select {
	case <-down:
	case <-time.After(2 * time.Second):
		t.Fatal("down was not closed when the cycle ended")
	}
	select {
	case <-signal:
	case <-time.After(2 * time.Second):
		t.Fatal("active change was not signalled")
	}
	p.mu.Lock()
	assert.False(t, p.active)
	assert.NotNil(t, p.publisher)
	p.mu.Unlock()
	assert.False(t, stub.closed())

	p.bd.notifySessionManagers(sessionStateStopping, 0)
	waitDone(t, done)
	p.waitClosed()
	assert.True(t, stub.closed())
}

func Test_PublisherSessionManagerDisconnectStopsAndClears(t *testing.T) {
	stub := newPublisherStub(false)
	p := newTestPublisherManager(t, stub)
	done := startPublisherManager(t, p)

	p.bd.notifySessionManagers(sessionStateStopping, 0)
	waitDone(t, done)
	p.waitClosed()

	assert.Equal(t, sessionStateStopped, p.state.getState())
	assert.True(t, stub.closed())
	assert.Nil(t, p.bd.currentPublisherSessionManager())
	p.mu.Lock()
	assert.False(t, p.active)
	assert.Nil(t, p.publisher)
	p.mu.Unlock()
}

func Test_PublisherSessionManagerSlowCloseDoesNotDelayTransitions(t *testing.T) {
	stub := newPublisherStub(true)
	p := newTestPublisherManager(t, stub)
	done := startPublisherManager(t, p)

	returned := make(chan struct{})
	go func() {
		p.bd.notifySessionManagers(sessionStateStopping, 0)
		waitDone(t, done)
		close(returned)
	}()
	select {
	case <-returned:
	case <-time.After(2 * time.Second):
		t.Fatal("Stopping was delayed by a slow publisher Close")
	}
	assert.Equal(t, sessionStateStopped, p.state.getState())

	close(stub.release)
	p.waitClosed()
}

func Test_PublisherSessionManagerStaleStoppingKeepsNewerManager(t *testing.T) {
	old := newTestPublisherManager(t, newPublisherStub(false))
	newer := newPublisherSessionManager(old.bd)
	old.bd.registerPublisherSessionManager(newer)

	state, err := old.stopping()
	require.Nil(t, err)
	assert.Equal(t, sessionStateStopped, state)
	old.waitClosed()
	assert.Same(t, newer, old.bd.currentPublisherSessionManager())

	state, err = newer.stopping()
	require.Nil(t, err)
	assert.Equal(t, sessionStateStopped, state)
	assert.Nil(t, old.bd.currentPublisherSessionManager())
}

func Test_PublisherSessionManagerEndCycleIsIdempotent(t *testing.T) {
	p := newTestPublisherManager(t, newPublisherStub(false))
	p.startCycle()
	p.endCycle()
	assert.NotPanics(t, p.endCycle)
}

func Test_AcquirePublisherConcurrentFirstCallsCreateOneManager(t *testing.T) {
	bd, connection := newTestPublisherBD(t, newPublisherStub(false))

	const callers = 20
	handles := make([]*publisherHandle, callers)
	var wg sync.WaitGroup
	for i := range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			h, err := bd.acquirePublisher(context.Background())
			assert.NoError(t, err)
			handles[i] = h
		}()
	}
	wg.Wait()

	connection.AssertNumberOfCalls(t, "NewPublisher", 1)
	for _, h := range handles {
		require.NotNil(t, h)
		assert.Same(t, handles[0].manager, h.manager)
		assert.Equal(t, uint64(1), h.epoch)
	}
	bd.notifySessionManagers(sessionStateStopping, 0)
}

func Test_AcquirePublisherRefusesWhenBrokerUnavailable(t *testing.T) {
	t.Run("disconnect requested", func(t *testing.T) {
		bd, _ := newTestPublisherBD(t, newPublisherStub(false))
		bd.ClientDisconnect.Store(true)
		_, err := bd.acquirePublisher(context.Background())
		assert.ErrorIs(t, err, errPublisherUnavailable)
		assert.Nil(t, bd.currentPublisherSessionManager())
	})
	for name, state := range map[string]uint32{"closed": provider.CLOSED, "disconnected": provider.DISCONNECTED} {
		t.Run(name, func(t *testing.T) {
			bd, _ := newTestPublisherBD(t, newPublisherStub(false))
			bd.setConnectionState(state)
			_, err := bd.acquirePublisher(context.Background())
			assert.ErrorIs(t, err, errPublisherUnavailable)
		})
	}
}

func Test_AcquirePublisherWaitIsBounded(t *testing.T) {
	newConnecting := func(t *testing.T) *BrokerDetails {
		bd, _ := newTestPublisherBD(t, newPublisherStub(false))
		bd.provider = waitForConnectProviderStub{wait: func(ctx context.Context) bool {
			<-ctx.Done()
			return false
		}}
		bd.setConnectionState(provider.CONNECTING)
		return bd
	}

	t.Run("ctx", func(t *testing.T) {
		bd := newConnecting(t)
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		_, err := bd.acquirePublisher(ctx)
		assert.ErrorIs(t, err, context.DeadlineExceeded)
	})
	t.Run("connect timeout", func(t *testing.T) {
		old := publisherAcquireTimeout
		publisherAcquireTimeout = 50 * time.Millisecond
		t.Cleanup(func() { publisherAcquireTimeout = old })
		bd := newConnecting(t)
		_, err := bd.acquirePublisher(context.Background())
		assert.ErrorIs(t, err, errPublisherAcquireTimeout)
	})
}

func Test_AcquirePublisherReplacesStoppedManager(t *testing.T) {
	bd, connection := newTestPublisherBD(t, newPublisherStub(false))
	first, err := bd.acquirePublisher(context.Background())
	require.NoError(t, err)

	bd.notifySessionManagers(sessionStateStopping, 0)
	select {
	case <-first.down:
	case <-time.After(2 * time.Second):
		t.Fatal("cycle did not end")
	}
	require.Eventually(t, first.manager.isStopped, 2*time.Second, time.Millisecond)

	second, err := bd.acquirePublisher(context.Background())
	require.NoError(t, err)
	assert.NotSame(t, first.manager, second.manager)
	connection.AssertNumberOfCalls(t, "NewPublisher", 2)
	bd.notifySessionManagers(sessionStateStopping, 0)
}

// cyclePublisher drives one Running -> Recovering -> Running cycle.
func cyclePublisher(t *testing.T, bd *BrokerDetails, p *PublisherSessionManager, wantEpoch uint64) {
	t.Helper()
	generation := bd.setConnectionState(provider.CONNECTING)
	bd.notifySessionManagers(sessionStateRecovering, generation)
	bd.setConnectionState(provider.CONNECTED)
	require.Eventually(t, func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.active && p.epoch == wantEpoch
	}, 5*time.Second, time.Millisecond)
}

func Test_AcquirePublisherWaitsThroughRecoveryAndIssuesNewCycle(t *testing.T) {
	bd, _ := newTestPublisherBD(t, newPublisherStub(false))
	first, err := bd.acquirePublisher(context.Background())
	require.NoError(t, err)

	generation := bd.setConnectionState(provider.CONNECTING)
	bd.notifySessionManagers(sessionStateRecovering, generation)
	select {
	case <-first.down:
	case <-time.After(2 * time.Second):
		t.Fatal("cycle did not end")
	}
	bd.setConnectionState(provider.CONNECTED)

	second, err := bd.acquirePublisher(context.Background())
	require.NoError(t, err)
	assert.Equal(t, uint64(2), second.epoch)
	assert.Greater(t, second.generation, first.generation)
	select {
	case <-second.down:
		t.Fatal("new handle must have an open down")
	default:
	}
	bd.notifySessionManagers(sessionStateStopping, 0)
}

func Test_AcquirePublisherNeverIssuesHandleWithClosedDown(t *testing.T) {
	bd, _ := newTestPublisherBD(t, newPublisherStub(false))
	first, err := bd.acquirePublisher(context.Background())
	require.NoError(t, err)
	p := first.manager

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				h, err := bd.acquirePublisher(context.Background())
				if !assert.NoError(t, err) {
					return
				}
				assert.NotNil(t, h.down)
				assert.NotZero(t, h.epoch)
				select {
				case <-h.down:
					// Only legitimate if the cycle ended after the handle was issued.
					p.mu.Lock()
					assert.True(t, !p.active || p.epoch != h.epoch)
					p.mu.Unlock()
				default:
				}
			}
		}()
	}
	for epoch := uint64(2); epoch <= 4; epoch++ {
		cyclePublisher(t, bd, p, epoch)
	}
	close(stop)
	wg.Wait()
	bd.notifySessionManagers(sessionStateStopping, 0)
}

func pubMsg(typ pb.Address_TargetType, name string, subjects ...string) *pb.Message {
	return &pb.Message{
		Address: &pb.Address{Type: typ, Name: name, Subjects: subjects},
		Body:    []byte("body"),
	}
}

type publishRun struct {
	msgs chan *pb.Message
	errs chan *pb.Error
	done chan *pb.Error
}

func startPublish(ctx context.Context, bd *BrokerDetails) *publishRun {
	r := &publishRun{msgs: make(chan *pb.Message), errs: make(chan *pb.Error), done: make(chan *pb.Error, 1)}
	go func() {
		h, err := bd.acquirePublisher(ctx)
		if err != nil {
			if ctx.Err() != nil {
				r.done <- nil
				return
			}
			r.done <- &pb.Error{Message: err.Error()}
			return
		}
		r.done <- h.publish(ctx, r.msgs, r.errs)
	}()
	return r
}

// send delivers msg and returns the single errChan response.
func (r *publishRun) send(t *testing.T, msg *pb.Message) *pb.Error {
	t.Helper()
	select {
	case r.msgs <- msg:
	case <-time.After(2 * time.Second):
		t.Fatal("message not consumed")
	}
	select {
	case e := <-r.errs:
		return e
	case <-time.After(2 * time.Second):
		t.Fatal("no errChan response")
	}
	return nil
}

func Test_PublishSendsMappedMessages(t *testing.T) {
	stub := newPublisherStub(false)
	bd, _ := newTestPublisherBD(t, stub)
	r := startPublish(context.Background(), bd)

	m := pubMsg(pb.Address_TOPIC, "ex", "rk/1")
	m.Persistent = true
	m.Headers = map[string]string{"Content-Type": "text/plain", "Content-Encoding": "gzip", "k": "v"}
	assert.Nil(t, r.send(t, m))
	assert.Nil(t, r.send(t, pubMsg(pb.Address_QUEUE, "direct-ex", "q-key")))
	assert.Nil(t, r.send(t, pubMsg(pb.Address_STREAM, "s", "ignored")))

	sent := stub.sentMessages()
	require.Len(t, sent, 3)
	assert.Equal(t, "/exchanges/ex/rk%2F1", *sent[0].Properties.To)
	assert.True(t, sent[0].Header.Durable)
	assert.Equal(t, "text/plain", *sent[0].Properties.ContentType)
	assert.Equal(t, "gzip", *sent[0].Properties.ContentEncoding)
	assert.Equal(t, "v", sent[0].ApplicationProperties["k"])
	// QUEUE routes through the named exchange and key, not straight to a queue.
	assert.Equal(t, "/exchanges/direct-ex/q-key", *sent[1].Properties.To)
	assert.Equal(t, "/queues/s", *sent[2].Properties.To)
	assert.False(t, sent[1].Header.Durable)

	require.Eventually(t, func() bool { return bd.produced.Load() == 3 }, 2*time.Second, time.Millisecond)
	close(r.msgs)
	assert.Nil(t, <-r.done)
}

func Test_PublishPerMessageErrorsKeepStreamAlive(t *testing.T) {
	stub := newPublisherStub(false)
	bd, _ := newTestPublisherBD(t, stub)
	r := startPublish(context.Background(), bd)

	confirm := pubMsg(pb.Address_QUEUE, "q", "a")
	confirm.Confirm = true
	dedup := pubMsg(pb.Address_STREAM, "s", "a")
	dedup.PublishId = 1

	oneSubjectErr := r.send(t, pubMsg(pb.Address_QUEUE, "q"))
	assert.Equal(t, errMsgOneSubject, oneSubjectErr.GetMessage())
	assert.False(t, oneSubjectErr.GetIsFatal())
	oneSubjectErr2 := r.send(t, pubMsg(pb.Address_QUEUE, "q", "a", "b"))
	assert.Equal(t, errMsgOneSubject, oneSubjectErr2.GetMessage())
	assert.False(t, oneSubjectErr2.GetIsFatal())
	confirmErr := r.send(t, confirm)
	assert.Equal(t, errMsgConfirm, confirmErr.GetMessage())
	assert.False(t, confirmErr.GetIsFatal())
	dedupErr := r.send(t, dedup)
	require.NotNil(t, dedupErr)
	assert.False(t, dedupErr.GetIsFatal())
	assert.Empty(t, stub.sentMessages())

	assert.Nil(t, r.send(t, pubMsg(pb.Address_QUEUE, "q", "a")))
	select {
	case e := <-r.errs:
		t.Fatalf("unexpected extra errChan value: %v", e)
	case <-time.After(50 * time.Millisecond):
	}
}

func Test_PublishCycleEndReturnsErrorWithoutErrChanWrite(t *testing.T) {
	stub := newPublisherStub(false)
	bd, _ := newTestPublisherBD(t, stub)
	r := startPublish(context.Background(), bd)
	assert.Nil(t, r.send(t, pubMsg(pb.Address_QUEUE, "q", "a")))

	generation := bd.setConnectionState(provider.CONNECTING)
	bd.notifySessionManagers(sessionStateRecovering, generation)
	var e *pb.Error
	select {
	case e = <-r.done:
	case <-time.After(2 * time.Second):
		t.Fatal("Publish did not return")
	}
	require.NotNil(t, e)
	assert.True(t, e.GetIsFatal())
	select {
	case v := <-r.errs:
		t.Fatalf("link error written to errChan: %v", v)
	default:
	}

	// A retry after the broker returns succeeds on the new cycle.
	bd.setConnectionState(provider.CONNECTED)
	r2 := startPublish(context.Background(), bd)
	assert.Nil(t, r2.send(t, pubMsg(pb.Address_QUEUE, "q", "a")))
}

func Test_PublishSendFailureIsReturned(t *testing.T) {
	stub := newPublisherStub(false)
	stub.publishFn = func(context.Context, *goamqp.Message, ramqp.PublishAsyncCallback) error {
		return &goamqp.LinkError{}
	}
	bd, _ := newTestPublisherBD(t, stub)
	r := startPublish(context.Background(), bd)
	r.msgs <- pubMsg(pb.Address_QUEUE, "q", "a")
	select {
	case e := <-r.done:
		require.NotNil(t, e)
		assert.True(t, e.GetIsFatal())
	case <-time.After(2 * time.Second):
		t.Fatal("Publish did not return")
	}
	assert.Empty(t, r.errs)
}

func Test_PublishStreamsAreIndependent(t *testing.T) {
	stub := newPublisherStub(false)
	bd, _ := newTestPublisherBD(t, stub)
	ctx1, cancel1 := context.WithCancel(context.Background())
	r1 := startPublish(ctx1, bd)
	r2 := startPublish(context.Background(), bd)
	assert.Nil(t, r1.send(t, pubMsg(pb.Address_QUEUE, "q", "a")))
	cancel1()
	assert.Nil(t, <-r1.done)
	assert.Nil(t, r2.send(t, pubMsg(pb.Address_QUEUE, "q", "a")))
}

func Test_PublishNoLeakWhenStreamDiesWithPendingErrChanWrite(t *testing.T) {
	stub := newPublisherStub(false)
	bd, _ := newTestPublisherBD(t, stub)
	before := runtime.NumGoroutine()
	ctx, cancel := context.WithCancel(context.Background())
	r := startPublish(ctx, bd)
	r.msgs <- pubMsg(pb.Address_QUEUE, "q", "a") // nobody reads errs
	require.Eventually(t, func() bool { return len(stub.sentMessages()) == 1 }, 2*time.Second, time.Millisecond)
	cancel()
	assert.Nil(t, <-r.done)
	assert.Eventually(t, func() bool { return runtime.NumGoroutine() <= before+3 }, 2*time.Second, 10*time.Millisecond)
}

func Test_PublishReturnsErrorWhenBrokerUnavailable(t *testing.T) {
	bd, _ := newTestPublisherBD(t, newPublisherStub(false))
	bd.setConnectionState(provider.DISCONNECTED)
	r := startPublish(context.Background(), bd)
	e := <-r.done
	require.NotNil(t, e)
	// Unlike a dead publisher link, a broker that was never reachable does
	// not need IsFatal: the caller has not lost an established connection.
	assert.False(t, e.GetIsFatal())
}

// newRecreateBD returns a bd whose NewPublisher hands out the given stubs in order.
func newRecreateBD(t *testing.T, stubs ...*publisherStub) (*BrokerDetails, *rabbitMQAMQP10ConnectionMock) {
	t.Helper()
	bd, conn := newTestPublisherBD(t, stubs[0])
	conn.ExpectedCalls = nil
	for _, s := range stubs {
		conn.On("NewPublisher", mock.Anything, mock.Anything, mock.Anything).Return(s, nil).Once()
	}
	return bd, conn
}

func waitDown(t *testing.T, h *publisherHandle) {
	t.Helper()
	select {
	case <-h.down:
	case <-time.After(3 * time.Second):
		t.Fatal("cycle did not end")
	}
}

func Test_PublisherFailureRecreatesPublisherAfterSilentRestartFailure(t *testing.T) {
	first, second := newPublisherStub(false), newPublisherStub(false)
	bd, conn := newRecreateBD(t, first, second)
	h, err := bd.acquirePublisher(context.Background())
	require.NoError(t, err)

	// Concurrent failures from one dead link produce a single recreation.
	var wg sync.WaitGroup
	for range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			h.manager.reportFailure(h, &goamqp.LinkError{})
		}()
	}
	wg.Wait()
	waitDown(t, h)

	h2, err := bd.acquirePublisher(context.Background())
	require.NoError(t, err)
	assert.Same(t, second, h2.publisher)
	assert.Equal(t, uint64(2), h2.epoch)
	h2.manager.waitClosed()
	assert.True(t, first.closed())
	assert.False(t, second.closed())
	conn.AssertNumberOfCalls(t, "NewPublisher", 2)
}

func Test_PublisherFailureIgnored(t *testing.T) {
	stub := newPublisherStub(false)
	bd, conn := newRecreateBD(t, stub)
	h, err := bd.acquirePublisher(context.Background())
	require.NoError(t, err)

	for _, e := range []error{errors.New("validation"), context.Canceled, context.DeadlineExceeded, nil} {
		h.manager.reportFailure(h, e)
	}
	assert.False(t, h.manager.hasRecreate())

	stale := *h
	stale.epoch = h.epoch + 1
	h.manager.reportFailure(&stale, &goamqp.SessionError{})
	assert.False(t, h.manager.hasRecreate())
	select {
	case <-h.down:
		t.Fatal("cycle ended")
	default:
	}
	conn.AssertNumberOfCalls(t, "NewPublisher", 1)
}

func Test_PublisherFailureFromFinishedCycleIgnored(t *testing.T) {
	bd, _ := newRecreateBD(t, newPublisherStub(false))
	h, err := bd.acquirePublisher(context.Background())
	require.NoError(t, err)
	cyclePublisher(t, bd, h.manager, 2)
	h.manager.reportFailure(h, &goamqp.ConnError{})
	assert.False(t, h.manager.hasRecreate())
}

func Test_PublisherFailureFromOlderGenerationKeepsPublisher(t *testing.T) {
	stub := newPublisherStub(false)
	bd, conn := newRecreateBD(t, stub)
	h, err := bd.acquirePublisher(context.Background())
	require.NoError(t, err)

	// A failure raced with a reconnect: it carries the generation from before.
	h.manager.mu.Lock()
	h.manager.recreate = true
	h.manager.failureGeneration = h.generation
	h.manager.mu.Unlock()
	cyclePublisher(t, bd, h.manager, 2)

	assert.False(t, h.manager.hasRecreate())
	h2, err := bd.acquirePublisher(context.Background())
	require.NoError(t, err)
	assert.Same(t, stub, h2.publisher)
	assert.False(t, stub.closed())
	conn.AssertNumberOfCalls(t, "NewPublisher", 1)
}

func Test_PublishDeadLinkOnSendRecreatesPublisher(t *testing.T) {
	first, second := newPublisherStub(false), newPublisherStub(false)
	first.publishFn = func(context.Context, *goamqp.Message, ramqp.PublishAsyncCallback) error {
		return &goamqp.LinkError{}
	}
	bd, _ := newRecreateBD(t, first, second)
	r := startPublish(context.Background(), bd)
	r.msgs <- pubMsg(pb.Address_QUEUE, "q", "a")
	require.NotNil(t, <-r.done)

	r2 := startPublish(context.Background(), bd)
	assert.Nil(t, r2.send(t, pubMsg(pb.Address_QUEUE, "q", "a")))
	assert.Len(t, second.sentMessages(), 1)
}

func Test_PublishCloseWaitsForInFlightSend(t *testing.T) {
	stub := newPublisherStub(false)
	entered, release := make(chan struct{}), make(chan struct{})
	stub.publishFn = func(context.Context, *goamqp.Message, ramqp.PublishAsyncCallback) error {
		close(entered)
		<-release
		return nil
	}
	bd, _ := newTestPublisherBD(t, stub)
	r := startPublish(context.Background(), bd)
	r.msgs <- pubMsg(pb.Address_QUEUE, "q", "a")
	<-entered

	bd.notifySessionManagers(sessionStateStopping, 0)
	assert.Never(t, stub.closed, 200*time.Millisecond, 10*time.Millisecond)

	close(release)
	require.Eventually(t, stub.closed, 2*time.Second, time.Millisecond)
	<-r.done
}

func Test_PublishNoNewSendAfterCycleEnds(t *testing.T) {
	stub := newPublisherStub(false)
	bd, _ := newTestPublisherBD(t, stub)
	p := newPublisherSessionManager(bd)
	done := startPublisherManager(t, p)
	h, err := p.waitHandle(context.Background())
	require.NoError(t, err)

	p.endCycle()
	assert.False(t, h.beginSend())

	p.bd.notifySessionManagers(sessionStateStopping, 0)
	waitDone(t, done)
	p.waitClosed()
}

func Test_publishFailureDescription(t *testing.T) {
	tests := []struct {
		name   string
		result *ramqp.PublishResult
		want   string
	}{
		{"accepted", &ramqp.PublishResult{Outcome: &ramqp.StateAccepted{}}, ""},
		{
			"rejected with queue and reason",
			&ramqp.PublishResult{Outcome: &ramqp.StateRejected{Error: &goamqp.Error{
				Info: map[string]any{"queue": "orders-3", "reason": "maxlen"},
			}}},
			`message rejected by broker: queue="orders-3" reason="maxlen"`,
		},
		{
			"rejected falls back to description",
			&ramqp.PublishResult{Outcome: &ramqp.StateRejected{Error: &goamqp.Error{Description: "full"}}},
			`message rejected by broker: queue="" reason="full"`,
		},
		{
			"rejected with non-string info",
			&ramqp.PublishResult{Outcome: &ramqp.StateRejected{Error: &goamqp.Error{
				Info: map[string]any{"queue": 5, "reason": 7},
			}}},
			`message rejected by broker: queue="" reason=""`,
		},
		{"rejected without error", &ramqp.PublishResult{Outcome: &ramqp.StateRejected{}}, `message rejected by broker: queue="" reason=""`},
		{"released", &ramqp.PublishResult{Outcome: &ramqp.StateReleased{}}, "message released by broker"},
		{"unexpected", &ramqp.PublishResult{Outcome: &ramqp.StateModified{}}, "unexpected publish outcome *encoding.StateModified"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, publishFailureDescription(tt.result))
		})
	}
}

func Test_describeMessageOmitsBodyAndHeaders(t *testing.T) {
	msg := pubMsg(pb.Address_QUEUE, "q", "rk")
	msg.Uuid = "u-1"
	msg.Body = []byte("secret-body")
	msg.Headers = map[string]string{"auth": "secret-header"}

	got := describeMessage(msg)
	assert.Contains(t, got, `uuid="u-1"`)
	assert.Contains(t, got, "address=q/rk")
	assert.Contains(t, got, "bodyBytes=11")
	assert.NotContains(t, got, "secret")
}

func Test_PublishBrokerFailureIsNotReportedToPublisher(t *testing.T) {
	stub := newPublisherStub(false)
	stub.publishFn = func(_ context.Context, _ *goamqp.Message, cb ramqp.PublishAsyncCallback) error {
		go cb(&ramqp.PublishResult{Outcome: &ramqp.StateRejected{Error: &goamqp.Error{
			Info: map[string]any{"queue": "q1", "reason": "unavailable"},
		}}}, nil)
		return nil
	}
	bd, _ := newTestPublisherBD(t, stub)
	r := startPublish(context.Background(), bd)

	for i := 0; i < 5; i++ {
		assert.Nil(t, r.send(t, pubMsg(pb.Address_QUEUE, "q", "a")))
	}
	select {
	case e := <-r.errs:
		t.Fatalf("unexpected extra errChan value: %v", e)
	case e := <-r.done:
		t.Fatalf("publish returned: %v", e)
	case <-time.After(100 * time.Millisecond):
	}

	bd.publisherMu.Lock()
	manager := bd.publisherSessionManager
	bd.publisherMu.Unlock()
	assert.False(t, manager.hasRecreate())
}
