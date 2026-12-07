// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package amqp10

import (
	"context"
	"sync"
	"testing"
	"time"

	goamqp "github.com/Azure/go-amqp"
	ramqp "github.com/rabbitmq/rabbitmq-amqp-go-client/pkg/rabbitmqamqp"
	"github.com/sassoftware/arke/internal/provider"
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
		ctx:                     ctx,
		ClientIdentifier:        testPublisherClient,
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
