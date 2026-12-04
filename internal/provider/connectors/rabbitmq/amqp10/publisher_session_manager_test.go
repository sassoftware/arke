// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package amqp10

import (
	"context"
	"sync"
	"testing"
	"time"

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
}

func newPublisherStub(blockClose bool) *publisherStub {
	s := &publisherStub{closeStarted: make(chan struct{})}
	if blockClose {
		s.release = make(chan struct{})
	}
	return s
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

func newTestPublisherManager(t *testing.T, stub rabbitMQAMQP10PublisherShim) *PublisherSessionManager {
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
	}
	bd.setConnectionState(provider.CONNECTED)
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
	case <-done:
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

	newer.stopping()
	assert.Nil(t, old.bd.currentPublisherSessionManager())
}

func Test_PublisherSessionManagerEndCycleIsIdempotent(t *testing.T) {
	p := newTestPublisherManager(t, newPublisherStub(false))
	p.startCycle()
	p.endCycle()
	assert.NotPanics(t, p.endCycle)
}
