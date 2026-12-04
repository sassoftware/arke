// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package amqp10

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	ramqp "github.com/rabbitmq/rabbitmq-amqp-go-client/pkg/rabbitmqamqp"
	"github.com/sassoftware/arke/i18n"
	"github.com/sassoftware/arke/internal/provider"
	"github.com/sassoftware/arke/internal/util"
)

const publisherCloseTimeout = 5 * time.Second

// publisherAcquireTimeout bounds how long acquirePublisher waits for a usable
// cycle, matching the wait the server applies in WaitForConnect.
var publisherAcquireTimeout = provider.CONNECTTIMEOUT * time.Second

var (
	errPublisherManagerStopped = errors.New("publisher session manager stopped")
	errPublisherUnavailable    = errors.New("publisher is unavailable: broker connection is closed or disconnected")
	errPublisherAcquireTimeout = errors.New("timed out waiting for the publisher to become available")
)

// publisherHandle is what a stream needs to send during one cycle. It is issued
// only while the cycle is active and must not be reused once down is closed.
type publisherHandle struct {
	publisher  rabbitMQAMQP10PublisherShim
	epoch      uint64
	generation uint64
	down       <-chan struct{}
	manager    *PublisherSessionManager
}

// PublisherSessionManager owns the broker's single anonymous publisher on top of
// the shared SessionManager. It never reads messages: streams send through
// handles for the current cycle. A cycle is one Running period; it starts in
// starting and ends when running returns or recovering/stopping runs.
type PublisherSessionManager struct {
	SessionManager

	// mu guards the fields below. It is never held across a blocking call.
	mu         sync.Mutex
	publisher  rabbitMQAMQP10PublisherShim
	active     bool
	epoch      uint64
	down       chan struct{}
	generation uint64
	changed    chan struct{}
	stopped    bool

	// closeWG tracks background publisher closes so disconnect and tests can wait.
	closeWG sync.WaitGroup
}

func newPublisherSessionManager(bd *BrokerDetails) *PublisherSessionManager {
	p := &PublisherSessionManager{
		SessionManager: SessionManager{
			ctx:   bd.ctx,
			bd:    bd,
			state: newSessionStateMachine(),
		},
	}
	p.configureStateTransitions()
	return p
}

func (p *PublisherSessionManager) configureStateTransitions() {
	p.state.registerTransitionFunc(sessionStateStarting, p.starting)
	p.state.registerTransitionFunc(sessionStateRunning, p.running)
	p.state.registerTransitionFunc(sessionStateRecovering, p.recovering)
	p.state.registerTransitionFunc(sessionStateStopping, p.stopping)
}

func (p *PublisherSessionManager) starting() (sessionState, *sessionStateTransitionError) {
	register := func() { p.bd.registerPublisherSessionManager(p) }
	if next, done := p.preflight(register); done {
		return next, nil
	}
	if next, transitionErr := p.ensurePublisher(); next != sessionStateNone {
		return next, transitionErr
	}
	p.startCycle()
	return sessionStateRunning, nil
}

// ensurePublisher creates the anonymous publisher when there is none. It returns
// a state other than None when the manager must leave Starting instead.
func (p *PublisherSessionManager) ensurePublisher() (sessionState, *sessionStateTransitionError) {
	p.mu.Lock()
	exists := p.publisher != nil
	p.mu.Unlock()
	if exists {
		return sessionStateNone, nil
	}

	conn := p.bd.connection()
	if conn == nil {
		// disconnect() clears the connection, so there is nothing to publish on.
		return sessionStateStopping, nil
	}
	linkName := fmt.Sprintf("%s-publisher", p.bd.ClientIdentifier)
	opts := &ramqp.PublisherOptions{
		Id:             linkName,
		SenderLinkName: linkName,
	}
	// The anonymous publisher has no target; each message carries its own To.
	publisher, err := conn.NewPublisher(p.ctx, nil, opts)
	if err != nil {
		if p.ctx.Err() != nil || p.bd.ClientDisconnect.Load() {
			return sessionStateStopping, nil
		}
		p.lastRecoveryError = &sessionStateTransitionError{
			name:             sessionNamePublisher,
			err:              err,
			msg:              "an error occurred while creating the publisher",
			clientIdentifier: p.bd.ClientIdentifier,
		}
		return sessionStateRecovering, nil
	}
	p.mu.Lock()
	p.publisher = publisher
	p.mu.Unlock()
	return sessionStateNone, nil
}

// running only waits for the cycle to end; streams do their own sending.
func (p *PublisherSessionManager) running() (sessionState, *sessionStateTransitionError) {
	events := p.events()
	for {
		select {
		case <-p.ctx.Done():
			p.endCycle()
			return sessionStateStopping, nil
		case <-events:
			if next := p.takeEventAfter(p.connectionGeneration); next != sessionStateNone {
				p.endCycle()
				p.resetRecoveryIfRecovering(next)
				return next, nil
			}
		}
	}
}

// recovering keeps the publisher: the client library re-attaches its sender
// link when the connection returns.
func (p *PublisherSessionManager) recovering() (sessionState, *sessionStateTransitionError) {
	p.endCycle()
	return p.waitForReconnect(sessionNamePublisher, "")
}

func (p *PublisherSessionManager) stopping() (sessionState, *sessionStateTransitionError) {
	p.endCycle()
	p.detachAndClose()
	p.markStopped()
	// Only remove our own entry; a newer manager may now own the field.
	p.bd.clearPublisherSessionManager(p)
	return sessionStateStopped, nil
}

// startCycle opens a new cycle. It marks the manager active only after down
// exists, so an issued handle never sees a closed or missing down channel.
func (p *PublisherSessionManager) startCycle() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.epoch++
	p.down = make(chan struct{})
	p.generation = p.connectionGeneration
	p.active = true
	p.signalChangedLocked()
}

// endCycle closes the current cycle, if any. Clearing active and closing down
// in one locked step keeps both consistent for anyone issuing a handle.
func (p *PublisherSessionManager) endCycle() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.active {
		return
	}
	p.active = false
	close(p.down)
	p.signalChangedLocked()
}

// signalChangedLocked wakes everyone waiting on activeSignal. Callers hold p.mu.
// A replaced channel is used instead of a sync.Cond because waiters must also
// select on ctx.Done() and a timeout, which Cond.Wait cannot do.
func (p *PublisherSessionManager) signalChangedLocked() {
	if p.changed != nil {
		close(p.changed)
	}
	p.changed = make(chan struct{})
}

// activeSignal returns a channel that is closed the next time active changes.
func (p *PublisherSessionManager) activeSignal() <-chan struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.changed == nil {
		p.changed = make(chan struct{})
	}
	return p.changed
}

// markStopped records that this manager will never run again and wakes
// anything waiting for a handle.
func (p *PublisherSessionManager) markStopped() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stopped {
		return
	}
	p.stopped = true
	p.signalChangedLocked()
}

func (p *PublisherSessionManager) isStopped() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.stopped
}

// waitHandle returns a handle for the current cycle, waiting while the manager
// is starting or recovering. The wait is bounded by ctx and
// publisherAcquireTimeout. It waits on the active-change signal rather than the
// state machine, which can already read Running while no cycle is active.
func (p *PublisherSessionManager) waitHandle(ctx context.Context) (*publisherHandle, error) {
	timer := time.NewTimer(publisherAcquireTimeout)
	defer timer.Stop()
	for {
		p.mu.Lock()
		if p.active && p.publisher != nil {
			h := &publisherHandle{
				publisher:  p.publisher,
				epoch:      p.epoch,
				generation: p.generation,
				down:       p.down,
				manager:    p,
			}
			p.mu.Unlock()
			return h, nil
		}
		if p.stopped {
			p.mu.Unlock()
			return nil, errPublisherManagerStopped
		}
		// Taken under the same lock as the checks, so a change after Unlock
		// has already closed this channel.
		if p.changed == nil {
			p.changed = make(chan struct{})
		}
		signal := p.changed
		p.mu.Unlock()

		select {
		case <-signal:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
			return nil, errPublisherAcquireTimeout
		}
	}
}

// detachAndClose removes the publisher so nothing can reach it, then closes it
// in the background. Close waits for in-flight confirmations, which must not
// hold up a transition.
func (p *PublisherSessionManager) detachAndClose() {
	p.mu.Lock()
	publisher := p.publisher
	p.publisher = nil
	if publisher != nil {
		p.closeWG.Add(1)
	}
	p.mu.Unlock()
	if publisher == nil {
		return
	}
	go func() {
		defer p.closeWG.Done()
		ctx, cancel := context.WithTimeout(context.Background(), publisherCloseTimeout)
		defer cancel()
		if err := publisher.Close(ctx); err != nil {
			util.Logger.Warn(i18n.PublisherCloseError, p.bd.ClientIdentifier, err.Error())
		}
	}()
}

// waitClosed blocks until all background publisher closes have finished.
func (p *PublisherSessionManager) waitClosed() {
	p.closeWG.Wait()
}
