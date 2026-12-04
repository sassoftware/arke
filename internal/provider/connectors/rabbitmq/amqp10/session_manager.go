// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package amqp10

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/sassoftware/arke/internal/provider"
)

const (
	recoveryDelay       = 100 * time.Millisecond
	recoveryMaxDelay    = 2 * time.Second
	maxRecoveryAttempts = 5
)

// sessionNotifier is implemented by every manager that BrokerDetails notifies
// of connection events.
type sessionNotifier interface {
	notify(state sessionState, generation uint64)
}

// SessionManager holds the lifecycle machinery shared by the consumer and
// publisher managers: the state machine, connection event handling and
// recovery bookkeeping. Each manager registers its own transition hooks and
// calls the helpers below from them.
//
// Lock order: BrokerDetails locks, then manager locks (eventMu and any
// manager-owned mutex), then the state machine's transitionMu. Hooks run with
// transitionMu held, so connection events go through notify, never
// transitionState.
type SessionManager struct {
	ctx                  context.Context
	bd                   *BrokerDetails
	state                *sessionStateMachine
	recoveryAttempts     int
	lastRecoveryError    *sessionStateTransitionError
	connectionGeneration uint64

	eventMu           sync.Mutex
	pendingEvent      sessionState
	pendingGeneration uint64
	eventWake         chan struct{}
}

func recoveryBackoff(attempt int) time.Duration {
	delay := recoveryDelay
	for i := 1; i < attempt && delay < recoveryMaxDelay; i++ {
		delay *= 2
	}
	if delay > recoveryMaxDelay {
		return recoveryMaxDelay
	}
	return delay
}

// events returns the channel signalled when a connection event is pending.
func (s *SessionManager) events() <-chan struct{} {
	s.eventMu.Lock()
	defer s.eventMu.Unlock()
	if s.eventWake == nil {
		s.eventWake = make(chan struct{}, 1)
	}
	return s.eventWake
}

// notify hands a connection-driven state request (Recovering or Stopping) to the
// session manager without blocking. The transition mutex is held while running()
// blocks, so events cannot go through transitionState. Stopping is never
// downgraded by a later Recovering request.
func (s *SessionManager) notify(state sessionState, generation uint64) {
	if state != sessionStateRecovering && state != sessionStateStopping {
		return
	}
	s.events()
	s.eventMu.Lock()
	defer s.eventMu.Unlock()

	// Decide whether the new request replaces the pending one.
	if s.pendingEvent != sessionStateStopping && // never replace stopping (terminal state)
		(state == sessionStateStopping || // always accept stopping
			s.pendingEvent != sessionStateRecovering || // skip redundant replacement
			generation > s.pendingGeneration) { // unless its a newer generation
		s.pendingEvent = state
		s.pendingGeneration = generation
	}
	select {
	case s.eventWake <- struct{}{}:
	default:
	}
}

// takeEventAfter consumes an event, ignoring Recovering requests covered by the
// consumer's generation. Newer reconnects and all Stopping requests must be handled.
func (s *SessionManager) takeEventAfter(generation uint64) sessionState {
	state, eventGeneration := s.takePendingEvent()
	if state == sessionStateRecovering && eventGeneration <= generation {
		return sessionStateNone
	}
	return state
}

// takePendingEvent atomically returns and clears the event and its generation,
// so a concurrent notification cannot be lost or paired with the wrong generation.
// A buffered wake-up may remain after the event is consumed.
func (s *SessionManager) takePendingEvent() (sessionState, uint64) {
	s.eventMu.Lock()
	defer s.eventMu.Unlock()
	state := s.pendingEvent
	generation := s.pendingGeneration
	s.pendingEvent = sessionStateNone
	s.pendingGeneration = 0
	return state, generation
}

// peekStopping reports whether a Stopping request is pending, leaving it queued.
func (s *SessionManager) peekStopping() bool {
	s.eventMu.Lock()
	defer s.eventMu.Unlock()
	return s.pendingEvent == sessionStateStopping
}

func (s *SessionManager) resetRecovery() {
	s.recoveryAttempts = 0
	s.lastRecoveryError = nil
}

// resetRecoveryIfRecovering clears the failure count when a connection event,
// rather than a resource failure, is what sends the manager to Recovering.
func (s *SessionManager) resetRecoveryIfRecovering(next sessionState) {
	if next == sessionStateRecovering {
		s.resetRecovery()
	}
}

// preflight performs the checks every starting hook begins with. When done is
// true the caller must return next; otherwise it creates its resource.
// register adds the manager to its BrokerDetails registry; it runs before the
// connection snapshot so that no connection event can be missed.
func (s *SessionManager) preflight(register func()) (next sessionState, done bool) {
	if s.bd.ClientDisconnect.Load() {
		return sessionStateStopped, true
	}
	if register != nil {
		register()
	}
	state, generation := s.bd.connectionSnapshot()
	s.connectionGeneration = generation
	if next := s.takeEventAfter(generation); next != sessionStateNone {
		s.resetRecoveryIfRecovering(next)
		return next, true
	}
	if state == provider.CLOSED || state == provider.DISCONNECTED {
		return sessionStateStopping, true
	}
	if state != provider.CONNECTED {
		s.resetRecovery()
		return sessionStateRecovering, true
	}
	return sessionStateNone, false
}

// waitForReconnect is the body of a recovering hook, run after the caller has
// released its resource. It returns Starting once the connection is back.
func (s *SessionManager) waitForReconnect(name, target string) (sessionState, *sessionStateTransitionError) {
	transitionErr := func(err error, msg string) *sessionStateTransitionError {
		return &sessionStateTransitionError{
			err:              err,
			msg:              msg,
			name:             name,
			target:           target,
			clientIdentifier: s.bd.ClientIdentifier,
		}
	}
	if s.ctx.Err() != nil || s.bd.ClientDisconnect.Load() {
		return sessionStateStopping, nil
	}
	// A Recovering event is moot while already recovering; only Stopping matters.
	if event, _ := s.takePendingEvent(); event == sessionStateStopping {
		return sessionStateStopping, nil
	}
	s.recoveryAttempts++
	if s.recoveryAttempts >= maxRecoveryAttempts {
		if s.lastRecoveryError != nil {
			return sessionStateStopping, s.lastRecoveryError
		}
		exhausted := fmt.Sprintf("%s recovery attempts exhausted", name)
		return sessionStateStopping, transitionErr(errors.New(exhausted), exhausted)
	}
	timer := time.NewTimer(recoveryBackoff(s.recoveryAttempts))
	defer timer.Stop()
	events := s.events()
wait:
	for {
		select {
		case <-s.ctx.Done():
			return sessionStateStopping, nil
		case <-events:
			if s.peekStopping() {
				return sessionStateStopping, nil
			}
		case <-timer.C:
			break wait
		}
	}
	if s.bd.ClientDisconnect.Load() || s.peekStopping() {
		return sessionStateStopping, nil
	}
	waitCtx, cancel := context.WithTimeout(s.ctx, provider.CONNECTTIMEOUT*time.Second)
	defer cancel()
	for s.bd.provider != nil && s.bd.provider.WaitForConnect(waitCtx) {
		state, generation := s.bd.connectionSnapshot()
		if state == provider.CONNECTED {
			s.connectionGeneration = generation
			return sessionStateStarting, nil
		}
		if state == provider.CLOSED || state == provider.DISCONNECTED {
			break
		}
		if waitCtx.Err() != nil || s.bd.ClientDisconnect.Load() || s.peekStopping() {
			break
		}
	}
	if s.ctx.Err() != nil || s.bd.ClientDisconnect.Load() || s.peekStopping() {
		return sessionStateStopping, nil
	}
	if s.lastRecoveryError != nil {
		return sessionStateStopping, s.lastRecoveryError
	}
	return sessionStateStopping, transitionErr(errors.New("broker connection is unavailable"), "failed to recover broker connection")
}
