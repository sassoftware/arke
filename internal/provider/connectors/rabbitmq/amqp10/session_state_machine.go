// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package amqp10

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/sassoftware/arke/i18n"
	"github.com/sassoftware/arke/internal/util"
)

// at some point we'll have scoped loggers
var logger = util.Logger

type sessionState int

const (
	sessionStateNone sessionState = 0
	sessionStateIdle sessionState = 1 << iota
	sessionStateStarting
	sessionStateRunning
	sessionStateRecovering
	sessionStateStopping
	sessionStateStopped

	sessionNameConsumer  = "consumer"
	sessionNamePublisher = "publisher"
)

func (s sessionState) String() string {
	switch s {
	case sessionStateNone:
		return "none"
	case sessionStateIdle:
		return "idle"
	case sessionStateStarting:
		return "starting"
	case sessionStateRunning:
		return "running"
	case sessionStateRecovering:
		return "recovering"
	case sessionStateStopping:
		return "stopping"
	case sessionStateStopped:
		return "stopped"
	default:
		return "unknown"
	}
}

var sessionStateTransitions = map[sessionState]sessionState{
	sessionStateIdle:       sessionStateStarting | sessionStateStopped,
	sessionStateStarting:   sessionStateRunning | sessionStateRecovering | sessionStateStopping | sessionStateStopped,
	sessionStateRunning:    sessionStateRecovering | sessionStateStopping | sessionStateStopped,
	sessionStateRecovering: sessionStateStarting | sessionStateStopped | sessionStateStopping,
	sessionStateStopping:   sessionStateStopped,
	sessionStateStopped:    sessionStateNone,
}

// isValidSessionState rejects the zero sentinel, combined state masks, and
// unknown bits. States are single-bit values so they can be ORed into allowed
// transition masks; state&(state-1) is zero only when exactly one bit is set.
// Requiring a transition-map entry also keeps only declared states valid,
// including Stopped, whose entry explicitly has no allowed transitions.
func isValidSessionState(state sessionState) bool {
	if state == sessionStateNone || state&(state-1) != 0 {
		return false
	}
	_, ok := sessionStateTransitions[state]
	return ok
}

var ErrInvalidSessionStateTransition = errors.New("invalid session state transition")
var ErrInvalidSessionState = errors.New("invalid session state")

type sessionStateTransitionError struct {
	err              error
	msg              string
	name             string // "consumer" or "publisher"
	target           string // queue name or other resource the session works on
	clientIdentifier string
}

func (s *sessionStateTransitionError) Error() string {
	var target string
	if s.target == "" {
		target = sessionNamePublisher
	} else {
		target = "queue: " + s.target
	}
	var errStr = fmt.Sprintf("client: %s, %s, msg: %s, ", s.clientIdentifier, target, s.msg)
	if s.err != nil {
		return fmt.Sprintf("%s, err: %v", errStr, s.err)
	}
	return errStr
}

// sessionStateTransitionFunc defines a function signature for transition hooks.
type sessionStateTransitionFunc func() (newState sessionState, err *sessionStateTransitionError)

type sessionStateMachine struct {
	transitionMu         sync.Mutex
	mu                   *sync.Mutex
	cond                 *sync.Cond
	state                sessionState
	transitionRegistryMu sync.RWMutex
	transitionRegistry   map[sessionState]sessionStateTransitionFunc
}

func newSessionStateMachine() *sessionStateMachine {
	lock := new(sync.Mutex)
	return &sessionStateMachine{
		mu:                 lock,
		cond:               sync.NewCond(lock),
		state:              sessionStateIdle,
		transitionRegistry: make(map[sessionState]sessionStateTransitionFunc),
	}
}

func (sm *sessionStateMachine) getState() sessionState {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	return sm.state
}

func (sm *sessionStateMachine) registerTransitionFunc(state sessionState, fn sessionStateTransitionFunc) {
	sm.transitionRegistryMu.Lock()
	defer sm.transitionRegistryMu.Unlock()
	sm.transitionRegistry[state] = fn
}

func (sm *sessionStateMachine) waitForState(targetState sessionState) error {
	if !isValidSessionState(targetState) {
		return ErrInvalidSessionState
	}
	sm.mu.Lock()
	defer sm.mu.Unlock()
	currentState := sm.state
	for {
		if currentState == targetState {
			return nil
		}
		if currentState&(sessionStateStopping|sessionStateStopped) != 0 {
			return errors.New("session state machine entered stopping or stopped state")
		}
		sm.cond.Wait()
		currentState = sm.state
	}
}

// waitForStateCtx is waitForState bounded by ctx.
func (sm *sessionStateMachine) waitForStateCtx(ctx context.Context, targetState sessionState) error {
	if !isValidSessionState(targetState) {
		return ErrInvalidSessionState
	}
	stop := context.AfterFunc(ctx, func() {
		sm.mu.Lock()
		sm.cond.Broadcast()
		sm.mu.Unlock()
	})
	defer stop()
	sm.mu.Lock()
	defer sm.mu.Unlock()
	for {
		if sm.state == targetState {
			return nil
		}
		if sm.state&(sessionStateStopping|sessionStateStopped) != 0 {
			return errors.New("session state machine entered stopping or stopped state")
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		sm.cond.Wait()
	}
}

func (sm *sessionStateMachine) transitionState(newState sessionState) error {
	sm.transitionMu.Lock()
	defer sm.transitionMu.Unlock()
	return sm.transitionStateInner(newState, nil)
}

func (sm *sessionStateMachine) transitionStateInner(newState sessionState, transitionErr *sessionStateTransitionError) error {
	// Looping rather than recursing keeps the stack flat for session managers that
	// cycle between Running and Recovering for their whole lifetime.
	for {
		sm.mu.Lock()
		currentState := sm.state
		logger.Debugf("transitioning session state from %s to %s", currentState.String(), newState.String())

		if !isValidSessionState(currentState) || !isValidSessionState(newState) {
			sm.mu.Unlock()
			return ErrInvalidSessionStateTransition
		}
		if newState == currentState {
			sm.mu.Unlock()
			if transitionErr == nil {
				return nil
			}
			return transitionErr
		}
		if sessionStateTransitions[currentState]&newState != newState {
			sm.mu.Unlock()
			return ErrInvalidSessionStateTransition
		}
		sm.state = newState
		// Waiters can target different states; wake all so each can check its target.
		sm.cond.Broadcast()
		sm.mu.Unlock()

		nextState, err := sm.callTransitionFunc(newState)
		if err != nil {
			logger.Debugf("session state transition from %s to %s returned error: %v", nextState.String(), currentState.String(), err)
			transitionErr = err
		}
		if !isValidSessionState(nextState) {
			return ErrInvalidSessionStateTransition
		}

		if sessionStateTransitions[nextState] == sessionStateNone {
			logger.Debugf("next state %s is terminal, exiting", nextState.String())
			sm.mu.Lock()
			sm.state = nextState
			sm.cond.Broadcast()
			sm.mu.Unlock()
			if transitionErr == nil {
				return nil
			}
			return transitionErr
		}
		newState = nextState
	}
}

func (sm *sessionStateMachine) callTransitionFunc(state sessionState) (sessionState, *sessionStateTransitionError) {
	// Hooks such as running() block for the life of the session, so the
	// registry lock must not be held while one executes.
	sm.transitionRegistryMu.RLock()
	fn, ok := sm.transitionRegistry[state]
	sm.transitionRegistryMu.RUnlock()
	if ok {
		nextState, err := fn()
		if err != nil && sm.getState() < sessionStateRecovering {
			detail := err.msg
			if err.err != nil {
				detail += ": " + err.err.Error()
			}
			logger.Warn(i18n.SubscribeTransitionError, err.clientIdentifier, err.name, err.target, detail)
		} else {
			if err != nil {
				logger.Debugf("session state transition from %s to %s error: %s", state.String(), nextState.String(), err.msg)
			} else {
				logger.Debugf("session state transition successful from %s to %s", state.String(), nextState.String())
			}
		}
		return nextState, err
	}
	// no function registered for this state, return current state and nil error
	logger.Debugf("no transition function registered for state %v", state)
	return sm.getState(), nil
}
