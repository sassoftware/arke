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

type lifecycleState int

const (
	lifecycleStateNone lifecycleState = 0
	lifecycleStateIdle lifecycleState = 1 << iota
	lifecycleStateStarting
	lifecycleStateRunning
	lifecycleStateRecovering
	lifecycleStateStopping
	lifecycleStateStopped
)

func (s lifecycleState) String() string {
	switch s {
	case lifecycleStateNone:
		return "none"
	case lifecycleStateIdle:
		return "idle"
	case lifecycleStateStarting:
		return "starting"
	case lifecycleStateRunning:
		return "running"
	case lifecycleStateRecovering:
		return "recovering"
	case lifecycleStateStopping:
		return "stopping"
	case lifecycleStateStopped:
		return "stopped"
	default:
		return "unknown"
	}
}

var lifecycleStateTransitions = map[lifecycleState]lifecycleState{
	lifecycleStateIdle:       lifecycleStateStarting | lifecycleStateStopped,
	lifecycleStateStarting:   lifecycleStateRunning | lifecycleStateRecovering | lifecycleStateStopping | lifecycleStateStopped,
	lifecycleStateRunning:    lifecycleStateRecovering | lifecycleStateStopping | lifecycleStateStopped,
	lifecycleStateRecovering: lifecycleStateStarting | lifecycleStateStopped | lifecycleStateStopping,
	lifecycleStateStopping:   lifecycleStateStopped,
	lifecycleStateStopped:    lifecycleStateNone,
}

// isValidLifecycleState rejects the zero sentinel, combined state masks, and
// unknown bits. States are single-bit values so they can be ORed into allowed
// transition masks; state&(state-1) is zero only when exactly one bit is set.
// Requiring a transition-map entry also keeps only declared states valid,
// including Stopped, whose entry explicitly has no allowed transitions.
func isValidLifecycleState(state lifecycleState) bool {
	if state == lifecycleStateNone || state&(state-1) != 0 {
		return false
	}
	_, ok := lifecycleStateTransitions[state]
	return ok
}

var ErrInvalidLifecycleStateTransition = errors.New("invalid lifecycle state transition")
var ErrInvalidLifecycleState = errors.New("invalid lifecycle state")

type lifecycleStateTransitionError struct {
	err              error
	msg              string
	name             string // "consumer" or "publisher"
	target           string // queue name or other resource managed by this lifecycle
	clientIdentifier string
}

func (s *lifecycleStateTransitionError) Error() string {
	var target string
	if s.target == "" {
		target = "publisher"
	} else {
		target = "queue: " + s.target
	}
	var errStr = fmt.Sprintf("client: %s, %s, msg: %s, ", s.clientIdentifier, target, s.msg)
	if s.err != nil {
		return fmt.Sprintf("%s, err: %v", errStr, s.err)
	}
	return errStr
}

// lifecycleStateTransitionFunc defines a function signature for transition hooks.
type lifecycleStateTransitionFunc func() (newState lifecycleState, err *lifecycleStateTransitionError)

type lifecycleStateMachine struct {
	transitionMu         sync.Mutex
	mu                   *sync.Mutex
	cond                 *sync.Cond
	state                lifecycleState
	transitionRegistryMu sync.RWMutex
	transitionRegistry   map[lifecycleState]lifecycleStateTransitionFunc
}

func newLifecycleStateMachine() *lifecycleStateMachine {
	lock := new(sync.Mutex)
	return &lifecycleStateMachine{
		mu:                 lock,
		cond:               sync.NewCond(lock),
		state:              lifecycleStateIdle,
		transitionRegistry: make(map[lifecycleState]lifecycleStateTransitionFunc),
	}
}

func (sm *lifecycleStateMachine) getState() lifecycleState {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	return sm.state
}

func (sm *lifecycleStateMachine) registerTransitionFunc(state lifecycleState, fn lifecycleStateTransitionFunc) {
	sm.transitionRegistryMu.Lock()
	defer sm.transitionRegistryMu.Unlock()
	sm.transitionRegistry[state] = fn
}

func (sm *lifecycleStateMachine) waitForState(targetState lifecycleState) error {
	if !isValidLifecycleState(targetState) {
		return ErrInvalidLifecycleState
	}
	sm.mu.Lock()
	defer sm.mu.Unlock()
	currentState := sm.state
	for {
		if currentState == targetState {
			return nil
		}
		if currentState&(lifecycleStateStopping|lifecycleStateStopped) != 0 {
			return errors.New("lifecycle state machine entered stopping or stopped state")
		}
		sm.cond.Wait()
		currentState = sm.state
	}
}

// waitForStateCtx is waitForState bounded by ctx.
func (sm *lifecycleStateMachine) waitForStateCtx(ctx context.Context, targetState lifecycleState) error {
	if !isValidLifecycleState(targetState) {
		return ErrInvalidLifecycleState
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
		if sm.state&(lifecycleStateStopping|lifecycleStateStopped) != 0 {
			return errors.New("lifecycle state machine entered stopping or stopped state")
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		sm.cond.Wait()
	}
}

func (sm *lifecycleStateMachine) transitionState(newState lifecycleState) error {
	sm.transitionMu.Lock()
	defer sm.transitionMu.Unlock()
	return sm.transitionStateInner(newState, nil)
}

func (sm *lifecycleStateMachine) transitionStateInner(newState lifecycleState, transitionErr *lifecycleStateTransitionError) error {
	// Looping rather than recursing keeps the stack flat for lifecycle managers that
	// cycle between Running and Recovering for their whole lifetime.
	for {
		sm.mu.Lock()
		currentState := sm.state
		logger.Debugf("transitioning lifecycle state from %s to %s", currentState.String(), newState.String())

		if !isValidLifecycleState(currentState) || !isValidLifecycleState(newState) {
			sm.mu.Unlock()
			return ErrInvalidLifecycleStateTransition
		}
		if newState == currentState {
			sm.mu.Unlock()
			if transitionErr == nil {
				return nil
			}
			return transitionErr
		}
		if lifecycleStateTransitions[currentState]&newState != newState {
			sm.mu.Unlock()
			return ErrInvalidLifecycleStateTransition
		}
		sm.state = newState
		// Waiters can target different states; wake all so each can check its target.
		sm.cond.Broadcast()
		sm.mu.Unlock()

		nextState, err := sm.callTransitionFunc(newState)
		if err != nil {
			logger.Debugf("lifecycle state transition from %s to %s returned error: %v", nextState.String(), currentState.String(), err)
			transitionErr = err
		}
		if !isValidLifecycleState(nextState) {
			return ErrInvalidLifecycleStateTransition
		}

		if lifecycleStateTransitions[nextState] == lifecycleStateNone {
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

func (sm *lifecycleStateMachine) callTransitionFunc(state lifecycleState) (lifecycleState, *lifecycleStateTransitionError) {
	// Hooks such as running() block while the manager is running, so the
	// registry lock must not be held while one executes.
	sm.transitionRegistryMu.RLock()
	fn, ok := sm.transitionRegistry[state]
	sm.transitionRegistryMu.RUnlock()
	if ok {
		nextState, err := fn()
		if err != nil && sm.getState() < lifecycleStateRecovering {
			detail := err.msg
			if err.err != nil {
				detail += ": " + err.err.Error()
			}
			logger.Warn(i18n.SubscribeTransitionError, err.clientIdentifier, err.name, err.target, detail)
		} else {
			if err != nil {
				logger.Debugf("lifecycle state transition from %s to %s error: %s", state.String(), nextState.String(), err.msg)
			} else {
				logger.Debugf("lifecycle state transition successful from %s to %s", state.String(), nextState.String())
			}
		}
		return nextState, err
	}
	// no function registered for this state, return current state and nil error
	logger.Debugf("no transition function registered for state %v", state)
	return sm.getState(), nil
}
