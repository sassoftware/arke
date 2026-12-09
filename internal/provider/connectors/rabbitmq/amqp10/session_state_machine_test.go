// Copyright © 2026, SAS Institute Inc., Cary, NC, USA. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package amqp10

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testUnknownName = "unknown"
	testQueueLabel  = "queue"
)

func Test_sessionStateString(t *testing.T) {
	tests := []struct {
		name  string
		state sessionState
		want  string
	}{
		{name: "idle", state: sessionStateIdle, want: "idle"},
		{name: "starting", state: sessionStateStarting, want: "starting"},
		{name: "running", state: sessionStateRunning, want: "running"},
		{name: "recovering", state: sessionStateRecovering, want: "recovering"},
		{name: "stopping", state: sessionStateStopping, want: "stopping"},
		{name: "stopped", state: sessionStateStopped, want: "stopped"},
		{name: testUnknownName, state: 1 << 10, want: testUnknownName},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			state := test.state
			assert.Equal(t, test.want, state.String())
		})
	}
}

func Test_newSessionStateMachine(t *testing.T) {
	sm := newSessionStateMachine()

	assert.Equal(t, sessionStateIdle, sm.getState())
	assert.NotNil(t, sm.mu)
	assert.NotNil(t, sm.cond)
	assert.Empty(t, sm.transitionRegistry)
}

func Test_sessionStateMachineTransitionState(t *testing.T) {
	t.Run("same state is a no-op", func(t *testing.T) {
		sm := newSessionStateMachine()

		require.NoError(t, sm.transitionState(sessionStateIdle))
		assert.Equal(t, sessionStateIdle, sm.getState())
	})

	t.Run("allowed transitions", func(t *testing.T) {
		tests := []struct {
			from sessionState
			to   sessionState
		}{
			{from: sessionStateIdle, to: sessionStateStarting},
			{from: sessionStateIdle, to: sessionStateStopped},
			{from: sessionStateStarting, to: sessionStateRunning},
			{from: sessionStateStarting, to: sessionStateRecovering},
			{from: sessionStateStarting, to: sessionStateStopping},
			{from: sessionStateStarting, to: sessionStateStopped},
			{from: sessionStateRunning, to: sessionStateRecovering},
			{from: sessionStateRunning, to: sessionStateStopping},
			{from: sessionStateRunning, to: sessionStateStopped},
			{from: sessionStateRecovering, to: sessionStateStarting},
			{from: sessionStateRecovering, to: sessionStateStopped},
			{from: sessionStateRecovering, to: sessionStateStopping},
			{from: sessionStateStopping, to: sessionStateStopped},
		}

		for _, test := range tests {
			sm := newSessionStateMachine()
			sm.state = test.from

			require.NoError(t, sm.transitionState(test.to), "%v -> %v", test.from, test.to)
			assert.Equal(t, test.to, sm.getState())
		}
	})

	t.Run("invalid transitions leave the current state unchanged", func(t *testing.T) {
		tests := []struct {
			from sessionState
			to   sessionState
		}{
			{from: sessionStateIdle, to: sessionStateRunning},
			{from: sessionStateRunning, to: sessionStateStarting},
			{from: sessionStateRecovering, to: sessionStateRunning},
			{from: sessionStateStopping, to: sessionStateRunning},
			{from: sessionStateStopped, to: sessionStateRunning},
			{from: sessionStateNone, to: sessionStateRunning},
			{from: sessionStateIdle, to: sessionStateIdle | sessionStateStarting},
			{from: sessionStateIdle | sessionStateRunning, to: sessionStateStopping},
		}

		for _, test := range tests {
			sm := newSessionStateMachine()
			sm.state = test.from

			err := sm.transitionState(test.to)

			assert.ErrorIs(t, err, ErrInvalidSessionStateTransition, "%v -> %v", test.from, test.to)
			assert.Equal(t, test.from, sm.getState())
		}
	})
}

func Test_sessionStateMachineTransitionHooks(t *testing.T) {
	sm := newSessionStateMachine()
	var calls []sessionState
	sm.registerTransitionFunc(sessionStateStarting, func() (sessionState, *sessionStateTransitionError) {
		calls = append(calls, sessionStateStarting)
		return sessionStateRunning, nil
	})
	sm.registerTransitionFunc(sessionStateRunning, func() (sessionState, *sessionStateTransitionError) {
		calls = append(calls, sessionStateRunning)
		return sessionStateStopping, nil
	})
	sm.registerTransitionFunc(sessionStateStopping, func() (sessionState, *sessionStateTransitionError) {
		calls = append(calls, sessionStateStopping)
		return sessionStateStopped, nil
	})

	require.NoError(t, sm.transitionState(sessionStateStarting))

	assert.Equal(t, []sessionState{
		sessionStateStarting,
		sessionStateRunning,
		sessionStateStopping,
	}, calls)
	assert.Equal(t, sessionStateStopped, sm.getState())
}

func Test_sessionStateMachineCallTransitionFunc(t *testing.T) {
	t.Run("registered hook returns next state and error", func(t *testing.T) {
		sm := newSessionStateMachine()
		transitionErr := &sessionStateTransitionError{
			err:    errors.New("test transition failed"),
			msg:    "transition failed",
			target: testQueueLabel,
		}
		sm.registerTransitionFunc(sessionStateStarting, func() (sessionState, *sessionStateTransitionError) {
			return sessionStateRecovering, transitionErr
		})

		nextState, err := sm.callTransitionFunc(sessionStateStarting)

		assert.Equal(t, sessionStateRecovering, nextState)
		assert.Same(t, transitionErr, err)
	})

	t.Run("missing hook returns current state", func(t *testing.T) {
		sm := newSessionStateMachine()

		nextState, err := sm.callTransitionFunc(sessionStateIdle)

		assert.Equal(t, sessionStateIdle, nextState)
		assert.Nil(t, err)
	})
}

func Test_sessionStateMachineReturnsHookErrorAfterRecovery(t *testing.T) {
	sm := newSessionStateMachine()
	sm.state = sessionStateStarting
	transitionErr := &sessionStateTransitionError{
		err:    errors.New("consumer failed"),
		msg:    "consumer failed",
		target: testQueueLabel,
	}
	recoveryHookCalled := false
	sm.registerTransitionFunc(sessionStateRunning, func() (sessionState, *sessionStateTransitionError) {
		return sessionStateRecovering, transitionErr
	})
	sm.registerTransitionFunc(sessionStateRecovering, func() (sessionState, *sessionStateTransitionError) {
		recoveryHookCalled = true
		return sessionStateStopped, nil
	})

	err := sm.transitionState(sessionStateRunning)

	assert.Same(t, transitionErr, err)
	assert.True(t, recoveryHookCalled)
	assert.Equal(t, sessionStateStopped, sm.getState())
}

func Test_sessionStateMachineRejectsInvalidHookState(t *testing.T) {
	sm := newSessionStateMachine()
	sm.registerTransitionFunc(sessionStateStarting, func() (sessionState, *sessionStateTransitionError) {
		return sessionStateNone, nil
	})

	err := sm.transitionState(sessionStateStarting)

	assert.ErrorIs(t, err, ErrInvalidSessionStateTransition)
	assert.Equal(t, sessionStateStarting, sm.getState())
}

func Test_sessionStateMachineSerializesConcurrentTransitions(t *testing.T) {
	sm := newSessionStateMachine()
	sm.state = sessionStateRunning

	recoveringHookEntered := make(chan struct{})
	releaseRecoveringHook := make(chan struct{})
	var releaseOnce sync.Once
	releaseHook := func() { releaseOnce.Do(func() { close(releaseRecoveringHook) }) }
	t.Cleanup(releaseHook)
	stoppingHookEntered := make(chan struct{}, 1)
	sm.registerTransitionFunc(sessionStateRecovering, func() (sessionState, *sessionStateTransitionError) {
		close(recoveringHookEntered)
		<-releaseRecoveringHook
		return sessionStateStopped, nil
	})
	sm.registerTransitionFunc(sessionStateStopping, func() (sessionState, *sessionStateTransitionError) {
		stoppingHookEntered <- struct{}{}
		return sessionStateStopped, nil
	})

	firstResult := make(chan error, 1)
	go func() { firstResult <- sm.transitionState(sessionStateRecovering) }()
	select {
	case <-recoveringHookEntered:
	case <-time.After(time.Second):
		t.Fatal("recovering hook did not start")
	}

	secondStarted := make(chan struct{})
	secondResult := make(chan error, 1)
	go func() {
		close(secondStarted)
		secondResult <- sm.transitionState(sessionStateStopping)
	}()
	select {
	case <-secondStarted:
	case <-time.After(time.Second):
		t.Fatal("second transition did not start")
	}
	select {
	case <-stoppingHookEntered:
		t.Fatal("stopping hook ran while recovering hook was active")
	case <-time.After(25 * time.Millisecond):
	}

	releaseHook()
	select {
	case err := <-firstResult:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("recovering transition did not finish")
	}
	select {
	case err := <-secondResult:
		assert.ErrorIs(t, err, ErrInvalidSessionStateTransition)
	case <-time.After(time.Second):
		t.Fatal("second transition did not finish after the first")
	}
	assert.Equal(t, sessionStateStopped, sm.getState())
}

func Test_sessionStateMachineWaitForState(t *testing.T) {
	t.Run("rejects invalid targets", func(t *testing.T) {
		for _, targetState := range []sessionState{
			sessionStateNone,
			sessionStateIdle | sessionStateStarting,
			1 << 10,
		} {
			sm := newSessionStateMachine()
			assert.ErrorIs(t, sm.waitForState(targetState), ErrInvalidSessionState)
		}
	})

	t.Run("returns when target state is reached", func(t *testing.T) {
		sm := newSessionStateMachine()
		sm.registerTransitionFunc(sessionStateStarting, func() (sessionState, *sessionStateTransitionError) {
			return sessionStateRunning, nil
		})
		result := make(chan error, 1)
		go func() {
			result <- sm.waitForState(sessionStateRunning)
		}()

		require.NoError(t, sm.transitionState(sessionStateStarting))
		select {
		case err := <-result:
			assert.NoError(t, err)
		case <-time.After(time.Second):
			t.Fatal("waitForState did not return after reaching its target")
		}
	})

	t.Run("returns an error when stopping starts before target", func(t *testing.T) {
		for _, terminalState := range []sessionState{sessionStateStopping, sessionStateStopped} {
			sm := newSessionStateMachine()
			sm.mu.Lock()
			sm.state = terminalState
			sm.mu.Unlock()

			err := sm.waitForState(sessionStateRunning)

			assert.Error(t, err)
		}
	})
}

func Test_sessionStateMachineWaitForStateBroadcastsOnStop(t *testing.T) {
	sm := newSessionStateMachine()
	results := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() {
			results <- sm.waitForState(sessionStateRunning)
		}()
	}

	require.NoError(t, sm.transitionState(sessionStateStopped))
	for i := 0; i < 2; i++ {
		select {
		case err := <-results:
			assert.Error(t, err)
		case <-time.After(time.Second):
			t.Fatal("a waiter did not return after the machine stopped")
		}
	}
}

func waitUntilStopped(t *testing.T, sm *sessionStateMachine) {
	t.Helper()
	sm.mu.Lock()
	defer sm.mu.Unlock()
	for sm.state != sessionStateStopped {
		// Recheck after each wakeup; only the terminal state completes shutdown.
		sm.cond.Wait()
	}
}

func Test_sessionStateMachineWaitUntilStopped(t *testing.T) {
	sm := newSessionStateMachine()
	sm.mu.Lock()
	sm.state = sessionStateStarting
	sm.mu.Unlock()
	done := make(chan struct{})
	go func() {
		waitUntilStopped(t, sm)
		close(done)
	}()

	select {
	case <-done:
		t.Fatal("waitUntilStopped returned before the state machine stopped")
	case <-time.After(25 * time.Millisecond):
	}
	require.NoError(t, sm.transitionState(sessionStateStopped))
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("waitUntilStopped did not return after the state machine stopped")
	}
}

func Test_sessionStateMachineCyclesWithoutRecursion(t *testing.T) {
	const cycles = 50000
	sm := newSessionStateMachine()
	sm.state = sessionStateStarting
	count := 0
	sm.registerTransitionFunc(sessionStateRunning, func() (sessionState, *sessionStateTransitionError) {
		count++
		if count >= cycles {
			return sessionStateStopping, nil
		}
		return sessionStateRecovering, nil
	})
	sm.registerTransitionFunc(sessionStateRecovering, func() (sessionState, *sessionStateTransitionError) {
		return sessionStateStarting, nil
	})
	sm.registerTransitionFunc(sessionStateStarting, func() (sessionState, *sessionStateTransitionError) {
		return sessionStateRunning, nil
	})
	sm.registerTransitionFunc(sessionStateStopping, func() (sessionState, *sessionStateTransitionError) {
		return sessionStateStopped, nil
	})

	require.NoError(t, sm.transitionStateInner(sessionStateRunning, nil))

	assert.Equal(t, cycles, count)
	assert.Equal(t, sessionStateStopped, sm.getState())
}

func Test_sessionStateMachineRegistryUsableWhileHookRuns(t *testing.T) {
	sm := newSessionStateMachine()
	sm.state = sessionStateStarting
	hookRunning := make(chan struct{})
	releaseHook := make(chan struct{})
	sm.registerTransitionFunc(sessionStateRunning, func() (sessionState, *sessionStateTransitionError) {
		close(hookRunning)
		<-releaseHook
		return sessionStateStopped, nil
	})
	done := make(chan error, 1)
	go func() { done <- sm.transitionState(sessionStateRunning) }()
	<-hookRunning

	registered := make(chan struct{})
	go func() {
		sm.registerTransitionFunc(sessionStateStopping, func() (sessionState, *sessionStateTransitionError) {
			return sessionStateStopped, nil
		})
		close(registered)
	}()

	select {
	case <-registered:
	case <-time.After(time.Second):
		t.Fatal("registering a hook blocked while another hook was running")
	}
	close(releaseHook)
	require.NoError(t, <-done)
}

func Test_sessionStateMachineWaitForStateCtx(t *testing.T) {
	t.Run("returns when the target state is reached", func(t *testing.T) {
		sm := newSessionStateMachine()
		go func() {
			time.Sleep(10 * time.Millisecond)
			_ = sm.transitionState(sessionStateStarting)
		}()
		assert.NoError(t, sm.waitForStateCtx(context.Background(), sessionStateStarting))
	})

	t.Run("returns the context error when canceled", func(t *testing.T) {
		sm := newSessionStateMachine()
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		assert.ErrorIs(t, sm.waitForStateCtx(ctx, sessionStateRunning), context.DeadlineExceeded)
	})
}
