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

func Test_lifecycleStateString(t *testing.T) {
	tests := []struct {
		name  string
		state lifecycleState
		want  string
	}{
		{name: "idle", state: lifecycleStateIdle, want: "idle"},
		{name: "starting", state: lifecycleStateStarting, want: "starting"},
		{name: "running", state: lifecycleStateRunning, want: "running"},
		{name: "recovering", state: lifecycleStateRecovering, want: "recovering"},
		{name: "stopping", state: lifecycleStateStopping, want: "stopping"},
		{name: "stopped", state: lifecycleStateStopped, want: "stopped"},
		{name: testUnknownName, state: 1 << 10, want: testUnknownName},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			state := test.state
			assert.Equal(t, test.want, state.String())
		})
	}
}

func Test_newLifecycleStateMachine(t *testing.T) {
	sm := newLifecycleStateMachine()

	assert.Equal(t, lifecycleStateIdle, sm.getState())
	assert.NotNil(t, sm.mu)
	assert.NotNil(t, sm.cond)
	assert.Empty(t, sm.transitionRegistry)
}

func Test_lifecycleStateMachineTransitionState(t *testing.T) {
	t.Run("same state is a no-op", func(t *testing.T) {
		sm := newLifecycleStateMachine()

		require.NoError(t, sm.transitionState(lifecycleStateIdle))
		assert.Equal(t, lifecycleStateIdle, sm.getState())
	})

	t.Run("allowed transitions", func(t *testing.T) {
		tests := []struct {
			from lifecycleState
			to   lifecycleState
		}{
			{from: lifecycleStateIdle, to: lifecycleStateStarting},
			{from: lifecycleStateIdle, to: lifecycleStateStopped},
			{from: lifecycleStateStarting, to: lifecycleStateRunning},
			{from: lifecycleStateStarting, to: lifecycleStateRecovering},
			{from: lifecycleStateStarting, to: lifecycleStateStopping},
			{from: lifecycleStateStarting, to: lifecycleStateStopped},
			{from: lifecycleStateRunning, to: lifecycleStateRecovering},
			{from: lifecycleStateRunning, to: lifecycleStateStopping},
			{from: lifecycleStateRunning, to: lifecycleStateStopped},
			{from: lifecycleStateRecovering, to: lifecycleStateStarting},
			{from: lifecycleStateRecovering, to: lifecycleStateStopped},
			{from: lifecycleStateRecovering, to: lifecycleStateStopping},
			{from: lifecycleStateStopping, to: lifecycleStateStopped},
		}

		for _, test := range tests {
			sm := newLifecycleStateMachine()
			sm.state = test.from

			require.NoError(t, sm.transitionState(test.to), "%v -> %v", test.from, test.to)
			assert.Equal(t, test.to, sm.getState())
		}
	})

	t.Run("invalid transitions leave the current state unchanged", func(t *testing.T) {
		tests := []struct {
			from lifecycleState
			to   lifecycleState
		}{
			{from: lifecycleStateIdle, to: lifecycleStateRunning},
			{from: lifecycleStateRunning, to: lifecycleStateStarting},
			{from: lifecycleStateRecovering, to: lifecycleStateRunning},
			{from: lifecycleStateStopping, to: lifecycleStateRunning},
			{from: lifecycleStateStopped, to: lifecycleStateRunning},
			{from: lifecycleStateNone, to: lifecycleStateRunning},
			{from: lifecycleStateIdle, to: lifecycleStateIdle | lifecycleStateStarting},
			{from: lifecycleStateIdle | lifecycleStateRunning, to: lifecycleStateStopping},
		}

		for _, test := range tests {
			sm := newLifecycleStateMachine()
			sm.state = test.from

			err := sm.transitionState(test.to)

			assert.ErrorIs(t, err, ErrInvalidLifecycleStateTransition, "%v -> %v", test.from, test.to)
			assert.Equal(t, test.from, sm.getState())
		}
	})
}

func Test_lifecycleStateMachineTransitionHooks(t *testing.T) {
	sm := newLifecycleStateMachine()
	var calls []lifecycleState
	sm.registerTransitionFunc(lifecycleStateStarting, func() (lifecycleState, *lifecycleStateTransitionError) {
		calls = append(calls, lifecycleStateStarting)
		return lifecycleStateRunning, nil
	})
	sm.registerTransitionFunc(lifecycleStateRunning, func() (lifecycleState, *lifecycleStateTransitionError) {
		calls = append(calls, lifecycleStateRunning)
		return lifecycleStateStopping, nil
	})
	sm.registerTransitionFunc(lifecycleStateStopping, func() (lifecycleState, *lifecycleStateTransitionError) {
		calls = append(calls, lifecycleStateStopping)
		return lifecycleStateStopped, nil
	})

	require.NoError(t, sm.transitionState(lifecycleStateStarting))

	assert.Equal(t, []lifecycleState{
		lifecycleStateStarting,
		lifecycleStateRunning,
		lifecycleStateStopping,
	}, calls)
	assert.Equal(t, lifecycleStateStopped, sm.getState())
}

func Test_lifecycleStateMachineCallTransitionFunc(t *testing.T) {
	t.Run("registered hook returns next state and error", func(t *testing.T) {
		sm := newLifecycleStateMachine()
		transitionErr := &lifecycleStateTransitionError{
			err:    errors.New("test transition failed"),
			msg:    "transition failed",
			target: testQueueLabel,
		}
		sm.registerTransitionFunc(lifecycleStateStarting, func() (lifecycleState, *lifecycleStateTransitionError) {
			return lifecycleStateRecovering, transitionErr
		})

		nextState, err := sm.callTransitionFunc(lifecycleStateStarting)

		assert.Equal(t, lifecycleStateRecovering, nextState)
		assert.Same(t, transitionErr, err)
	})

	t.Run("missing hook returns current state", func(t *testing.T) {
		sm := newLifecycleStateMachine()

		nextState, err := sm.callTransitionFunc(lifecycleStateIdle)

		assert.Equal(t, lifecycleStateIdle, nextState)
		assert.Nil(t, err)
	})
}

func Test_lifecycleStateMachineReturnsHookErrorAfterRecovery(t *testing.T) {
	sm := newLifecycleStateMachine()
	sm.state = lifecycleStateStarting
	transitionErr := &lifecycleStateTransitionError{
		err:    errors.New("consumer failed"),
		msg:    "consumer failed",
		target: testQueueLabel,
	}
	recoveryHookCalled := false
	sm.registerTransitionFunc(lifecycleStateRunning, func() (lifecycleState, *lifecycleStateTransitionError) {
		return lifecycleStateRecovering, transitionErr
	})
	sm.registerTransitionFunc(lifecycleStateRecovering, func() (lifecycleState, *lifecycleStateTransitionError) {
		recoveryHookCalled = true
		return lifecycleStateStopped, nil
	})

	err := sm.transitionState(lifecycleStateRunning)

	assert.Same(t, transitionErr, err)
	assert.True(t, recoveryHookCalled)
	assert.Equal(t, lifecycleStateStopped, sm.getState())
}

func Test_lifecycleStateMachineRejectsInvalidHookState(t *testing.T) {
	sm := newLifecycleStateMachine()
	sm.registerTransitionFunc(lifecycleStateStarting, func() (lifecycleState, *lifecycleStateTransitionError) {
		return lifecycleStateNone, nil
	})

	err := sm.transitionState(lifecycleStateStarting)

	assert.ErrorIs(t, err, ErrInvalidLifecycleStateTransition)
	assert.Equal(t, lifecycleStateStarting, sm.getState())
}

func Test_lifecycleStateMachineSerializesConcurrentTransitions(t *testing.T) {
	sm := newLifecycleStateMachine()
	sm.state = lifecycleStateRunning

	recoveringHookEntered := make(chan struct{})
	releaseRecoveringHook := make(chan struct{})
	var releaseOnce sync.Once
	releaseHook := func() { releaseOnce.Do(func() { close(releaseRecoveringHook) }) }
	t.Cleanup(releaseHook)
	stoppingHookEntered := make(chan struct{}, 1)
	sm.registerTransitionFunc(lifecycleStateRecovering, func() (lifecycleState, *lifecycleStateTransitionError) {
		close(recoveringHookEntered)
		<-releaseRecoveringHook
		return lifecycleStateStopped, nil
	})
	sm.registerTransitionFunc(lifecycleStateStopping, func() (lifecycleState, *lifecycleStateTransitionError) {
		stoppingHookEntered <- struct{}{}
		return lifecycleStateStopped, nil
	})

	firstResult := make(chan error, 1)
	go func() { firstResult <- sm.transitionState(lifecycleStateRecovering) }()
	select {
	case <-recoveringHookEntered:
	case <-time.After(time.Second):
		t.Fatal("recovering hook did not start")
	}

	secondStarted := make(chan struct{})
	secondResult := make(chan error, 1)
	go func() {
		close(secondStarted)
		secondResult <- sm.transitionState(lifecycleStateStopping)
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
		assert.ErrorIs(t, err, ErrInvalidLifecycleStateTransition)
	case <-time.After(time.Second):
		t.Fatal("second transition did not finish after the first")
	}
	assert.Equal(t, lifecycleStateStopped, sm.getState())
}

func Test_lifecycleStateMachineWaitForState(t *testing.T) {
	t.Run("rejects invalid targets", func(t *testing.T) {
		for _, targetState := range []lifecycleState{
			lifecycleStateNone,
			lifecycleStateIdle | lifecycleStateStarting,
			1 << 10,
		} {
			sm := newLifecycleStateMachine()
			assert.ErrorIs(t, sm.waitForState(targetState), ErrInvalidLifecycleState)
		}
	})

	t.Run("returns when target state is reached", func(t *testing.T) {
		sm := newLifecycleStateMachine()
		sm.registerTransitionFunc(lifecycleStateStarting, func() (lifecycleState, *lifecycleStateTransitionError) {
			return lifecycleStateRunning, nil
		})
		result := make(chan error, 1)
		go func() {
			result <- sm.waitForState(lifecycleStateRunning)
		}()

		require.NoError(t, sm.transitionState(lifecycleStateStarting))
		select {
		case err := <-result:
			assert.NoError(t, err)
		case <-time.After(time.Second):
			t.Fatal("waitForState did not return after reaching its target")
		}
	})

	t.Run("returns an error when stopping starts before target", func(t *testing.T) {
		for _, terminalState := range []lifecycleState{lifecycleStateStopping, lifecycleStateStopped} {
			sm := newLifecycleStateMachine()
			sm.mu.Lock()
			sm.state = terminalState
			sm.mu.Unlock()

			err := sm.waitForState(lifecycleStateRunning)

			assert.Error(t, err)
		}
	})
}

func Test_lifecycleStateMachineWaitForStateBroadcastsOnStop(t *testing.T) {
	sm := newLifecycleStateMachine()
	results := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() {
			results <- sm.waitForState(lifecycleStateRunning)
		}()
	}

	require.NoError(t, sm.transitionState(lifecycleStateStopped))
	for i := 0; i < 2; i++ {
		select {
		case err := <-results:
			assert.Error(t, err)
		case <-time.After(time.Second):
			t.Fatal("a waiter did not return after the machine stopped")
		}
	}
}

func waitUntilStopped(t *testing.T, sm *lifecycleStateMachine) {
	t.Helper()
	sm.mu.Lock()
	defer sm.mu.Unlock()
	for sm.state != lifecycleStateStopped {
		// Recheck after each wakeup; only the terminal state completes shutdown.
		sm.cond.Wait()
	}
}

func Test_lifecycleStateMachineWaitUntilStopped(t *testing.T) {
	sm := newLifecycleStateMachine()
	sm.mu.Lock()
	sm.state = lifecycleStateStarting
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
	require.NoError(t, sm.transitionState(lifecycleStateStopped))
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("waitUntilStopped did not return after the state machine stopped")
	}
}

func Test_lifecycleStateMachineCyclesWithoutRecursion(t *testing.T) {
	const cycles = 50000
	sm := newLifecycleStateMachine()
	sm.state = lifecycleStateStarting
	count := 0
	sm.registerTransitionFunc(lifecycleStateRunning, func() (lifecycleState, *lifecycleStateTransitionError) {
		count++
		if count >= cycles {
			return lifecycleStateStopping, nil
		}
		return lifecycleStateRecovering, nil
	})
	sm.registerTransitionFunc(lifecycleStateRecovering, func() (lifecycleState, *lifecycleStateTransitionError) {
		return lifecycleStateStarting, nil
	})
	sm.registerTransitionFunc(lifecycleStateStarting, func() (lifecycleState, *lifecycleStateTransitionError) {
		return lifecycleStateRunning, nil
	})
	sm.registerTransitionFunc(lifecycleStateStopping, func() (lifecycleState, *lifecycleStateTransitionError) {
		return lifecycleStateStopped, nil
	})

	require.NoError(t, sm.transitionStateInner(lifecycleStateRunning, nil))

	assert.Equal(t, cycles, count)
	assert.Equal(t, lifecycleStateStopped, sm.getState())
}

func Test_lifecycleStateMachineRegistryUsableWhileHookRuns(t *testing.T) {
	sm := newLifecycleStateMachine()
	sm.state = lifecycleStateStarting
	hookRunning := make(chan struct{})
	releaseHook := make(chan struct{})
	sm.registerTransitionFunc(lifecycleStateRunning, func() (lifecycleState, *lifecycleStateTransitionError) {
		close(hookRunning)
		<-releaseHook
		return lifecycleStateStopped, nil
	})
	done := make(chan error, 1)
	go func() { done <- sm.transitionState(lifecycleStateRunning) }()
	<-hookRunning

	registered := make(chan struct{})
	go func() {
		sm.registerTransitionFunc(lifecycleStateStopping, func() (lifecycleState, *lifecycleStateTransitionError) {
			return lifecycleStateStopped, nil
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

func Test_lifecycleStateMachineWaitForStateCtx(t *testing.T) {
	t.Run("returns when the target state is reached", func(t *testing.T) {
		sm := newLifecycleStateMachine()
		go func() {
			time.Sleep(10 * time.Millisecond)
			_ = sm.transitionState(lifecycleStateStarting)
		}()
		assert.NoError(t, sm.waitForStateCtx(context.Background(), lifecycleStateStarting))
	})

	t.Run("returns the context error when canceled", func(t *testing.T) {
		sm := newLifecycleStateMachine()
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		assert.ErrorIs(t, sm.waitForStateCtx(ctx, lifecycleStateRunning), context.DeadlineExceeded)
	})
}
