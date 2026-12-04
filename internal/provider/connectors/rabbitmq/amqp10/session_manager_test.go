// Copyright © 2026, SAS Institute Inc., Cary, NC, USA. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package amqp10

import (
	"context"
	"errors"
	"testing"

	"github.com/sassoftware/arke/internal/provider"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newTestSessionManager(ctx context.Context, state uint32) *SessionManager {
	bd := &BrokerDetails{ClientIdentifier: testSubscriptionClient}
	bd.setConnectionState(state)
	return &SessionManager{ctx: ctx, bd: bd}
}

func Test_SessionManager_preflight(t *testing.T) {
	tests := []struct {
		name         string
		connState    uint32
		disconnect   bool
		pending      sessionState
		pendingGen   uint64
		wantNext     sessionState
		wantDone     bool
		wantRegister bool
	}{
		{name: "client disconnect stops without registering", connState: provider.CONNECTED, disconnect: true, wantNext: sessionStateStopped, wantDone: true},
		{name: "connected continues", connState: provider.CONNECTED, wantRegister: true},
		{name: "closed stops", connState: provider.CLOSED, wantNext: sessionStateStopping, wantDone: true, wantRegister: true},
		{name: "disconnected stops", connState: provider.DISCONNECTED, wantNext: sessionStateStopping, wantDone: true, wantRegister: true},
		{name: "connecting recovers", connState: provider.CONNECTING, wantNext: sessionStateRecovering, wantDone: true, wantRegister: true},
		{name: "pending stopping wins", connState: provider.CONNECTED, pending: sessionStateStopping, wantNext: sessionStateStopping, wantDone: true, wantRegister: true},
		{name: "pending newer recovering is honoured", connState: provider.CONNECTED, pending: sessionStateRecovering, pendingGen: 100, wantNext: sessionStateRecovering, wantDone: true, wantRegister: true},
		{name: "pending stale recovering is ignored", connState: provider.CONNECTED, pending: sessionStateRecovering, pendingGen: 0, wantRegister: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newTestSessionManager(context.Background(), tt.connState)
			s.bd.ClientDisconnect.Store(tt.disconnect)
			if tt.pending != sessionStateNone {
				s.notify(tt.pending, tt.pendingGen)
			}
			registered := false

			next, done := s.preflight(func() { registered = true })

			assert.Equal(t, tt.wantNext, next)
			assert.Equal(t, tt.wantDone, done)
			assert.Equal(t, tt.wantRegister, registered)
		})
	}

	t.Run("snapshots connection generation", func(t *testing.T) {
		s := newTestSessionManager(context.Background(), provider.CONNECTING)
		s.bd.setConnectionState(provider.CONNECTED)

		_, done := s.preflight(nil)

		require.False(t, done)
		_, generation := s.bd.connectionSnapshot()
		assert.Equal(t, generation, s.connectionGeneration)
		assert.NotZero(t, s.connectionGeneration)
	})

	t.Run("registers before the snapshot", func(t *testing.T) {
		s := newTestSessionManager(context.Background(), provider.CONNECTED)
		var generationAtRegister uint64 = 99

		s.preflight(func() { generationAtRegister = s.connectionGeneration })

		assert.Zero(t, generationAtRegister, "register ran after connectionGeneration was set")
	})

	t.Run("not connected resets recovery state", func(t *testing.T) {
		s := newTestSessionManager(context.Background(), provider.CONNECTING)
		s.recoveryAttempts = 3
		s.lastRecoveryError = &sessionStateTransitionError{}

		next, done := s.preflight(nil)

		assert.True(t, done)
		assert.Equal(t, sessionStateRecovering, next)
		assert.Zero(t, s.recoveryAttempts)
		assert.Nil(t, s.lastRecoveryError)
	})

	t.Run("connected keeps recovery state", func(t *testing.T) {
		s := newTestSessionManager(context.Background(), provider.CONNECTED)
		s.recoveryAttempts = 3

		_, done := s.preflight(nil)

		assert.False(t, done)
		assert.Equal(t, 3, s.recoveryAttempts)
	})
}

func Test_SessionManager_waitForReconnect(t *testing.T) {
	connectedAfterWait := func(s *SessionManager) {
		s.bd.provider = waitForConnectProviderStub{wait: func(context.Context) bool { return true }}
	}

	t.Run("returns starting when connected", func(t *testing.T) {
		s := newTestSessionManager(context.Background(), provider.CONNECTED)
		connectedAfterWait(s)
		s.connectionGeneration = 0
		s.bd.setConnectionState(provider.CONNECTING)
		s.bd.setConnectionState(provider.CONNECTED)

		next, err := s.waitForReconnect(sessionNameConsumer, "")

		assert.Nil(t, err)
		assert.Equal(t, sessionStateStarting, next)
		assert.Equal(t, uint64(1), s.connectionGeneration)
		assert.Equal(t, 1, s.recoveryAttempts)
	})

	t.Run("stops on cancelled context", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		s := newTestSessionManager(ctx, provider.CONNECTED)

		next, err := s.waitForReconnect(sessionNameConsumer, "q")

		assert.Nil(t, err)
		assert.Equal(t, sessionStateStopping, next)
	})

	t.Run("stops on client disconnect", func(t *testing.T) {
		s := newTestSessionManager(context.Background(), provider.CONNECTED)
		s.bd.ClientDisconnect.Store(true)

		next, err := s.waitForReconnect(sessionNameConsumer, "q")

		assert.Nil(t, err)
		assert.Equal(t, sessionStateStopping, next)
	})

	t.Run("pending stopping event stops", func(t *testing.T) {
		s := newTestSessionManager(context.Background(), provider.CONNECTED)
		s.notify(sessionStateStopping, 0)

		next, err := s.waitForReconnect(sessionNameConsumer, "q")

		assert.Nil(t, err)
		assert.Equal(t, sessionStateStopping, next)
		assert.Zero(t, s.recoveryAttempts, "stopping is handled before counting an attempt")
	})

	t.Run("pending recovering event is dropped", func(t *testing.T) {
		s := newTestSessionManager(context.Background(), provider.CONNECTED)
		connectedAfterWait(s)
		s.notify(sessionStateRecovering, 5)

		next, err := s.waitForReconnect(sessionNameConsumer, "q")

		assert.Nil(t, err)
		assert.Equal(t, sessionStateStarting, next)
		state, _ := s.takePendingEvent()
		assert.Equal(t, sessionStateNone, state)
	})

	t.Run("attempts exhausted uses name and target", func(t *testing.T) {
		s := newTestSessionManager(context.Background(), provider.CONNECTED)
		s.recoveryAttempts = maxRecoveryAttempts - 1

		next, err := s.waitForReconnect(sessionNamePublisher, "")

		require.NotNil(t, err)
		assert.Equal(t, sessionStateStopping, next)
		assert.Equal(t, "publisher recovery attempts exhausted", err.msg)
		assert.Equal(t, sessionNamePublisher, err.name)
		assert.Empty(t, err.target)
		assert.Equal(t, testSubscriptionClient, err.clientIdentifier)
	})

	t.Run("attempts exhausted returns last recovery error", func(t *testing.T) {
		s := newTestSessionManager(context.Background(), provider.CONNECTED)
		s.recoveryAttempts = maxRecoveryAttempts - 1
		last := &sessionStateTransitionError{err: errors.New("boom"), name: sessionNameConsumer, target: "q"}
		s.lastRecoveryError = last

		next, err := s.waitForReconnect(sessionNameConsumer, "q")

		assert.Equal(t, sessionStateStopping, next)
		assert.Same(t, last, err)
	})

	t.Run("connection unavailable error carries name and target", func(t *testing.T) {
		s := newTestSessionManager(context.Background(), provider.CONNECTING)
		s.bd.provider = waitForConnectProviderStub{wait: func(context.Context) bool { return false }}

		next, err := s.waitForReconnect(sessionNameConsumer, "my-queue")

		require.NotNil(t, err)
		assert.Equal(t, sessionStateStopping, next)
		assert.Equal(t, "failed to recover broker connection", err.msg)
		assert.Equal(t, sessionNameConsumer, err.name)
		assert.Equal(t, "my-queue", err.target)
		assert.EqualError(t, err.err, "broker connection is unavailable")
	})

	t.Run("nil provider is treated as unavailable", func(t *testing.T) {
		s := newTestSessionManager(context.Background(), provider.CONNECTING)

		next, err := s.waitForReconnect(sessionNameConsumer, "q")

		require.NotNil(t, err)
		assert.Equal(t, sessionStateStopping, next)
	})

	t.Run("connection closed while waiting stops", func(t *testing.T) {
		s := newTestSessionManager(context.Background(), provider.CONNECTING)
		s.bd.provider = waitForConnectProviderStub{wait: func(context.Context) bool {
			s.bd.setConnectionState(provider.CLOSED)
			return true
		}}

		next, err := s.waitForReconnect(sessionNameConsumer, "q")

		require.NotNil(t, err)
		assert.Equal(t, sessionStateStopping, next)
	})
}
