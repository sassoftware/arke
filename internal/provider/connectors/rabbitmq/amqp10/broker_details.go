// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package amqp10

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	rabbitmqamqp "github.com/rabbitmq/rabbitmq-amqp-go-client/pkg/rabbitmqamqp"
	pb "github.com/sassoftware/arke/api"
	"github.com/sassoftware/arke/i18n"
	"github.com/sassoftware/arke/internal/provider"
	"github.com/sassoftware/arke/internal/util"

	"github.com/sassoftware/arke/internal/provider/connectors/amqp"
)

// BrokerDetails struct houses connection specific information for the broker
type BrokerDetails struct {
	amqp.CommonBrokerDetails
	ctx        context.Context
	cancel     context.CancelFunc
	provider   provider.Provider
	mgmtClient amqp.ManagementClientShim
	Env        rabbitMQAMQP10EnvironmentShim

	Connection rabbitMQAMQP10ConnectionShim

	// TODO: Issue 216 - Create streamConnectionShim
	// StreamConnection streamConnectionShim

	stateChannel chan *rabbitmqamqp.StateChanged
	// consumerSessionManagers holds *ConsumerSessionManager values by subscriptionKey.
	consumerSessionManagers *util.ConcurrentMap

	publisherMu             sync.Mutex
	publisherSessionManager *PublisherSessionManager

	// Lock order: bd.Lock, then publisherMu, then manager locks, then a manager's transitionMu.
	lifecycleMu sync.Mutex
	generation  uint64

	tlsSkipVerify bool
	tlsConfig     *tls.Config
	consumed      atomic.Int64
	produced      atomic.Int64
	tlsEnabled    bool

	// TODO: Issue 204 - used by connection watcher and connection cleaner
	shutdownChan chan struct{}
	shutdownOnce sync.Once

	// watcherWG tracks the connectionWatcher goroutine so callers (notably
	// tests) can wait for it to exit after a Disconnect, rather than letting
	// it outlive the connection.
	watcherWG sync.WaitGroup
}

// TODO: Issue 204 - implement connection watcher to handle state changes and reconnections. See https://github.com/rabbitmq/rabbitmq-amqp-go-client/blob/101a3222e9e3b440b815286c1e5635595817fb6f/docs/examples/reliable/reliable.go#L80 for an example of how this should be implemented. See https://github.com/sassoftware/arke/blob/d386f6817d75e3e4964fe924345e1b6b5e243953/internal/provider/connectors/amqp091/amqp091.go#L1851-L1852 for existing logic to be handled. Below is a bare minimum for testing, so save the review for issue 204.
func (bd *BrokerDetails) watchConnection() {
	for {
		select {
		case <-bd.shutdownChan:
			return
		case change, ok := <-bd.stateChannel:
			if !ok || change == nil || change.To == nil {
				return
			}
			util.Logger.Info(i18n.ConnectionStateChanged, bd.ClientIdentifier, change.String())

			switch to := change.To.(type) {
			case *rabbitmqamqp.StateOpen:
				// Sessions in Recovering wait for CONNECTED themselves.
				bd.setConnectionState(provider.CONNECTED)
			case *rabbitmqamqp.StateReconnecting:
				generation := bd.setConnectionState(provider.CONNECTING)
				bd.notifySessionManagers(sessionStateRecovering, generation)
			case *rabbitmqamqp.StateClosed:
				if isRecoverableClose(to.GetError()) {
					generation := bd.setConnectionState(provider.CONNECTING)
					bd.notifySessionManagers(sessionStateRecovering, generation)
					continue
				}
				bd.setConnectionState(provider.CLOSED)
				bd.notifySessionManagers(sessionStateStopping, 0)
				return
			case *rabbitmqamqp.StateClosing:
				bd.setConnectionState(provider.CLOSED)
				bd.notifySessionManagers(sessionStateStopping, 0)
				return
			}
		}
	}
}

// isRecoverableClose reports whether the client library will reconnect after a
// Closed event; it emits Closed(err) before Reconnecting on an unexpected drop.
func isRecoverableClose(err error) bool {
	return err != nil && !errors.Is(err, rabbitmqamqp.ErrMaxReconnectAttemptsReached)
}

// setConnectionState stores the state and returns the reconnect generation. The
// generation advances once per reconnect cycle, not for each CONNECTING event.
func (bd *BrokerDetails) setConnectionState(state uint32) uint64 {
	bd.lifecycleMu.Lock()
	defer bd.lifecycleMu.Unlock()
	if state == provider.CONNECTING && bd.State.Load() != provider.CONNECTING {
		bd.generation++
	}
	bd.State.Store(state)
	return bd.generation
}

// connectionSnapshot returns the current connection state and the reconnect generation.
func (bd *BrokerDetails) connectionSnapshot() (uint32, uint64) {
	bd.lifecycleMu.Lock()
	defer bd.lifecycleMu.Unlock()
	return bd.State.Load(), bd.generation
}

func (bd *BrokerDetails) subscribe(ctx context.Context, source *pb.Source, mc chan<- *pb.Message) error {
	bd.IncrementStreamCount()
	defer bd.DecrementStreamCount()

	s := &ConsumerSessionManager{
		SessionManager: SessionManager{
			ctx:   ctx,
			bd:    bd,
			state: newSessionStateMachine(),
		},
		source:    source,
		messageCh: mc,
	}
	s.configureStateTransitions()
	err := s.state.transitionState(sessionStateStarting)
	if err != nil {
		util.Logger.Debugf("failed to initialize subscription state to starting: %v", err)
		return err
	}
	return nil
}

// notifySessionManagers forwards a connection state change to every session manager.
func (bd *BrokerDetails) notifySessionManagers(newState sessionState, generation uint64) {
	if bd.consumerSessionManagers != nil {
		for _, name := range bd.consumerSessionManagers.GetList() {
			m, ok := bd.consumerSessionManagers.Get(name)
			if !ok {
				continue
			}
			if n, ok := m.(sessionNotifier); ok && n != nil {
				n.notify(newState, generation)
			}
		}
	}
	if p := bd.currentPublisherSessionManager(); p != nil {
		p.notify(newState, generation)
	}
}

// acquirePublisher returns a handle for the shared publisher, creating and
// starting the manager on first use. The manager runs on bd.ctx, never the
// caller's ctx, so one stream ending cannot stop the publisher for the others.
func (bd *BrokerDetails) acquirePublisher(ctx context.Context) (*publisherHandle, error) {
	// A manager that stops between get-or-create and the wait gets one retry.
	var err error
	for range 2 {
		var p *PublisherSessionManager
		if p, err = bd.getOrCreatePublisherSessionManager(); err != nil {
			return nil, err
		}
		var h *publisherHandle
		if h, err = p.waitHandle(ctx); err == nil {
			return h, nil
		}
		if !errors.Is(err, errPublisherManagerStopped) {
			return nil, err
		}
	}
	return nil, err
}

// getOrCreatePublisherSessionManager returns the registered manager or starts a
// new one, replacing a manager that has already stopped.
func (bd *BrokerDetails) getOrCreatePublisherSessionManager() (*PublisherSessionManager, error) {
	bd.Lock()
	defer bd.Unlock()
	state := bd.State.Load()
	if bd.ClientDisconnect.Load() || state == provider.CLOSED || state == provider.DISCONNECTED ||
		(bd.ctx != nil && bd.ctx.Err() != nil) {
		return nil, errPublisherUnavailable
	}

	bd.publisherMu.Lock()
	defer bd.publisherMu.Unlock()
	if p := bd.publisherSessionManager; p != nil && !p.isStopped() {
		return p, nil
	}
	p := newPublisherSessionManager(bd)
	bd.publisherSessionManager = p
	// running() blocks inside the transition, so it needs its own goroutine.
	go func() {
		if err := p.state.transitionState(sessionStateStarting); err != nil {
			util.Logger.Debugf("publisher session manager ended: %v", err)
		}
		p.markStopped()
	}()
	return p, nil
}

func (bd *BrokerDetails) currentPublisherSessionManager() *PublisherSessionManager {
	bd.publisherMu.Lock()
	defer bd.publisherMu.Unlock()
	return bd.publisherSessionManager
}

// registerPublisherSessionManager records p unless a manager is already registered.
func (bd *BrokerDetails) registerPublisherSessionManager(p *PublisherSessionManager) {
	bd.publisherMu.Lock()
	defer bd.publisherMu.Unlock()
	if bd.publisherSessionManager == nil {
		bd.publisherSessionManager = p
	}
}

// clearPublisherSessionManager unregisters p only if it is still the registered
// manager, so a late Stopping cannot remove a newer one.
func (bd *BrokerDetails) clearPublisherSessionManager(p *PublisherSessionManager) {
	bd.publisherMu.Lock()
	defer bd.publisherMu.Unlock()
	if bd.publisherSessionManager == p {
		bd.publisherSessionManager = nil
	}
}

// connection returns the current connection, or nil after disconnect. Reads go
// through bd's lock because disconnect() clears the field concurrently.
func (bd *BrokerDetails) connection() rabbitMQAMQP10ConnectionShim {
	bd.Lock()
	defer bd.Unlock()
	return bd.Connection
}

func (bd *BrokerDetails) exchangeExists(name string) bool {
	return bd.EntityTracker().ExchangeExists(name)
}

func (bd *BrokerDetails) queueExists(name string) bool {
	return bd.EntityTracker().QueueExists(name)
}

func (bd *BrokerDetails) disconnect() {
	bd.Lock()
	defer bd.Unlock()
	defer func() {
		if bd.cancel != nil {
			bd.cancel()
		}
	}()

	// A CLOSED broker can still hold a connection the library reconnected.
	if state := bd.State.Load(); bd.Connection == nil && (state == provider.DISCONNECTED || state == provider.CLOSED) {
		return
	}
	bd.notifySessionManagers(sessionStateStopping, 0)

	bd.ClientDisconnect.Store(true)

	if bd.shutdownChan != nil {
		bd.shutdownOnce.Do(func() {
			close(bd.shutdownChan)
		})
	}

	// We don't call bd.Env.Close because all it does is close the connection, and
	// we have a connection shim. The shim will do other stuff in addition to closing
	// the actual connection.
	if bd.Connection != nil {
		err := bd.Connection.Close(bd.ctx)
		if err != nil {
			util.Logger.Warn(i18n.ErrorClosingConnection, bd.ClientIdentifier, err.Error())
		}
		bd.Connection = nil
	}

	bd.setConnectionState(provider.DISCONNECTED)
	util.Logger.Info(i18n.ClientDisconnect, bd.ClientIdentifier)
}

func (bd *BrokerDetails) getStreamOrQueueStats(source *pb.Source) *pb.SourceStats {
	// stats := &pb.SourceStats{
	// 	MessageCount:  0,
	// 	ConsumerCount: 0,
	// 	LastOffset:    0,
	// 	CurrentOffset: 0,
	// 	Name:          providerName, <- we don't use this in 091
	// 	PublishRate:   0,
	// 	DeliverRate:   0,
	// }

	queue := amqp.SourceName(source)
	vhost := amqp.GetVhost(bd.ConnectionConfig)
	stats := bd.mgmtClient.SourceStats(vhost, queue)
	// TODO: Issue 220/221 - Handle stream-specific stats
	return stats
}

// publishStats is all a publisherHandle needs from the broker connection.
type publishStats interface {
	ClientID() string
	RecordPublished()
}

// ClientID returns the identifier of the client that owns this connection.
func (bd *BrokerDetails) ClientID() string {
	return bd.ClientIdentifier
}

// RecordPublished counts a message the broker accepted.
func (bd *BrokerDetails) RecordPublished() {
	bd.produced.Add(1)
}

// publish serves one provider.Publish call. The server expects exactly one
// errChan value per message, so every received message ends in one errChan write
// or in a returned error (which the server forwards itself). Never both.
func (h *publisherHandle) publish(ctx context.Context, messageChannel <-chan *pb.Message, errChan chan<- *pb.Error) *pb.Error {
	cycleEnded := &pb.Error{Message: errMsgPublisherClosed, IsFatal: true}
	callback := h.resultCallback()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-h.down:
			return cycleEnded
		case msg := <-messageChannel:
			if msg == nil {
				return nil
			}
			amqpMsg, perr := buildPublishMessage(msg)
			if perr == nil {
				// The stream ctx only bounds the in-flight slot and the
				// confirmation wait; the callback never touches errChan.
				if err := h.publisher.PublishAsync(ctx, amqpMsg, callback); err != nil {
					if ctx.Err() != nil {
						return nil
					}
					h.manager.reportFailure(h, err)
					return &pb.Error{Message: err.Error(), IsFatal: true}
				}
			}
			select {
			case errChan <- perr:
			case <-ctx.Done():
				return nil
			case <-h.down:
				return cycleEnded
			}
		}
	}
}

// resultCallback handles broker outcomes after the stream loop has moved
// on, so it only logs and counts.
func (h *publisherHandle) resultCallback() rabbitmqamqp.PublishAsyncCallback {
	clientID := h.stats.ClientID()
	return func(result *rabbitmqamqp.PublishResult, err error) {
		if err != nil {
			if !errors.Is(err, context.Canceled) {
				util.Logger.Warn(i18n.ClientPublishError, err.Error(), clientID)
				h.manager.reportFailure(h, err)
			}
			return
		}
		switch outcome := result.Outcome.(type) {
		case *rabbitmqamqp.StateAccepted:
			h.stats.RecordPublished()
			util.Logger.Trace(i18n.ClientPublished, clientID)
		case *rabbitmqamqp.StateRejected:
			reason := "message rejected by broker"
			if result.MessageRejectedError != nil {
				reason = fmt.Sprintf("%s: %v", reason, result.MessageRejectedError)
			} else if outcome.Error != nil {
				reason = fmt.Sprintf("%s: %v", reason, outcome.Error)
			}
			util.Logger.Warn(i18n.ClientPublishError, reason, clientID)
		case *rabbitmqamqp.StateReleased:
			util.Logger.Warn(i18n.ClientPublishError, "message released by broker", clientID)
		default:
			util.Logger.Warn(i18n.ClientPublishError, fmt.Sprintf("unexpected publish outcome %T", outcome), clientID)
		}
	}
}
