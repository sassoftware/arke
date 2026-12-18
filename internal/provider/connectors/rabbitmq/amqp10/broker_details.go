// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package amqp10

import (
	"context"
	"crypto/tls"
	"errors"
	"sync"
	"sync/atomic"

	rabbitmqamqp "github.com/rabbitmq/rabbitmq-amqp-go-client/pkg/rabbitmqamqp"
	pb "github.com/sassoftware/arke/api"
	"github.com/sassoftware/arke/i18n"
	"github.com/sassoftware/arke/internal/provider"
	rabbitstream "github.com/sassoftware/arke/internal/provider/connectors/rabbitmq/stream"
	"github.com/sassoftware/arke/internal/util"

	"github.com/sassoftware/arke/internal/provider/connectors/amqp"
)

// BrokerDetails struct houses connection specific information for the broker
type BrokerDetails struct {
	amqp.CommonBrokerDetails
	ctx              context.Context
	cancel           context.CancelFunc
	provider         provider.Provider
	mgmtClient       amqp.ManagementClientShim
	Env              rabbitMQAMQP10EnvironmentShim
	StreamConnection rabbitstream.Connection

	Connection rabbitMQAMQP10ConnectionShim

	// TODO: Issue 199 - do we need to shim the publisher?
	// 		publisher needs to check connection lifecycle state before doing
	// 		anything, so probably need a shim.
	// 		RetryPublisher

	// TODO: Issue 199 - it's not clear that pubChannelCtx/pubChannelCancel will
	// 		be needed given how connections are managed.
	// Ctx used by both pubChannels and pubPCChannels
	// pubChannelCtx context.Context

	// Ctx cancellation function used by both pubChannels and pubPCChannels
	// pubChannelCancel context.CancelFunc

	// TODO: Issue 199 - consider if blocking pool is the right approach for
	//		managing publishers.
	// pubChannels   *util.BlockingPool
	// pubPCChannels *util.BlockingPool

	// TODO: Issue 216 - Create streamConnectionShim
	// StreamConnection streamConnectionShim

	stateChannel chan *rabbitmqamqp.StateChanged
	// consumerSessionManagers holds *ConsumerSessionManager values by subscriptionKey.
	consumerSessionManagers *util.ConcurrentMap
	// delayedRetryQueues records quorum queues whose declarations enable broker-side delayed retry.
	delayedRetryQueues *util.ConcurrentMap
	// Lock order: bd.Lock, then manager locks, then a manager's transitionMu.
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

func (bd *BrokerDetails) setDelayedRetryEnabled(queueName string, enabled bool) {
	bd.Lock()
	if bd.delayedRetryQueues == nil {
		bd.delayedRetryQueues = util.NewConcurrentMap()
	}
	queues := bd.delayedRetryQueues
	bd.Unlock()
	queues.Add(queueName, enabled)
}

func (bd *BrokerDetails) isDelayedRetryEnabled(queueName string) bool {
	bd.Lock()
	queues := bd.delayedRetryQueues
	bd.Unlock()
	if queues == nil {
		return false
	}
	enabled, ok := queues.Get(queueName)
	return ok && enabled == true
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
				// Consumer managers in Recovering wait for CONNECTED themselves.
				bd.setConnectionState(provider.CONNECTED)
			case *rabbitmqamqp.StateReconnecting:
				generation := bd.setConnectionState(provider.CONNECTING)
				bd.notifySessionManagers(lifecycleStateRecovering, generation)
			case *rabbitmqamqp.StateClosed:
				if isRecoverableClose(to.GetError()) {
					generation := bd.setConnectionState(provider.CONNECTING)
					bd.notifySessionManagers(lifecycleStateRecovering, generation)
					continue
				}
				bd.setConnectionState(provider.CLOSED)
				bd.notifySessionManagers(lifecycleStateStopping, 0)
				return
			case *rabbitmqamqp.StateClosing:
				bd.setConnectionState(provider.CLOSED)
				bd.notifySessionManagers(lifecycleStateStopping, 0)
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
			state: newLifecycleStateMachine(),
		},
		source:    source,
		messageCh: mc,
	}
	s.configureStateTransitions()
	err := s.state.transitionState(lifecycleStateStarting)
	if err != nil {
		util.Logger.Debugf("failed to initialize subscription state to starting: %v", err)
		return err
	}
	return nil
}

// notifySessionManagers forwards a connection state change to every session manager.
func (bd *BrokerDetails) notifySessionManagers(newState lifecycleState, generation uint64) {
	if bd.consumerSessionManagers == nil {
		return
	}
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
	bd.notifySessionManagers(lifecycleStateStopping, 0)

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
	if bd.StreamConnection != nil {
		if err := bd.StreamConnection.Close(); err != nil {
			util.Logger.Debugf("failed to close stream connection for client %s: %v", bd.ClientIdentifier, err)
		}
		bd.StreamConnection = nil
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
