// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package amqp10

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	goamqp "github.com/Azure/go-amqp"
	ramqp "github.com/rabbitmq/rabbitmq-amqp-go-client/pkg/rabbitmqamqp"
	pb "github.com/sassoftware/arke/api"
	"github.com/sassoftware/arke/i18n"
	"github.com/sassoftware/arke/internal/provider/connectors/amqp"
	"github.com/sassoftware/arke/internal/util"
)

const consumerCloseTimeout = 5 * time.Second

// consumerStableDuration is how long a consumer must survive before a later
// failure is treated as a new problem instead of part of an ongoing flap.
// Resetting on NewConsumer success alone would let a consumer that dies on
// every attach retry forever.
var consumerStableDuration = 30 * time.Second

var rabbitMQVersionPattern = regexp.MustCompile(`(\d+)\.(\d+)\.(\d+)`)

// consumerSession owns a consumer and the worker goroutine receiving from it.
type consumerSession struct {
	consumer        rabbitMQAMQP10ConsumerShim
	queueName       string
	startedAt       time.Time
	incoming        chan ramqp.IDeliveryContext
	receiveErrors   chan error
	deliveryTimeout <-chan struct{}
	cancel          context.CancelFunc
	receiveWG       sync.WaitGroup
}

// ConsumerSessionManager runs one consumer on top of the shared SessionManager.
type ConsumerSessionManager struct {
	SessionManager
	source          *pb.Source
	messageCh       chan<- *pb.Message
	session         *consumerSession
	deliveryIndexMu sync.Mutex
	// The release callback and Receive can expose different Message pointers for
	// one delivery. DeliveryTag is preserved by the client's message copy and
	// uniquely identifies unsettled deliveries on this consumer link.
	deliveryUUIDByTag map[string]string
	// Releases can arrive before Receive's buffered delivery is registered.
	releasedDeliveryTags map[string]struct{}
}

// activeDelivery lets consumer teardown remove only handles owned by one consumer.
type activeDelivery struct {
	subscription        *ConsumerSessionManager
	delivery            ramqp.IDeliveryContext
	delayedRetryEnabled bool
}

func newActiveDelivery(subscription *ConsumerSessionManager, delivery ramqp.IDeliveryContext, delayedRetryEnabled bool) activeDelivery {
	if delivery == nil {
		return activeDelivery{
			subscription:        subscription,
			delayedRetryEnabled: delayedRetryEnabled,
		}
	}
	settlement := &atomic.Bool{}
	return activeDelivery{
		subscription:        subscription,
		delivery:            &settlementDeliveryContext{IDeliveryContext: delivery, settlement: settlement},
		delayedRetryEnabled: delayedRetryEnabled,
	}
}

var errSettlementInProgress = errors.New("settlement already in progress")
var errDeliveryReleased = errors.New("broker released a delivery after acknowledgement timeout")

// settlementDeliveryContext gates every disposition through the same atomic
// claim. This also protects an Ack implementation that calls Accept directly.
type settlementDeliveryContext struct {
	ramqp.IDeliveryContext
	settlement *atomic.Bool
}

func (delivery *settlementDeliveryContext) settle(settle func() error) error {
	if !delivery.settlement.CompareAndSwap(false, true) {
		return errSettlementInProgress
	}
	err := settle()
	if err != nil {
		delivery.settlement.Store(false)
	}
	return err
}

func (delivery *settlementDeliveryContext) Accept(ctx context.Context) error {
	return delivery.settle(func() error { return delivery.IDeliveryContext.Accept(ctx) })
}

func (delivery *settlementDeliveryContext) Discard(ctx context.Context, e *goamqp.Error) error {
	return delivery.settle(func() error { return delivery.IDeliveryContext.Discard(ctx, e) })
}

func (delivery *settlementDeliveryContext) DiscardWithAnnotations(ctx context.Context, annotations goamqp.Annotations) error {
	return delivery.settle(func() error { return delivery.IDeliveryContext.DiscardWithAnnotations(ctx, annotations) })
}

func (delivery *settlementDeliveryContext) Requeue(ctx context.Context) error {
	return delivery.settle(func() error { return delivery.IDeliveryContext.Requeue(ctx) })
}

func (delivery *settlementDeliveryContext) RequeueWithAnnotations(ctx context.Context, annotations goamqp.Annotations) error {
	return delivery.settle(func() error { return delivery.IDeliveryContext.RequeueWithAnnotations(ctx, annotations) })
}

func (delivery *settlementDeliveryContext) RequeueWithAnnotationsAndDeliveryFailed(ctx context.Context, annotations goamqp.Annotations, deliveryFailed bool) error {
	return delivery.settle(func() error {
		return delivery.IDeliveryContext.RequeueWithAnnotationsAndDeliveryFailed(ctx, annotations, deliveryFailed)
	})
}

func (delivery *settlementDeliveryContext) DelayRetry(ctx context.Context, delay time.Duration, deliveryFailed bool) error {
	return delivery.settle(func() error { return delivery.IDeliveryContext.DelayRetry(ctx, delay, deliveryFailed) })
}

func (s *ConsumerSessionManager) configureStateTransitions() {
	s.state.registerTransitionFunc(lifecycleStateStarting, s.starting)
	s.state.registerTransitionFunc(lifecycleStateRunning, s.running)
	s.state.registerTransitionFunc(lifecycleStateRecovering, s.recovering)
	s.state.registerTransitionFunc(lifecycleStateStopping, s.stopping)
}

func (s *ConsumerSessionManager) starting() (lifecycleState, *lifecycleStateTransitionError) {
	register := func() { s.bd.consumerSessionManagers.Add(subscriptionKey(s.source), s) }
	if next, done := s.preflight(register); done {
		return next, nil
	}

	queueName := amqp.SourceName(s.source)
	consumer, deliveryTimeout, next, transitionErr := s.createConsumer(queueName)
	if consumer == nil {
		return next, transitionErr
	}
	s.session = s.startReceiving(consumer, queueName, deliveryTimeout)
	return lifecycleStateRunning, nil
}

func (s *ConsumerSessionManager) running() (lifecycleState, *lifecycleStateTransitionError) {
	if s.session == nil {
		return lifecycleStateRecovering, nil
	}
	return s.consume(s.session)
}

// releaseSession tears down the current consumer session, if any. It is safe to
// call repeatedly.
func (s *ConsumerSessionManager) releaseSession() {
	session := s.session
	if session == nil {
		return
	}
	s.session = nil
	s.closeConsumer(session)
}

// createConsumer creates an AMQP 1.0 consumer and returns its delivery-release
// event channel. If creation fails, it returns a nil consumer, the state to
// enter next, and any transition error.
func (s *ConsumerSessionManager) createConsumer(queueName string) (rabbitMQAMQP10ConsumerShim, <-chan struct{}, lifecycleState, *lifecycleStateTransitionError) {
	linkName := fmt.Sprintf("%s-consumer-%s", s.bd.ClientIdentifier, queueName)
	deliveryTimeoutBuffer := int(s.source.GetPrefetchCount())
	if deliveryTimeoutBuffer <= 0 {
		deliveryTimeoutBuffer = 256
	}
	deliveryTimeout := make(chan struct{}, deliveryTimeoutBuffer)
	conn := s.bd.connection()
	if conn == nil {
		// disconnect() clears the connection, so there is nothing to consume from.
		return nil, deliveryTimeout, lifecycleStateStopping, nil
	}
	opts := &ramqp.ConsumerOptions{
		ReceiverLinkName: linkName,
		Id:               linkName,

		// Note that 0 means 256 credits, not unlimited as in amqp091
		InitialCredits: s.source.GetPrefetchCount(),
		SettleStrategy: ramqp.ExplicitSettle,
	}
	// The client rejects these callbacks for RabbitMQ versions before 4.3.
	// Leave them unset on older or unknown versions so consumer creation remains
	// compatible; timeout-release handling is available on 4.3 and later.
	if rabbitMQSupportsDeliveryRelease(conn.Properties()) {
		if s.source.GetSingleActiveConsumer() {
			opts.SingleActiveConsumerStateChanged = func(consumer *ramqp.Consumer, isActive bool) {
				queue, _ := consumer.GetQueue()
				logger.Debugf("SAC state changed for consumerID %s on queue %s: active=%v", consumer.Id(), queue, isActive)
			}
		}
		opts.OnDeliveryRelease = func(_ ramqp.IDeliveryContext, message *goamqp.Message) {
			// The client dispatches this callback asynchronously. The delivery may
			// already have been settled through Arke's active delivery by the time
			// this callback starts, so do not issue a second disposition here.
			// Closing and recreating this consumer link releases any remaining
			// unsettled deliveries for broker redelivery.
			tag, hasTag := deliveryTagKey(message)
			s.markUnregisteredRelease(tag, hasTag)
			util.Logger.Warn(i18n.ClientAckError, fmt.Sprintf("acknowledgement timed out for queue %s; recreating consumer", queueName), s.bd.ClientIdentifier)
			select {
			case deliveryTimeout <- struct{}{}:
			case <-s.ctx.Done():
			}
		}
	}
	consumer, err := conn.NewConsumer(s.ctx, queueName, opts)
	if err != nil {
		if s.ctx.Err() != nil || s.bd.ClientDisconnect.Load() {
			return nil, deliveryTimeout, lifecycleStateStopping, nil
		}
		s.lastRecoveryError = &lifecycleStateTransitionError{
			name:             "consumer",
			err:              err,
			msg:              "an error occurred while creating the consumer",
			target:           queueName,
			clientIdentifier: s.bd.ClientIdentifier,
		}
		return nil, deliveryTimeout, lifecycleStateRecovering, nil
	}
	if consumer == nil {
		return nil, deliveryTimeout, lifecycleStateStopping, &lifecycleStateTransitionError{
			name:             "consumer",
			err:              errors.New("connection returned a nil consumer"),
			msg:              "failed to create consumer",
			target:           queueName,
			clientIdentifier: s.bd.ClientIdentifier,
		}
	}
	return consumer, deliveryTimeout, lifecycleStateNone, nil
}

func rabbitMQSupportsDeliveryRelease(properties map[string]any) bool {
	version, ok := properties["version"].(string)
	if !ok {
		return false
	}
	parts := rabbitMQVersionPattern.FindStringSubmatch(version)
	if len(parts) != 4 {
		return false
	}
	major, err := strconv.Atoi(parts[1])
	if err != nil {
		return false
	}
	minor, err := strconv.Atoi(parts[2])
	if err != nil {
		return false
	}
	return major > 4 || (major == 4 && minor >= 3)
}

func (s *ConsumerSessionManager) startReceiving(consumer rabbitMQAMQP10ConsumerShim, queueName string, deliveryTimeout <-chan struct{}) *consumerSession {
	ctx, cancel := context.WithCancel(s.ctx)
	session := &consumerSession{
		consumer:        consumer,
		queueName:       queueName,
		startedAt:       time.Now(),
		incoming:        make(chan ramqp.IDeliveryContext, 1),
		receiveErrors:   make(chan error, 1),
		deliveryTimeout: deliveryTimeout,
		cancel:          cancel,
	}
	session.receiveWG.Add(1)
	go session.receiveLoop(ctx)
	return session
}

func (cs *consumerSession) receiveLoop(ctx context.Context) {
	defer cs.receiveWG.Done()
	for {
		if ctx.Err() != nil {
			return
		}
		delCtx, err := cs.consumer.Receive(ctx)
		if err != nil {
			select {
			case cs.receiveErrors <- err:
			case <-ctx.Done():
			}
			return
		}
		select {
		case cs.incoming <- delCtx:
		case <-ctx.Done():
			return
		}
	}
}

func (s *ConsumerSessionManager) closeConsumer(session *consumerSession) {
	session.cancel()
	session.receiveWG.Wait()
	closeCtx, closeCancel := context.WithTimeout(context.Background(), consumerCloseTimeout)
	defer closeCancel()
	if err := session.consumer.Close(closeCtx); err != nil {
		util.Logger.Warn(i18n.ConsumerCloseError, s.bd.ClientIdentifier, session.queueName, err.Error())
	}
	s.cleanupActiveDeliveries()
}

func (s *ConsumerSessionManager) recoverFromReceiveError(session *consumerSession, err error) lifecycleState {
	if s.ctx.Err() != nil || s.bd.ClientDisconnect.Load() {
		return lifecycleStateStopping
	}
	util.Logger.Error(i18n.ConsumerReceiveError, s.bd.ClientIdentifier, session.queueName, err.Error())
	if time.Since(session.startedAt) >= consumerStableDuration {
		s.resetRecovery()
	}
	s.lastRecoveryError = &lifecycleStateTransitionError{
		name:             "consumer",
		err:              err,
		msg:              "an error occurred while receiving a message",
		target:           session.queueName,
		clientIdentifier: s.bd.ClientIdentifier,
	}
	return lifecycleStateRecovering
}

// consume runs until a connection event, receive failure, or cancellation ends
// the consumer, and returns the state to enter next.
func (s *ConsumerSessionManager) consume(session *consumerSession) (lifecycleState, *lifecycleStateTransitionError) {
	events := s.events()
	for {
		select {
		case <-s.ctx.Done():
			util.Logger.Info(i18n.ConsumerSessionManagerCtxCanceledStopping, s.bd.ClientIdentifier)
			return lifecycleStateStopping, nil
		case <-events:
			if next := s.takeEventAfter(s.connectionGeneration); next != lifecycleStateNone {
				s.resetRecoveryIfRecovering(next)
				return next, nil
			}
		case err := <-session.receiveErrors:
			return s.recoverFromReceiveError(session, err), nil
		case <-session.deliveryTimeout:
			return s.recoverFromDeliveryRelease(session), nil
		case delCtx := <-session.incoming:
			if next, leave := s.deliver(session, delCtx, events); leave {
				return next, nil
			}
		}
	}
}

// deliver forwards one delivery to the subscriber. It reports leave=true with
// the next state when the subscription must stop forwarding.
func (s *ConsumerSessionManager) deliver(session *consumerSession, delCtx ramqp.IDeliveryContext, events <-chan struct{}) (next lifecycleState, leave bool) {
	m := delCtxToMessage(delCtx, s.source)
	if m == nil {
		return lifecycleStateNone, false
	}
	active := newActiveDelivery(s, delCtx, s.bd.isDelayedRetryEnabled(amqp.SourceName(s.source)))
	if !s.addActiveDelivery(m.Uuid, active) {
		return lifecycleStateNone, false
	}
	for {
		select {
		case s.messageCh <- m:
			util.Logger.Debugf("message forwarded to channel: %s", m.Uuid)
			s.bd.consumed.Add(1)
			s.resetRecovery()
			return lifecycleStateNone, false
		case err := <-session.receiveErrors:
			return s.recoverFromReceiveError(session, err), true
		case <-session.deliveryTimeout:
			return s.recoverFromDeliveryRelease(session), true
		case <-events:
			// A wake-up can outlive its event, so keep forwarding when none is pending.
			if next := s.takeEventAfter(s.connectionGeneration); next != lifecycleStateNone {
				s.deleteActiveDelivery(m.Uuid, active)
				s.resetRecoveryIfRecovering(next)
				return next, true
			}
		case <-s.ctx.Done():
			util.Logger.Info(i18n.ConsumerSessionManagerCtxCanceledWhileFwd, s.bd.ClientIdentifier)
			s.deleteActiveDelivery(m.Uuid, active)
			return lifecycleStateStopping, true
		}
	}
}

// recoverFromDeliveryRelease closes the consumer link after the broker reports
// a released delivery. This avoids settling the same delivery both through an
// application Ack/Nack and the asynchronous timeout callback; link close lets
// RabbitMQ redeliver any remaining unsettled deliveries.
func (s *ConsumerSessionManager) recoverFromDeliveryRelease(session *consumerSession) lifecycleState {
	if time.Since(session.startedAt) >= consumerStableDuration {
		s.resetRecovery()
	}
	s.lastRecoveryError = &lifecycleStateTransitionError{
		name:             "consumer",
		err:              errDeliveryReleased,
		msg:              "recreating consumer after delivery release",
		target:           session.queueName,
		clientIdentifier: s.bd.ClientIdentifier,
	}
	return lifecycleStateRecovering
}

func deliveryTagKey(message *goamqp.Message) (string, bool) {
	if message == nil || message.DeliveryTag == nil {
		return "", false
	}
	return string(message.DeliveryTag), true
}

// markUnregisteredRelease prevents Receive from forwarding a timed-out delivery
// that was already queued before its release callback ran. The consumer is
// recreated after the accompanying event, which clears these markers.
func (s *ConsumerSessionManager) markUnregisteredRelease(tag string, hasTag bool) {
	if !hasTag {
		return
	}
	s.deliveryIndexMu.Lock()
	defer s.deliveryIndexMu.Unlock()
	if _, registered := s.deliveryUUIDByTag[tag]; registered {
		return
	}
	if s.releasedDeliveryTags == nil {
		s.releasedDeliveryTags = make(map[string]struct{})
	}
	s.releasedDeliveryTags[tag] = struct{}{}
}

func (s *ConsumerSessionManager) addActiveDelivery(uuid string, delivery activeDelivery) bool {
	s.deliveryIndexMu.Lock()
	defer s.deliveryIndexMu.Unlock()
	if delivery.delivery != nil {
		if tag, hasTag := deliveryTagKey(delivery.delivery.Message()); hasTag {
			if _, wasReleased := s.releasedDeliveryTags[tag]; wasReleased {
				delete(s.releasedDeliveryTags, tag)
				return false
			}
		}
	}

	// UUIDs are expected to be unique, but clear an old index entry if one is
	// replaced before installing the new active delivery.
	if value, ok := s.bd.ActiveMessages.Get(uuid); ok {
		if previous, ok := value.(activeDelivery); ok && previous.subscription == s && previous.delivery != nil {
			if previousTag, hasTag := deliveryTagKey(previous.delivery.Message()); hasTag && s.deliveryUUIDByTag[previousTag] == uuid {
				delete(s.deliveryUUIDByTag, previousTag)
			}
		}
	}

	s.bd.ActiveMessages.Add(uuid, delivery)
	if delivery.delivery == nil {
		return true
	}
	if tag, hasTag := deliveryTagKey(delivery.delivery.Message()); hasTag {
		if s.deliveryUUIDByTag == nil {
			s.deliveryUUIDByTag = make(map[string]string)
		}
		s.deliveryUUIDByTag[tag] = uuid
	}
	return true
}

func (s *ConsumerSessionManager) deleteActiveDelivery(uuid string, delivery activeDelivery) {
	s.deliveryIndexMu.Lock()
	defer s.deliveryIndexMu.Unlock()

	if delivery.delivery != nil {
		if tag, hasTag := deliveryTagKey(delivery.delivery.Message()); hasTag && s.deliveryUUIDByTag[tag] == uuid {
			delete(s.deliveryUUIDByTag, tag)
		}
	}
	s.bd.ActiveMessages.DeleteIfEqual(uuid, delivery)
}

func deleteTrackedActiveDelivery(bd *BrokerDetails, uuid string, delivery activeDelivery) {
	if delivery.subscription == nil {
		bd.ActiveMessages.Delete(uuid)
		return
	}
	delivery.subscription.deleteActiveDelivery(uuid, delivery)
}

func (s *ConsumerSessionManager) cleanupActiveDeliveries() {
	s.deliveryIndexMu.Lock()
	defer s.deliveryIndexMu.Unlock()

	for _, uuid := range s.bd.ActiveMessages.GetList() {
		value, ok := s.bd.ActiveMessages.Get(uuid)
		if !ok {
			continue
		}
		delivery, ok := value.(activeDelivery)
		if ok && delivery.subscription == s {
			s.bd.ActiveMessages.DeleteIfEqual(uuid, delivery)
		}
	}
	s.deliveryUUIDByTag = nil
	s.releasedDeliveryTags = nil
}

func (s *ConsumerSessionManager) recovering() (lifecycleState, *lifecycleStateTransitionError) {
	// Recovery is scoped to this source's consumer. Releasing it closes the
	// consumer link, not BrokerDetails' shared AMQP connection.
	s.releaseSession()
	return s.waitForReconnect("consumer", amqp.SourceName(s.source))
}

func (s *ConsumerSessionManager) stopping() (lifecycleState, *lifecycleStateTransitionError) {
	s.releaseSession()
	// Only remove our own entry; a newer subscription may now own this key.
	s.bd.consumerSessionManagers.DeleteIfEqual(subscriptionKey(s.source), s)
	return lifecycleStateStopped, nil
}
