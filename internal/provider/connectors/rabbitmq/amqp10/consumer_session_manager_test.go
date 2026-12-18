// Copyright © 2026, SAS Institute Inc., Cary, NC, USA. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package amqp10

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	amqp "github.com/Azure/go-amqp"
	ramqp10 "github.com/rabbitmq/rabbitmq-amqp-go-client/pkg/rabbitmqamqp"
	pb "github.com/sassoftware/arke/api"
	"github.com/sassoftware/arke/internal/provider"
	"github.com/sassoftware/arke/internal/util"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

const testSubscriptionClient = "subscription-test"

func newTestQueueSource() *pb.Source {
	return &pb.Source{Name: testBindingQueueName, Type: pb.Source_QUEUE, Address: &pb.Address{Name: testBindingQueueName, Type: pb.Address_TOPIC}}
}

type subscriptionConsumerStub struct {
	receive     func(context.Context) (ramqp10.IDeliveryContext, error)
	closeErr    error
	closeOnce   sync.Once
	closeCalled chan struct{}
}

func (c *subscriptionConsumerStub) Receive(ctx context.Context) (ramqp10.IDeliveryContext, error) {
	return c.receive(ctx)
}

func (c *subscriptionConsumerStub) Close(context.Context) error {
	c.closeOnce.Do(func() { close(c.closeCalled) })
	return c.closeErr
}

type subscriptionDeliveryStub struct {
	message                    *amqp.Message
	accept                     func(context.Context) error
	acceptedContext            context.Context
	acceptCalls                int
	unsupportedSettlementCalls int
}

func (d *subscriptionDeliveryStub) Message() *amqp.Message { return d.message }
func (d *subscriptionDeliveryStub) Accept(ctx context.Context) error {
	d.acceptCalls++
	d.acceptedContext = ctx
	if d.accept != nil {
		return d.accept(ctx)
	}
	return nil
}
func (d *subscriptionDeliveryStub) Discard(context.Context, *amqp.Error) error {
	d.unsupportedSettlementCalls++
	return nil
}
func (d *subscriptionDeliveryStub) DiscardWithAnnotations(context.Context, amqp.Annotations) error {
	d.unsupportedSettlementCalls++
	return nil
}
func (d *subscriptionDeliveryStub) Requeue(context.Context) error {
	d.unsupportedSettlementCalls++
	return nil
}
func (d *subscriptionDeliveryStub) RequeueWithAnnotations(context.Context, amqp.Annotations) error {
	d.unsupportedSettlementCalls++
	return nil
}
func (d *subscriptionDeliveryStub) RequeueWithAnnotationsAndDeliveryFailed(context.Context, amqp.Annotations, bool) error {
	d.unsupportedSettlementCalls++
	return nil
}
func (d *subscriptionDeliveryStub) DelayRetry(context.Context, time.Duration, bool) error {
	d.unsupportedSettlementCalls++
	return nil
}

type waitForConnectProviderStub struct {
	provider.Provider
	wait func(context.Context) bool
}

func (p waitForConnectProviderStub) WaitForConnect(ctx context.Context) bool {
	return p.wait(ctx)
}

func newTestSubscription(t *testing.T, ctx context.Context, source *pb.Source, consumer rabbitMQAMQP10ConsumerShim, messageCh chan<- *pb.Message) *ConsumerSessionManager {
	t.Helper()
	connection := &rabbitMQAMQP10ConnectionMock{}
	connection.On("NewConsumer", ctx, mock.Anything, mock.Anything).Return(consumer, nil).Once()
	bd := &BrokerDetails{
		ctx:                     ctx,
		ClientIdentifier:        testSubscriptionClient,
		Connection:              connection,
		ActiveMessages:          util.NewConcurrentMap(),
		consumerSessionManagers: util.NewConcurrentMap(),
	}
	bd.setConnectionState(provider.CONNECTED)
	t.Cleanup(func() { connection.AssertExpectations(t) })
	return &ConsumerSessionManager{ctx: ctx, source: source, bd: bd, messageCh: messageCh}
}

func Test_rabbitMQSupportsDeliveryRelease(t *testing.T) {
	tests := []struct {
		name       string
		properties map[string]any
		want       bool
	}{
		{name: "RabbitMQ 4.2", properties: map[string]any{"version": "4.2.99"}},
		{name: "RabbitMQ 4.3", properties: map[string]any{"version": "4.3.0"}, want: true},
		{name: "RabbitMQ 4.3 prerelease", properties: map[string]any{"version": "4.3.0-rc.1"}, want: true},
		{name: "RabbitMQ 5", properties: map[string]any{"version": "5.0.0"}, want: true},
		{name: "unknown version", properties: map[string]any{}},
		{name: "invalid version", properties: map[string]any{"version": "unknown"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.want, rabbitMQSupportsDeliveryRelease(test.properties))
		})
	}
}

func Test_SubscriptionConsumerOptionsRespectBrokerVersion(t *testing.T) {
	for _, test := range []struct {
		name               string
		version            string
		wantRelease        bool
		wantSACStateChange bool
	}{
		{name: "RabbitMQ 4.2", version: "4.2.0"},
		{name: "RabbitMQ 4.3", version: "4.3.0", wantRelease: true, wantSACStateChange: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			consumer := &subscriptionConsumerStub{closeCalled: make(chan struct{}), receive: func(context.Context) (ramqp10.IDeliveryContext, error) { return nil, nil }}
			connection := &rabbitMQAMQP10ConnectionMock{serverProperties: map[string]any{"version": test.version}}
			var consumerOptions *ramqp10.ConsumerOptions
			connection.On("NewConsumer", ctx, testBindingQueueName, mock.Anything).
				Run(func(args mock.Arguments) {
					var ok bool
					consumerOptions, ok = args.Get(2).(*ramqp10.ConsumerOptions)
					require.True(t, ok)
				}).Return(consumer, nil).Once()
			source := newTestQueueSource()
			source.SingleActiveConsumer = true
			subscription := &ConsumerSessionManager{
				SessionManager: SessionManager{ctx: ctx, bd: &BrokerDetails{ClientIdentifier: testSubscriptionClient, Connection: connection}},
				source:         source,
			}

			created, _, state, transitionErr := subscription.createConsumer(testBindingQueueName)

			require.Nil(t, transitionErr)
			assert.Same(t, consumer, created)
			assert.Equal(t, lifecycleStateNone, state)
			require.NotNil(t, consumerOptions)
			assert.Equal(t, test.wantRelease, consumerOptions.OnDeliveryRelease != nil)
			assert.Equal(t, test.wantSACStateChange, consumerOptions.SingleActiveConsumerStateChanged != nil)
			connection.AssertExpectations(t)
		})
	}
}

// runStarted runs starting and running, then releases the session as the
// Recovering or Stopping state would on entry.
func runStarted(s *ConsumerSessionManager) (lifecycleState, *lifecycleStateTransitionError) {
	state, err := s.starting()
	if state != lifecycleStateRunning {
		return state, err
	}
	state, err = s.running()
	s.releaseSession()
	return state, err
}

func Test_SubscriptionReleaseSessionIsIdempotent(t *testing.T) {
	consumer := &subscriptionConsumerStub{
		closeCalled: make(chan struct{}),
		receive: func(ctx context.Context) (ramqp10.IDeliveryContext, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	subscription := newTestSubscription(t, context.Background(), newTestQueueSource(), consumer, nil)

	state, err := subscription.starting()
	require.Nil(t, err)
	require.Equal(t, lifecycleStateRunning, state)
	require.NotNil(t, subscription.session)

	subscription.releaseSession()
	subscription.releaseSession()

	assert.Nil(t, subscription.session)
	select {
	case <-consumer.closeCalled:
	default:
		t.Fatal("consumer was not closed")
	}
}

func Test_SubscriptionOnDeliveryReleaseAcceptsAndSignalsTimeout(t *testing.T) {
	log, cleanupLogger := util.GetTestLoggerWithCleanup()
	defer cleanupLogger()

	ctx := context.Background()
	consumer := &subscriptionConsumerStub{
		closeCalled: make(chan struct{}),
		receive: func(ctx context.Context) (ramqp10.IDeliveryContext, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	connection := &rabbitMQAMQP10ConnectionMock{}
	var consumerOptions *ramqp10.ConsumerOptions
	connection.On("NewConsumer", ctx, testBindingQueueName, mock.Anything).
		Run(func(args mock.Arguments) {
			var ok bool
			consumerOptions, ok = args.Get(2).(*ramqp10.ConsumerOptions)
			require.True(t, ok)
		}).Return(consumer, nil).Once()
	bd := &BrokerDetails{
		ClientIdentifier: testSubscriptionClient,
		Connection:       connection,
		ActiveMessages:   util.NewConcurrentMap(),
	}
	subscription := &ConsumerSessionManager{
		SessionManager: SessionManager{ctx: ctx, bd: bd},
		source:         newTestQueueSource(),
	}

	_, deliveryTimeout, state, transitionErr := subscription.createConsumer(testBindingQueueName)

	require.Nil(t, transitionErr)
	assert.Equal(t, lifecycleStateNone, state)
	require.NotNil(t, consumerOptions)
	require.NotNil(t, consumerOptions.OnDeliveryRelease)
	subscription.session = subscription.startReceiving(consumer, testBindingQueueName, deliveryTimeout)
	releaseCtx := &subscriptionDeliveryStub{message: &amqp.Message{DeliveryTag: []byte("release-tag")}}

	consumerOptions.OnDeliveryRelease(releaseCtx, releaseCtx.Message())

	assert.Equal(t, 1, releaseCtx.acceptCalls)
	assert.NotNil(t, releaseCtx.acceptedContext)
	output := string(log.GetOutput())
	assert.Contains(t, output, "acknowledgement timed out")
	assert.Contains(t, output, testBindingQueueName)
	select {
	case release := <-deliveryTimeout:
		assert.Equal(t, "release-tag", release.deliveryTag)
		assert.True(t, release.hasDeliveryTag)
		assert.NoError(t, release.err)
	default:
		t.Fatal("delivery release event was not queued")
	}
	select {
	case <-consumer.closeCalled:
		t.Fatal("consumer was closed after accepting the release")
	default:
	}
	subscription.releaseSession()
	select {
	case <-consumer.closeCalled:
	default:
		t.Fatal("consumer was not closed when releasing the session")
	}
	connection.AssertExpectations(t)
}

func Test_SubscriptionDeliveryTimeoutOnlyRecoversWhenReleaseSettlementFails(t *testing.T) {
	t.Run("successful release settlement keeps consumer running", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		bd := &BrokerDetails{
			ClientIdentifier: testSubscriptionClient,
			ActiveMessages:   util.NewConcurrentMap(),
		}
		subscription := &ConsumerSessionManager{
			SessionManager: SessionManager{ctx: ctx, bd: bd},
			source:         newTestQueueSource(),
		}
		message := &amqp.Message{DeliveryTag: []byte("timed-out-tag")}
		delivery := &subscriptionDeliveryStub{message: message}
		subscription.addActiveDelivery("timed-out-message", activeDelivery{subscription: subscription, delivery: delivery})
		otherMessage := &amqp.Message{DeliveryTag: []byte("other-tag")}
		otherDelivery := &subscriptionDeliveryStub{message: otherMessage}
		subscription.addActiveDelivery("other-message", activeDelivery{subscription: subscription, delivery: otherDelivery})
		deliveryTimeout := make(chan deliveryReleaseEvent, 1)
		receiveErrors := make(chan error, 1)
		session := &consumerSession{
			startedAt:       time.Now(),
			incoming:        make(chan ramqp10.IDeliveryContext),
			receiveErrors:   receiveErrors,
			deliveryTimeout: deliveryTimeout,
		}
		result := make(chan lifecycleState, 1)
		go func() {
			state, _ := subscription.consume(session)
			result <- state
		}()

		// The callback receives a message copy with the same delivery tag.
		deliveryTimeout <- deliveryReleaseEvent{deliveryTag: "timed-out-tag", hasDeliveryTag: true}
		require.Eventually(t, func() bool { return bd.ActiveMessages.Length() == 1 }, time.Second, time.Millisecond)
		_, otherMessageStillActive := bd.ActiveMessages.Get("other-message")
		assert.True(t, otherMessageStillActive)
		receiveErr := errors.New("receiver failed after timeout")
		receiveErrors <- receiveErr
		select {
		case state := <-result:
			assert.Equal(t, lifecycleStateRecovering, state)
		case <-time.After(time.Second):
			t.Fatal("consumer did not continue running after successful timeout settlement")
		}
		require.NotNil(t, subscription.lastRecoveryError)
		assert.ErrorIs(t, subscription.lastRecoveryError.err, receiveErr)
		cancel()
	})

	t.Run("failed release settlement recovers consumer", func(t *testing.T) {
		ctx := context.Background()
		bd := &BrokerDetails{
			ClientIdentifier: testSubscriptionClient,
			ActiveMessages:   util.NewConcurrentMap(),
		}
		subscription := &ConsumerSessionManager{
			SessionManager: SessionManager{ctx: ctx, bd: bd},
			source:         newTestQueueSource(),
		}
		message := &amqp.Message{DeliveryTag: []byte("failed-release-tag")}
		delivery := &subscriptionDeliveryStub{message: message}
		subscription.addActiveDelivery("timed-out-message", activeDelivery{subscription: subscription, delivery: delivery})
		deliveryTimeout := make(chan deliveryReleaseEvent, 1)
		session := &consumerSession{
			startedAt:       time.Now(),
			incoming:        make(chan ramqp10.IDeliveryContext),
			receiveErrors:   make(chan error),
			deliveryTimeout: deliveryTimeout,
		}
		settlementErr := errors.New("failed to accept timeout release")
		result := make(chan lifecycleState, 1)
		go func() {
			state, _ := subscription.consume(session)
			result <- state
		}()

		deliveryTimeout <- deliveryReleaseEvent{deliveryTag: "failed-release-tag", hasDeliveryTag: true, err: settlementErr}
		select {
		case state := <-result:
			assert.Equal(t, lifecycleStateRecovering, state)
		case <-time.After(time.Second):
			t.Fatal("consumer did not recover after failed timeout settlement")
		}
		require.NotNil(t, subscription.lastRecoveryError)
		assert.ErrorIs(t, subscription.lastRecoveryError.err, settlementErr)
		assert.Equal(t, 0, bd.ActiveMessages.Length())
	})
}

func Test_SubscriptionDeliveryReleasedBeforeRegistrationIsNotForwarded(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	bd := &BrokerDetails{
		ClientIdentifier: testSubscriptionClient,
		ActiveMessages:   util.NewConcurrentMap(),
	}
	subscription := &ConsumerSessionManager{
		SessionManager: SessionManager{ctx: ctx, bd: bd},
		source:         newTestQueueSource(),
	}
	// Receive returns a separate Message value for the same delivery tag.
	receivedReleasedMessage := &amqp.Message{Data: [][]byte{[]byte("already released")}, DeliveryTag: []byte("released-tag")}
	releasedDelivery := &subscriptionDeliveryStub{message: receivedReleasedMessage}
	nextMessage := &amqp.Message{Data: [][]byte{[]byte("next delivery")}, DeliveryTag: []byte("next-tag")}
	nextDelivery := &subscriptionDeliveryStub{message: nextMessage}
	deliveryTimeout := make(chan deliveryReleaseEvent, 1)
	deliveryTimeout <- deliveryReleaseEvent{deliveryTag: "released-tag", hasDeliveryTag: true}
	session := &consumerSession{
		startedAt:       time.Now(),
		incoming:        make(chan ramqp10.IDeliveryContext, 2),
		receiveErrors:   make(chan error, 1),
		deliveryTimeout: deliveryTimeout,
	}
	messageCh := make(chan *pb.Message, 2)
	subscription.messageCh = messageCh
	result := make(chan lifecycleState, 1)
	go func() {
		state, _ := subscription.consume(session)
		result <- state
	}()

	// Wait until consume has handled the release before making the buffered
	// delivery available, reproducing the callback/receive-loop ordering race.
	require.Eventually(t, func() bool {
		subscription.deliveryIndexMu.Lock()
		defer subscription.deliveryIndexMu.Unlock()
		_, pending := subscription.releasedDeliveryTags["released-tag"]
		return pending
	}, time.Second, time.Millisecond)
	session.incoming <- releasedDelivery
	session.incoming <- nextDelivery

	select {
	case forwarded := <-messageCh:
		require.NotNil(t, forwarded)
		assert.Equal(t, []byte("next delivery"), forwarded.Body)
		assert.NotEqual(t, []byte("already released"), forwarded.Body)
		active, ok := bd.ActiveMessages.Get(forwarded.Uuid)
		require.True(t, ok)
		require.IsType(t, activeDelivery{}, active)
		assert.Same(t, nextDelivery, active.(activeDelivery).delivery)
		assert.Equal(t, 1, bd.ActiveMessages.Length())
	case <-time.After(time.Second):
		t.Fatal("next delivery was not forwarded after suppressing the released delivery")
	}

	receiveErr := errors.New("stop after verifying delivery order")
	session.receiveErrors <- receiveErr
	select {
	case state := <-result:
		assert.Equal(t, lifecycleStateRecovering, state)
	case <-time.After(time.Second):
		t.Fatal("consumer did not stop after the follow-up receive error")
	}
	subscription.cleanupActiveDeliveries()
}

func Test_SubscriptionDeliveryReleaseMatchesCopiedMessageByTag(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	bd := &BrokerDetails{ClientIdentifier: testSubscriptionClient, ActiveMessages: util.NewConcurrentMap()}
	messageCh := make(chan *pb.Message)
	subscription := &ConsumerSessionManager{
		SessionManager: SessionManager{ctx: ctx, bd: bd},
		source:         newTestQueueSource(),
		messageCh:      messageCh,
	}
	tag := []byte{0, 1, 2, 255}
	deliveryMessage := &amqp.Message{DeliveryTag: tag, Data: [][]byte{[]byte("timed out")}}
	callbackMessage := &amqp.Message{DeliveryTag: append([]byte(nil), tag...), Data: [][]byte{[]byte("timed out")}}
	delivery := &subscriptionDeliveryStub{message: deliveryMessage}
	deliveryTimeout := make(chan deliveryReleaseEvent, 1)
	session := &consumerSession{
		receiveErrors:   make(chan error),
		deliveryTimeout: deliveryTimeout,
	}
	result := make(chan struct {
		state lifecycleState
		leave bool
	}, 1)
	go func() {
		state, leave := subscription.deliver(session, delivery, make(chan struct{}))
		result <- struct {
			state lifecycleState
			leave bool
		}{state: state, leave: leave}
	}()

	require.Eventually(t, func() bool { return bd.ActiveMessages.Length() == 1 }, time.Second, time.Millisecond)
	assert.NotSame(t, deliveryMessage, callbackMessage)
	deliveryTimeout <- deliveryReleaseEvent{deliveryTag: string(callbackMessage.DeliveryTag), hasDeliveryTag: true}

	select {
	case outcome := <-result:
		assert.Equal(t, lifecycleStateNone, outcome.state)
		assert.False(t, outcome.leave)
	case <-time.After(time.Second):
		t.Fatal("delivery did not stop forwarding after its release callback")
	}
	assert.Zero(t, bd.ActiveMessages.Length())
	select {
	case message := <-messageCh:
		t.Fatalf("timed-out message was forwarded: %v", message)
	default:
	}
}

func Test_SubscriptionRecoveringAndStoppingReleaseSession(t *testing.T) {
	for _, name := range []string{"recovering", "stopping"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			consumer := &subscriptionConsumerStub{
				closeCalled: make(chan struct{}),
				receive: func(ctx context.Context) (ramqp10.IDeliveryContext, error) {
					<-ctx.Done()
					return nil, ctx.Err()
				},
			}
			subscription := newTestSubscription(t, ctx, newTestQueueSource(), consumer, nil)
			state, _ := subscription.starting()
			require.Equal(t, lifecycleStateRunning, state)

			if name == "recovering" {
				subscription.recovering()
			} else {
				subscription.stopping()
			}

			assert.Nil(t, subscription.session)
			select {
			case <-consumer.closeCalled:
			default:
				t.Fatal("consumer was not closed")
			}
		})
	}
}

func Test_SubscriptionRunningLogsConsumerErrors(t *testing.T) {
	logger, cleanupLogger := util.GetTestLoggerWithCleanup()
	defer cleanupLogger()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	consumer := &subscriptionConsumerStub{
		closeCalled: make(chan struct{}),
		closeErr:    errors.New("link detach failed"),
		receive: func(ctx context.Context) (ramqp10.IDeliveryContext, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	source := &pb.Source{Name: testBindingQueueName, Type: pb.Source_QUEUE, Address: &pb.Address{Name: testBindingQueueName, Type: pb.Address_TOPIC}}
	subscription := newTestSubscription(t, ctx, source, consumer, nil)

	state, _ := runStarted(subscription)

	assert.Equal(t, lifecycleStateStopping, state)
	output := string(logger.GetOutput())
	assert.Contains(t, output, "link detach failed")
	assert.Contains(t, output, "orders.quorum")
}

func Test_SubscriptionRunningCancellationStopsReceiveWorker(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	receiveStarted := make(chan struct{})
	consumer := &subscriptionConsumerStub{
		closeCalled: make(chan struct{}),
		receive: func(ctx context.Context) (ramqp10.IDeliveryContext, error) {
			close(receiveStarted)
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	source := newTestQueueSource()
	subscription := newTestSubscription(t, ctx, source, consumer, nil)
	result := make(chan lifecycleState, 1)
	go func() {
		state, _ := runStarted(subscription)
		result <- state
	}()

	select {
	case <-receiveStarted:
	case <-time.After(time.Second):
		t.Fatal("receive worker did not start")
	}
	cancel()
	select {
	case state := <-result:
		assert.Equal(t, lifecycleStateStopping, state)
	case <-time.After(time.Second):
		t.Fatal("running did not stop after context cancellation")
	}
	select {
	case <-consumer.closeCalled:
	case <-time.After(time.Second):
		t.Fatal("consumer was not closed")
	}
}

func Test_SubscriptionRunningCancellationUnblocksMessageForwarding(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	delivery := &subscriptionDeliveryStub{message: &amqp.Message{
		Data:       [][]byte{[]byte("payload")},
		Header:     &amqp.MessageHeader{},
		Properties: &amqp.MessageProperties{MessageID: int64(1)},
	}}
	var receiveOnce sync.Once
	consumer := &subscriptionConsumerStub{
		closeCalled: make(chan struct{}),
		receive: func(ctx context.Context) (ramqp10.IDeliveryContext, error) {
			first := false
			receiveOnce.Do(func() { first = true })
			if first {
				return delivery, nil
			}
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	source := newTestQueueSource()
	subscription := newTestSubscription(t, ctx, source, consumer, make(chan *pb.Message))
	otherSubscription := &ConsumerSessionManager{}
	otherDelivery := activeDelivery{subscription: otherSubscription, delivery: delivery}
	subscription.bd.ActiveMessages.Add("other-subscription-message", otherDelivery)
	result := make(chan lifecycleState, 1)
	go func() {
		state, _ := runStarted(subscription)
		result <- state
	}()

	assert.Eventually(t, func() bool { return subscription.bd.ActiveMessages.Length() == 1 }, time.Second, time.Millisecond)
	cancel()
	select {
	case state := <-result:
		assert.Equal(t, lifecycleStateStopping, state)
	case <-time.After(time.Second):
		t.Fatal("message forwarding remained blocked after cancellation")
	}
	assert.Equal(t, 1, subscription.bd.ActiveMessages.Length())
	got, ok := subscription.bd.ActiveMessages.Get("other-subscription-message")
	assert.True(t, ok)
	assert.Equal(t, otherDelivery, got)
}

func Test_SubscriptionRunningReceiveErrorUnblocksMessageForwarding(t *testing.T) {
	ctx := context.Background()
	delivery := &subscriptionDeliveryStub{message: &amqp.Message{
		Data:       [][]byte{[]byte("payload")},
		Header:     &amqp.MessageHeader{},
		Properties: &amqp.MessageProperties{MessageID: int64(1)},
	}}
	secondReceive := make(chan struct{})
	failReceive := make(chan struct{})
	var receiveOnce sync.Once
	consumer := &subscriptionConsumerStub{
		closeCalled: make(chan struct{}),
		receive: func(context.Context) (ramqp10.IDeliveryContext, error) {
			first := false
			receiveOnce.Do(func() { first = true })
			if first {
				return delivery, nil
			}
			close(secondReceive)
			<-failReceive
			return nil, errors.New("receiver failed")
		},
	}
	source := newTestQueueSource()
	subscription := newTestSubscription(t, ctx, source, consumer, make(chan *pb.Message))
	result := make(chan lifecycleState, 1)
	go func() {
		state, _ := runStarted(subscription)
		result <- state
	}()

	select {
	case <-secondReceive:
	case <-time.After(time.Second):
		t.Fatal("receive worker did not request the second message")
	}
	require.Eventually(t, func() bool { return subscription.bd.ActiveMessages.Length() == 1 }, time.Second, time.Millisecond)
	close(failReceive)
	select {
	case state := <-result:
		assert.Equal(t, lifecycleStateRecovering, state)
	case <-time.After(time.Second):
		t.Fatal("receive error did not unblock forwarding")
	}
	assert.Equal(t, 0, subscription.bd.ActiveMessages.Length())
	require.NotNil(t, subscription.lastRecoveryError)
	assert.EqualError(t, subscription.lastRecoveryError.err, "receiver failed")
	select {
	case <-consumer.closeCalled:
	case <-time.After(time.Second):
		t.Fatal("consumer was not closed after receive failure")
	}
}

func Test_SubscriptionRunningReceiveErrorCleansOwnedDeliveries(t *testing.T) {
	ctx := context.Background()
	delivery := &subscriptionDeliveryStub{message: &amqp.Message{
		Data:       [][]byte{[]byte("payload")},
		Header:     &amqp.MessageHeader{},
		Properties: &amqp.MessageProperties{MessageID: int64(1)},
	}}
	receiveCount := 0
	consumer := &subscriptionConsumerStub{
		closeCalled: make(chan struct{}),
		receive: func(context.Context) (ramqp10.IDeliveryContext, error) {
			receiveCount++
			if receiveCount == 1 {
				return delivery, nil
			}
			return nil, errors.New("receiver failed")
		},
	}
	source := newTestQueueSource()
	subscription := newTestSubscription(t, ctx, source, consumer, make(chan *pb.Message, 1))

	state, err := runStarted(subscription)

	assert.Equal(t, lifecycleStateRecovering, state)
	assert.Nil(t, err)
	require.NotNil(t, subscription.lastRecoveryError)
	assert.EqualError(t, subscription.lastRecoveryError.err, "receiver failed")
	assert.Equal(t, 0, subscription.bd.ActiveMessages.Length())
	select {
	case <-consumer.closeCalled:
	case <-time.After(time.Second):
		t.Fatal("consumer was not closed after receive failure")
	}
	subscription.bd.provider = waitForConnectProviderStub{wait: func(context.Context) bool { return true }}
	state, err = subscription.recovering()
	assert.Equal(t, lifecycleStateStarting, state)
	assert.Nil(t, err)
}

func Test_ConsumerRecoveryBackoff(t *testing.T) {
	tests := []struct {
		attempt int
		want    time.Duration
	}{
		{attempt: 1, want: 100 * time.Millisecond},
		{attempt: 2, want: 200 * time.Millisecond},
		{attempt: 3, want: 400 * time.Millisecond},
		{attempt: 4, want: 800 * time.Millisecond},
		{attempt: 5, want: 1600 * time.Millisecond},
		{attempt: 6, want: 2 * time.Second},
	}
	for _, test := range tests {
		assert.Equal(t, test.want, recoveryBackoff(test.attempt))
	}
}

func Test_SubscriptionRecoveringStopsAfterRetryLimit(t *testing.T) {
	waitCalled := false
	subscription := &ConsumerSessionManager{
		ctx:    context.Background(),
		source: &pb.Source{Name: testBindingQueueName},
		bd: &BrokerDetails{
			ClientIdentifier: testSubscriptionClient,
			provider: waitForConnectProviderStub{wait: func(context.Context) bool {
				waitCalled = true
				return true
			}},
		},
		recoveryAttempts: maxRecoveryAttempts - 1,
		lastRecoveryError: &lifecycleStateTransitionError{
			err: errors.New("permission denied"),
			msg: "consumer creation failed",
		},
	}

	state, err := subscription.recovering()

	assert.Equal(t, lifecycleStateStopping, state)
	assert.Same(t, subscription.lastRecoveryError, err)
	assert.False(t, waitCalled)
}

func Test_SubscriptionRecoveringWaitsForConnection(t *testing.T) {
	ctx := context.Background()
	waitCalled := false
	bd := &BrokerDetails{
		ClientIdentifier: testSubscriptionClient,
		provider: waitForConnectProviderStub{wait: func(got context.Context) bool {
			waitCalled = true
			assert.NotNil(t, got)
			return true
		}},
	}
	bd.setConnectionState(provider.CONNECTED)
	subscription := &ConsumerSessionManager{ctx: ctx, source: &pb.Source{Name: testBindingQueueName}, bd: bd}

	state, err := subscription.recovering()

	assert.Nil(t, err)
	assert.Equal(t, lifecycleStateStarting, state)
	assert.True(t, waitCalled)
}

func Test_SubscriptionRecoveringStopsWhenConnectionCannotRecover(t *testing.T) {
	ctx := context.Background()
	bd := &BrokerDetails{
		ClientIdentifier: testSubscriptionClient,
		provider:         waitForConnectProviderStub{wait: func(context.Context) bool { return false }},
	}
	subscription := &ConsumerSessionManager{ctx: ctx, source: &pb.Source{Name: testBindingQueueName}, bd: bd}

	state, err := subscription.recovering()

	assert.Equal(t, lifecycleStateStopping, state)
	require.Error(t, err)
	assert.EqualError(t, err.err, "broker connection is unavailable")
}

func Test_SubscriptionRecoveringStopsOnCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	waitCalled := false
	bd := &BrokerDetails{
		ClientIdentifier: testSubscriptionClient,
		provider: waitForConnectProviderStub{wait: func(context.Context) bool {
			waitCalled = true
			return true
		}},
	}
	subscription := &ConsumerSessionManager{ctx: ctx, source: &pb.Source{Name: testBindingQueueName}, bd: bd}

	state, err := subscription.recovering()

	assert.Equal(t, lifecycleStateStopping, state)
	assert.Nil(t, err)
	assert.False(t, waitCalled)
}

func Test_SubscriptionRunningRejectsNilConsumer(t *testing.T) {
	ctx := context.Background()
	source := newTestQueueSource()
	subscription := newTestSubscription(t, ctx, source, nil, nil)

	state, err := runStarted(subscription)

	assert.Equal(t, lifecycleStateStopping, state)
	require.Error(t, err)
	assert.ErrorContains(t, err.err, "nil consumer")
}

func Test_SubscriptionRunningStopsWhenConnectionIsGone(t *testing.T) {
	source := newTestQueueSource()
	bd := &BrokerDetails{ctx: context.Background(), ClientIdentifier: testSubscriptionClient, consumerSessionManagers: util.NewConcurrentMap()}
	subscription := &ConsumerSessionManager{ctx: context.Background(), source: source, bd: bd}

	state, err := runStarted(subscription)

	assert.Nil(t, err)
	assert.Equal(t, lifecycleStateStopping, state)
}

func Test_SubscriptionStoppingKeepsReplacementSubscription(t *testing.T) {
	source := newTestQueueSource()
	bd := &BrokerDetails{consumerSessionManagers: util.NewConcurrentMap()}
	old := &ConsumerSessionManager{source: source, bd: bd}
	replacement := &ConsumerSessionManager{source: source, bd: bd}
	bd.consumerSessionManagers.Add(subscriptionKey(source), replacement)

	state, err := old.stopping()

	assert.Nil(t, err)
	assert.Equal(t, lifecycleStateStopped, state)
	got, ok := bd.consumerSessionManagers.Get(subscriptionKey(source))
	require.True(t, ok)
	assert.Same(t, replacement, got)

	_, _ = replacement.stopping()
	_, ok = bd.consumerSessionManagers.Get(subscriptionKey(source))
	assert.False(t, ok)
}

func Test_SubscriptionNotifyKeepsStopping(t *testing.T) {
	subscription := &ConsumerSessionManager{}

	subscription.notify(lifecycleStateRecovering, 1)
	subscription.notify(lifecycleStateStopping, 0)
	subscription.notify(lifecycleStateRecovering, 2)
	subscription.notify(lifecycleStateRunning, 0) // not a connection-driven state

	event, _ := subscription.takePendingEvent()
	assert.Equal(t, lifecycleStateStopping, event)
	event, _ = subscription.takePendingEvent()
	assert.Equal(t, lifecycleStateNone, event)
}

func Test_SubscriptionRunningReturnsStateRequestedByEvent(t *testing.T) {
	for _, requested := range []lifecycleState{lifecycleStateRecovering, lifecycleStateStopping} {
		t.Run(requested.String(), func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			receiveStarted := make(chan struct{})
			consumer := &subscriptionConsumerStub{
				closeCalled: make(chan struct{}),
				receive: func(ctx context.Context) (ramqp10.IDeliveryContext, error) {
					close(receiveStarted)
					<-ctx.Done()
					return nil, ctx.Err()
				},
			}
			source := newTestQueueSource()
			subscription := newTestSubscription(t, ctx, source, consumer, nil)
			result := make(chan lifecycleState, 1)
			go func() {
				state, _ := runStarted(subscription)
				result <- state
			}()
			<-receiveStarted

			subscription.notify(requested, 1)

			select {
			case state := <-result:
				assert.Equal(t, requested, state)
			case <-time.After(time.Second):
				t.Fatal("running did not react to the connection event")
			}
			select {
			case <-consumer.closeCalled:
			case <-time.After(time.Second):
				t.Fatal("consumer was not closed")
			}
		})
	}
}

func Test_SubscriptionRecoveringStopsOnStoppingEvent(t *testing.T) {
	waitCalled := false
	newSub := func() *ConsumerSessionManager {
		return &ConsumerSessionManager{
			ctx:    context.Background(),
			source: &pb.Source{Name: testBindingQueueName},
			bd: &BrokerDetails{provider: waitForConnectProviderStub{wait: func(context.Context) bool {
				waitCalled = true
				return true
			}}},
		}
	}

	t.Run("queued before recovering", func(t *testing.T) {
		subscription := newSub()
		subscription.notify(lifecycleStateStopping, 0)

		state, err := subscription.recovering()

		assert.Nil(t, err)
		assert.Equal(t, lifecycleStateStopping, state)
		assert.False(t, waitCalled)
	})

	t.Run("arrives during backoff", func(t *testing.T) {
		subscription := newSub()
		go func() {
			time.Sleep(10 * time.Millisecond)
			subscription.notify(lifecycleStateStopping, 0)
		}()

		state, err := subscription.recovering()

		assert.Nil(t, err)
		assert.Equal(t, lifecycleStateStopping, state)
		assert.False(t, waitCalled)
	})
}

func Test_SubscriptionRunningDiscardsStaleRecoveringEvent(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	consumer := &subscriptionConsumerStub{
		closeCalled: make(chan struct{}),
		receive: func(ctx context.Context) (ramqp10.IDeliveryContext, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	source := newTestQueueSource()
	subscription := newTestSubscription(t, ctx, source, consumer, nil)
	subscription.connectionGeneration = subscription.bd.setConnectionState(provider.CONNECTING)
	subscription.bd.setConnectionState(provider.CONNECTED)
	subscription.notify(lifecycleStateRecovering, subscription.connectionGeneration)
	result := make(chan lifecycleState, 1)
	go func() {
		state, _ := runStarted(subscription)
		result <- state
	}()

	select {
	case state := <-result:
		t.Fatalf("running returned %s on a stale event", state.String())
	case <-time.After(100 * time.Millisecond):
	}
	cancel()
	assert.Equal(t, lifecycleStateStopping, <-result)
}

func Test_SubscriptionRunningDoesNotDiscardNewReconnect(t *testing.T) {
	ctx := context.Background()
	connection := &rabbitMQAMQP10ConnectionMock{}
	connection.On("NewConsumer", ctx, mock.Anything, mock.Anything).Return(nil, nil).Maybe()
	bd := &BrokerDetails{Connection: connection, consumerSessionManagers: util.NewConcurrentMap()}
	generation := bd.setConnectionState(provider.CONNECTING)
	subscription := &ConsumerSessionManager{ctx: ctx, source: &pb.Source{Name: testBindingQueueName}, bd: bd}
	subscription.notify(lifecycleStateRecovering, generation)

	state, err := runStarted(subscription)

	assert.Nil(t, err)
	assert.Equal(t, lifecycleStateRecovering, state)
	connection.AssertNotCalled(t, "NewConsumer", mock.Anything, mock.Anything, mock.Anything)
}

func Test_SubscriptionRecoverySnapshotRejectsNewReconnect(t *testing.T) {
	ctx := context.Background()
	connection := &rabbitMQAMQP10ConnectionMock{}
	bd := &BrokerDetails{
		Connection:              connection,
		consumerSessionManagers: util.NewConcurrentMap(),
		provider:                waitForConnectProviderStub{wait: func(context.Context) bool { return true }},
	}
	bd.setConnectionState(provider.CONNECTED)
	subscription := &ConsumerSessionManager{ctx: ctx, source: &pb.Source{Name: testBindingQueueName}, bd: bd}
	state, err := subscription.recovering()
	require.Nil(t, err)
	require.Equal(t, lifecycleStateStarting, state)

	generation := bd.setConnectionState(provider.CONNECTING)
	subscription.notify(lifecycleStateRecovering, generation)
	state, err = runStarted(subscription)

	assert.Nil(t, err)
	assert.Equal(t, lifecycleStateRecovering, state)
	connection.AssertNotCalled(t, "NewConsumer", mock.Anything, mock.Anything, mock.Anything)
}

func Test_SubscriptionRecoveryRechecksConnectedSnapshot(t *testing.T) {
	bd := &BrokerDetails{}
	bd.setConnectionState(provider.CONNECTED)
	calls := 0
	bd.provider = waitForConnectProviderStub{wait: func(context.Context) bool {
		calls++
		if calls == 1 {
			bd.setConnectionState(provider.CONNECTING)
		} else {
			bd.setConnectionState(provider.CONNECTED)
		}
		return true
	}}
	subscription := &ConsumerSessionManager{ctx: context.Background(), source: &pb.Source{Name: testBindingQueueName}, bd: bd}

	state, err := subscription.recovering()

	assert.Nil(t, err)
	assert.Equal(t, lifecycleStateStarting, state)
	assert.Equal(t, 2, calls)
	assert.Equal(t, uint64(1), subscription.connectionGeneration)
}

func Test_SubscriptionStartingDuringReconnect(t *testing.T) {
	connection := &rabbitMQAMQP10ConnectionMock{}
	bd := &BrokerDetails{Connection: connection, consumerSessionManagers: util.NewConcurrentMap()}
	bd.setConnectionState(provider.CONNECTING)
	source := &pb.Source{Name: testBindingQueueName, Address: &pb.Address{Name: testBindingQueueName, Type: pb.Address_TOPIC}}
	subscription := &ConsumerSessionManager{ctx: context.Background(), source: source, bd: bd}

	state, err := runStarted(subscription)

	assert.Nil(t, err)
	assert.Equal(t, lifecycleStateRecovering, state)
	connection.AssertNotCalled(t, "NewConsumer", mock.Anything, mock.Anything, mock.Anything)
}

func Test_SubscriptionNotifyRetainsNewestGeneration(t *testing.T) {
	subscription := &ConsumerSessionManager{}
	subscription.notify(lifecycleStateRecovering, 3)
	subscription.notify(lifecycleStateRecovering, 2)

	assert.Equal(t, lifecycleStateRecovering, subscription.takeEventAfter(2))
	subscription.notify(lifecycleStateRecovering, 2)
	assert.Equal(t, lifecycleStateNone, subscription.takeEventAfter(2))
}

func Test_SubscriptionReconnectDuringConsumerCreation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	creating := make(chan struct{})
	release := make(chan struct{})
	consumer := &subscriptionConsumerStub{
		closeCalled: make(chan struct{}),
		receive: func(ctx context.Context) (ramqp10.IDeliveryContext, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	connection := &rabbitMQAMQP10ConnectionMock{}
	connection.On("NewConsumer", ctx, mock.Anything, mock.Anything).Run(func(mock.Arguments) {
		close(creating)
		<-release
	}).Return(consumer, nil).Once()
	bd := &BrokerDetails{Connection: connection, ActiveMessages: util.NewConcurrentMap(), consumerSessionManagers: util.NewConcurrentMap()}
	bd.setConnectionState(provider.CONNECTED)
	subscription := &ConsumerSessionManager{ctx: ctx, source: &pb.Source{Name: testBindingQueueName}, bd: bd}
	result := make(chan lifecycleState, 1)
	go func() {
		state, _ := runStarted(subscription)
		result <- state
	}()
	select {
	case <-creating:
	case <-time.After(time.Second):
		t.Fatal("consumer creation did not start")
	}
	generation := bd.setConnectionState(provider.CONNECTING)
	bd.setConnectionState(provider.CONNECTED)
	subscription.notify(lifecycleStateRecovering, generation)
	close(release)

	select {
	case state := <-result:
		assert.Equal(t, lifecycleStateRecovering, state)
	case <-time.After(time.Second):
		t.Fatal("running did not handle reconnect during consumer creation")
	}
	select {
	case <-consumer.closeCalled:
	default:
		t.Fatal("consumer was not closed")
	}
	connection.AssertExpectations(t)
}

func Test_ConnectionEventsDriveSubscriptionLifecycle(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	newConsumer := func(started chan struct{}) *subscriptionConsumerStub {
		return &subscriptionConsumerStub{
			closeCalled: make(chan struct{}),
			receive: func(ctx context.Context) (ramqp10.IDeliveryContext, error) {
				started <- struct{}{}
				<-ctx.Done()
				return nil, ctx.Err()
			},
		}
	}
	started := make(chan struct{}, 2)
	first, second := newConsumer(started), newConsumer(started)
	connection := &rabbitMQAMQP10ConnectionMock{}
	connection.On("NewConsumer", ctx, mock.Anything, mock.Anything).Return(first, nil).Once()
	connection.On("NewConsumer", ctx, mock.Anything, mock.Anything).Return(second, nil).Once()
	bd := &BrokerDetails{
		ctx:                     ctx,
		ClientIdentifier:        "lifecycle-test",
		Connection:              connection,
		ActiveMessages:          util.NewConcurrentMap(),
		consumerSessionManagers: util.NewConcurrentMap(),
		stateChannel:            make(chan *ramqp10.StateChanged, 5),
		shutdownChan:            make(chan struct{}),
		provider:                waitForConnectProviderStub{wait: func(context.Context) bool { return true }},
	}
	bd.setConnectionState(provider.CONNECTED)
	go bd.watchConnection()
	source := newTestQueueSource()
	result := make(chan error, 1)
	go func() { result <- bd.subscribe(ctx, source, make(chan *pb.Message)) }()
	waitStarted := func(what string) {
		t.Helper()
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatalf("%s did not start receiving", what)
		}
	}
	waitStarted("first consumer")

	// The library reports an unexpected drop as Closed(err), Reconnecting, Open.
	dropped := closedWithError(errors.New("connection forced"))
	bd.stateChannel <- &ramqp10.StateChanged{From: &ramqp10.StateOpen{}, To: dropped}
	bd.stateChannel <- &ramqp10.StateChanged{From: dropped, To: &ramqp10.StateReconnecting{}}
	select {
	case <-first.closeCalled:
	case <-time.After(2 * time.Second):
		t.Fatal("first consumer was not closed on reconnect")
	}
	bd.stateChannel <- &ramqp10.StateChanged{From: &ramqp10.StateReconnecting{}, To: &ramqp10.StateOpen{}}
	waitStarted("replacement consumer")

	bd.stateChannel <- &ramqp10.StateChanged{From: &ramqp10.StateOpen{}, To: &ramqp10.StateClosed{}}
	select {
	case err := <-result:
		assert.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("subscription did not stop when the connection closed")
	}
	select {
	case <-second.closeCalled:
	default:
		t.Fatal("replacement consumer was not closed")
	}
	assert.Equal(t, 0, bd.consumerSessionManagers.Length())
	assert.Equal(t, int64(0), bd.ActiveStreams.Load())
	connection.AssertExpectations(t)
}

func Test_BrokerDetailsSubscribeCountsActiveStream(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	receiving := make(chan struct{})
	consumer := &subscriptionConsumerStub{
		closeCalled: make(chan struct{}),
		receive: func(ctx context.Context) (ramqp10.IDeliveryContext, error) {
			close(receiving)
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	connection := &rabbitMQAMQP10ConnectionMock{}
	connection.On("NewConsumer", ctx, mock.Anything, mock.Anything).Return(consumer, nil).Once()
	bd := &BrokerDetails{ctx: ctx, Connection: connection, ActiveMessages: util.NewConcurrentMap(), consumerSessionManagers: util.NewConcurrentMap()}
	bd.setConnectionState(provider.CONNECTED)
	source := newTestQueueSource()
	result := make(chan error, 1)
	go func() { result <- bd.subscribe(ctx, source, make(chan *pb.Message)) }()

	select {
	case <-receiving:
	case <-time.After(2 * time.Second):
		t.Fatal("consumer did not start receiving")
	}
	assert.Equal(t, int64(1), bd.ActiveStreams.Load())
	cancel()

	select {
	case err := <-result:
		assert.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("subscription did not stop after cancellation")
	}
	assert.Equal(t, int64(0), bd.ActiveStreams.Load())
}

func Test_BrokerDetailsSubscribeDoesNotLeakStreamCountWhenNotStarted(t *testing.T) {
	bd := &BrokerDetails{consumerSessionManagers: util.NewConcurrentMap()}
	bd.ClientDisconnect.Store(true)
	source := &pb.Source{Name: testBindingQueueName, Address: &pb.Address{Name: testBindingQueueName}}

	require.NoError(t, bd.subscribe(context.Background(), source, nil))

	assert.Equal(t, int64(0), bd.ActiveStreams.Load())
}

func Test_SubscriptionRecoveryAttemptsReset(t *testing.T) {
	failingConsumer := func() *subscriptionConsumerStub {
		return &subscriptionConsumerStub{
			closeCalled: make(chan struct{}),
			receive: func(context.Context) (ramqp10.IDeliveryContext, error) {
				return nil, errors.New("link detached")
			},
		}
	}
	source := newTestQueueSource()

	t.Run("consumer that fails immediately keeps counting", func(t *testing.T) {
		subscription := newTestSubscription(t, context.Background(), source, failingConsumer(), nil)
		subscription.recoveryAttempts = 3

		state, _ := runStarted(subscription)

		assert.Equal(t, lifecycleStateRecovering, state)
		assert.Equal(t, 3, subscription.recoveryAttempts)
	})

	t.Run("consumer that was stable starts a fresh count", func(t *testing.T) {
		old := consumerStableDuration
		consumerStableDuration = 0
		t.Cleanup(func() { consumerStableDuration = old })
		subscription := newTestSubscription(t, context.Background(), source, failingConsumer(), nil)
		subscription.recoveryAttempts = 3

		state, _ := runStarted(subscription)

		assert.Equal(t, lifecycleStateRecovering, state)
		assert.Equal(t, 0, subscription.recoveryAttempts)
		assert.NotNil(t, subscription.lastRecoveryError)
	})

	t.Run("connection event is not counted as a failure", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		consumer := &subscriptionConsumerStub{
			closeCalled: make(chan struct{}),
			receive: func(ctx context.Context) (ramqp10.IDeliveryContext, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			},
		}
		subscription := newTestSubscription(t, ctx, source, consumer, nil)
		subscription.recoveryAttempts = 4
		subscription.lastRecoveryError = &lifecycleStateTransitionError{msg: "old"}
		result := make(chan lifecycleState, 1)
		go func() {
			state, _ := runStarted(subscription)
			result <- state
		}()
		time.Sleep(20 * time.Millisecond)

		subscription.notify(lifecycleStateRecovering, 1)

		assert.Equal(t, lifecycleStateRecovering, <-result)
		assert.Equal(t, 0, subscription.recoveryAttempts)
		assert.Nil(t, subscription.lastRecoveryError)
	})
}

func newDisconnectTestBrokerDetails(t *testing.T) (*BrokerDetails, *rabbitMQAMQP10ConnectionMock) {
	t.Helper()
	connection := &rabbitMQAMQP10ConnectionMock{}
	connection.On("Close", mock.Anything).Return(nil).Once()
	bd := &BrokerDetails{
		ctx:                     context.Background(),
		ClientIdentifier:        testSubscriptionClient,
		Connection:              connection,
		consumerSessionManagers: util.NewConcurrentMap(),
		provider:                waitForConnectProviderStub{wait: func(context.Context) bool { return true }},
	}
	bd.setConnectionState(provider.CONNECTED)
	return bd, connection
}

func Test_BrokerDetailsDisconnectStopsRunningSubscription(t *testing.T) {
	var receiving sync.Once
	receiveStarted := make(chan struct{})
	consumer := &subscriptionConsumerStub{
		closeCalled: make(chan struct{}),
		receive: func(ctx context.Context) (ramqp10.IDeliveryContext, error) {
			receiving.Do(func() { close(receiveStarted) })
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	subscription := newTestSubscription(t, context.Background(), newTestQueueSource(), consumer, nil)
	connection, ok := subscription.bd.Connection.(*rabbitMQAMQP10ConnectionMock)
	require.True(t, ok)
	// The mock connection never fails Receive, so only the notification can stop the subscription.
	connection.On("Close", mock.Anything).Return(nil).Once()
	result := make(chan lifecycleState, 1)
	go func() {
		state, _ := runStarted(subscription)
		result <- state
	}()
	select {
	case <-receiveStarted:
	case <-time.After(time.Second):
		t.Fatal("receive worker did not start")
	}

	subscription.bd.disconnect()

	select {
	case state := <-result:
		assert.Equal(t, lifecycleStateStopping, state)
	case <-time.After(time.Second):
		t.Fatal("running subscription did not stop on disconnect")
	}
	select {
	case <-consumer.closeCalled:
	default:
		t.Fatal("consumer was not closed")
	}
	connection.AssertCalled(t, "Close", mock.Anything)
}

func Test_BrokerDetailsDisconnectInterruptsRecoveryBackoff(t *testing.T) {
	bd, _ := newDisconnectTestBrokerDetails(t)
	source := newTestQueueSource()
	// Attempt 4 backs off for 800ms, so only the notification can end it sooner.
	subscription := &ConsumerSessionManager{ctx: context.Background(), source: source, bd: bd, recoveryAttempts: 3}
	bd.consumerSessionManagers.Add(subscriptionKey(source), subscription)
	result := make(chan lifecycleState, 1)
	go func() {
		state, _ := subscription.recovering()
		result <- state
	}()
	time.Sleep(20 * time.Millisecond)

	bd.disconnect()

	select {
	case state := <-result:
		assert.Equal(t, lifecycleStateStopping, state)
	case <-time.After(400 * time.Millisecond):
		t.Fatal("recovering subscription waited out its backoff after disconnect")
	}
}

func Test_BrokerDetailsDisconnectNotifiesEverySubscription(t *testing.T) {
	bd, _ := newDisconnectTestBrokerDetails(t)
	queueSource := newTestQueueSource()
	otherSource := &pb.Source{Name: testBindingStreamName, Type: pb.Source_QUEUE, Address: &pb.Address{Name: testBindingStreamName, Type: pb.Address_TOPIC}}
	subscriptions := []*ConsumerSessionManager{
		{ctx: context.Background(), source: queueSource, bd: bd},
		{ctx: context.Background(), source: otherSource, bd: bd},
	}
	for _, subscription := range subscriptions {
		bd.consumerSessionManagers.Add(subscriptionKey(subscription.source), subscription)
	}

	bd.disconnect()

	for _, subscription := range subscriptions {
		assert.True(t, subscription.peekStopping(), subscriptionKey(subscription.source))
	}
}

func Test_BrokerDetailsDisconnectSkipsNotificationWhenAlreadyDisconnected(t *testing.T) {
	bd := &BrokerDetails{ctx: context.Background(), consumerSessionManagers: util.NewConcurrentMap()}
	bd.setConnectionState(provider.DISCONNECTED)
	source := newTestQueueSource()
	subscription := &ConsumerSessionManager{ctx: context.Background(), source: source, bd: bd}
	bd.consumerSessionManagers.Add(subscriptionKey(source), subscription)

	bd.disconnect()

	assert.False(t, subscription.peekStopping())
}
