// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package amqp10

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	rabbitmqamqp "github.com/rabbitmq/rabbitmq-amqp-go-client/pkg/rabbitmqamqp"
	pb "github.com/sassoftware/arke/api"
	"github.com/sassoftware/arke/internal/provider"
	"github.com/sassoftware/arke/internal/provider/connectors/amqp"
	"github.com/sassoftware/arke/internal/provider/connectors/rabbitmq/stream"
	"github.com/sassoftware/arke/internal/util"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

type subscribeStreamConsumerRequest struct {
	streamName   string
	consumerName string
	offset       string
	singleActive bool
	handler      func(stream.Delivery)
}

type subscribeStreamConnectionStub struct {
	stream.Connection
	closed           bool
	connectErr       error
	closeErr         error
	declareStreamErr error
	consumer         stream.Consumer
	consumerFactory  func() stream.Consumer
	consumerErr      error
	connectCalls     int
	closeCalls       int
	closedChecks     int
	consumerCalls    int
	declaredStream   string
	declaredTTL      int64
	storeOffsetErr   error
	storedOffsets    []storedStreamOffset
	consumerRequests chan subscribeStreamConsumerRequest
}

type storedStreamOffset struct {
	streamName   string
	consumerName string
	offset       int64
}

func (s *subscribeStreamConnectionStub) Connect() error {
	s.connectCalls++
	if s.connectErr == nil {
		s.closed = false
	}
	return s.connectErr
}

func (s *subscribeStreamConnectionStub) Close() error {
	s.closeCalls++
	s.closed = true
	return s.closeErr
}

func (s *subscribeStreamConnectionStub) IsClosed() bool {
	s.closedChecks++
	return s.closed
}

func (s *subscribeStreamConnectionStub) NewConsumer(streamName, consumerName, offset string, handler func(stream.Delivery), singleActive bool) (stream.Consumer, error) {
	s.consumerCalls++
	consumer := s.consumer
	if s.consumerFactory != nil {
		consumer = s.consumerFactory()
	}
	s.consumerRequests <- subscribeStreamConsumerRequest{
		streamName:   streamName,
		consumerName: consumerName,
		offset:       offset,
		singleActive: singleActive,
		handler:      handler,
	}
	return consumer, s.consumerErr
}

func (s *subscribeStreamConnectionStub) DeclareStream(streamName string, ttl int64) error {
	s.declaredStream = streamName
	s.declaredTTL = ttl
	return s.declareStreamErr
}

func (s *subscribeStreamConnectionStub) StoreOffset(streamName, consumerName string, offset int64) error {
	if s.storeOffsetErr != nil {
		return s.storeOffsetErr
	}
	s.storedOffsets = append(s.storedOffsets, storedStreamOffset{
		streamName:   streamName,
		consumerName: consumerName,
		offset:       offset,
	})
	return nil
}

type subscribeStreamConsumerStub struct {
	closed bool
}

func (s *subscribeStreamConsumerStub) Close() error {
	s.closed = true
	return nil
}

func newStreamSubscribeSource() *pb.Source {
	return &pb.Source{
		Name:    "events",
		Type:    pb.Source_STREAM,
		Address: &pb.Address{Name: "events", Type: pb.Address_STREAM},
		Options: map[string]string{},
	}
}

func newStreamSubscribeFixture(t *testing.T, streamConn *subscribeStreamConnectionStub) (*rabbitMQAMQP10Provider, *BrokerDetails, context.Context) {
	t.Helper()
	ctx, clientIdentifier := newTestProviderContext(t, "stream-subscribe")
	bd := &BrokerDetails{
		StreamConnection: streamConn,
		CommonBrokerDetails: amqp.CommonBrokerDetails{
			ClientIdentifier: clientIdentifier,
			ActiveMessages:   util.NewConcurrentMap(),
		},
	}
	prov := newTestRabbitMQAMQP10Provider()
	prov.connections.Add(clientIdentifier, bd)
	return prov, bd, ctx
}

func newSubscribeStreamConnectionStub() *subscribeStreamConnectionStub {
	return &subscribeStreamConnectionStub{
		consumerRequests: make(chan subscribeStreamConsumerRequest, 10),
	}
}

func Test_AMQP10StreamSubscribeDeclareOnlyDeclaresStream(t *testing.T) {
	source := newStreamSubscribeSource()
	source.DeclareOnly = true
	source.Options["MessageTTL"] = "1500"
	streamConn := newSubscribeStreamConnectionStub()
	prov, bd, ctx := newStreamSubscribeFixture(t, streamConn)

	err := prov.Subscribe(ctx, source, nil)

	require.Nil(t, err)
	assert.Equal(t, source.GetName(), streamConn.declaredStream)
	assert.EqualValues(t, 1500, streamConn.declaredTTL)
	assert.True(t, bd.EntityTracker().StreamExists(source.GetName()))
	assert.Zero(t, streamConn.consumerCalls)
	assert.Zero(t, bd.ActiveStreams.Load())
}

func Test_AMQP10StreamSubscribeUpdatesLastPubSubEvent(t *testing.T) {
	source := newStreamSubscribeSource()
	source.DeclareOnly = true
	streamConn := newSubscribeStreamConnectionStub()
	prov, bd, ctx := newStreamSubscribeFixture(t, streamConn)
	lastEvent := time.Now().Add(-time.Minute)
	bd.LastPubSubEvent = lastEvent

	err := prov.Subscribe(ctx, source, nil)

	require.Nil(t, err)
	assert.True(t, bd.LastPubSubEventTime().After(lastEvent))
}

func Test_AMQP10StreamSubscribeRejectsInvalidSourceConfiguration(t *testing.T) {
	for _, tt := range []struct {
		name         string
		configure    func(*pb.Source)
		wantMessage  string
		closedChecks int
	}{
		{
			name: "unsupported option",
			configure: func(source *pb.Source) {
				source.Options["Unsupported"] = "value"
			},
			wantMessage: "Unsupported",
		},
		{
			name: "auto delete",
			configure: func(source *pb.Source) {
				source.AutoDelete = true
			},
			wantMessage: "do not support AutoDelete or Exclusive",
		},
		{
			name: "exclusive",
			configure: func(source *pb.Source) {
				source.Exclusive = true
			},
			wantMessage: "do not support AutoDelete or Exclusive",
		},
		{
			name: "invalid message TTL",
			configure: func(source *pb.Source) {
				source.Options["MessageTTL"] = "invalid"
			},
			wantMessage:  "value for MessageTTL option must be a quoted integer",
			closedChecks: 2,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := newStreamSubscribeSource()
			tt.configure(source)
			streamConn := newSubscribeStreamConnectionStub()
			prov, _, ctx := newStreamSubscribeFixture(t, streamConn)

			err := prov.Subscribe(ctx, source, nil)

			require.NotNil(t, err)
			assert.Contains(t, err.GetMessage(), tt.wantMessage)
			assert.Equal(t, tt.closedChecks, streamConn.closedChecks)
			assert.Empty(t, streamConn.declaredStream)
		})
	}
}

func Test_AMQP10StreamSubscribeDoesNotTrackFailedDeclaration(t *testing.T) {
	source := newStreamSubscribeSource()
	streamConn := newSubscribeStreamConnectionStub()
	streamConn.declareStreamErr = errors.New("declare failed")
	prov, bd, ctx := newStreamSubscribeFixture(t, streamConn)

	err := prov.Subscribe(ctx, source, nil)

	require.NotNil(t, err)
	assert.True(t, err.GetIsFatal())
	assert.Contains(t, err.GetMessage(), "declare failed")
	assert.False(t, bd.EntityTracker().StreamExists(source.GetName()))
}

func Test_AMQP10StreamSubscribeDeclaresExchangeAndBindingForNonStreamAddress(t *testing.T) {
	source := newStreamSubscribeSource()
	source.DeclareOnly = true
	source.Address = &pb.Address{
		Name:     "events-exchange",
		Type:     pb.Address_TOPIC,
		Subjects: []string{"events.created"},
	}
	streamConn := newSubscribeStreamConnectionStub()
	prov, bd, ctx := newStreamSubscribeFixture(t, streamConn)
	bd.ctx = ctx
	connection := &rabbitMQAMQP10ConnectionMock{}
	bd.Connection = connection
	connection.On("DeclareExchange", ctx, mock.Anything).Return(nil, nil).Once()
	connection.On("DeclareBind", ctx, mock.MatchedBy(func(specification rabbitmqamqp.IBindingSpecification) bool {
		binding, ok := specification.(*rabbitmqamqp.ExchangeToQueueBindingSpecification)
		return ok && binding.SourceExchange == source.GetAddress().GetName() &&
			binding.DestinationQueue == source.GetName() && binding.BindingKey == "events.created"
	})).Return("binding", nil).Once()
	t.Cleanup(func() { connection.AssertExpectations(t) })

	err := prov.Subscribe(ctx, source, nil)

	require.Nil(t, err)
	assert.True(t, bd.exchangeExists(source.GetAddress().GetName()))
	assert.True(t, bd.EntityTracker().StreamExists(source.GetName()))
	connection.AssertNumberOfCalls(t, "DeclareExchange", 1)
	connection.AssertNumberOfCalls(t, "DeclareBind", 1)
}

func Test_AMQP10StreamSubscribeReturnsStreamConnectionError(t *testing.T) {
	source := newStreamSubscribeSource()
	streamConn := newSubscribeStreamConnectionStub()
	streamConn.closed = true
	streamConn.connectErr = errors.New("stream connection failed")
	prov, _, ctx := newStreamSubscribeFixture(t, streamConn)

	err := prov.Subscribe(ctx, source, nil)

	require.NotNil(t, err)
	assert.Contains(t, err.GetMessage(), "failed to create stream connection to broker")
	assert.Contains(t, err.GetMessage(), "stream connection failed")
	assert.Equal(t, 1, streamConn.connectCalls)
}

func Test_AMQP10StreamSubscribeRequiresConsumerGroupForSingleActive(t *testing.T) {
	source := newStreamSubscribeSource()
	source.SingleActiveConsumer = true
	streamConn := newSubscribeStreamConnectionStub()
	prov, _, ctx := newStreamSubscribeFixture(t, streamConn)

	err := prov.Subscribe(ctx, source, nil)

	require.NotNil(t, err)
	assert.Contains(t, err.GetMessage(), "single active consumer requested but no ConsumerGroup option set")
	assert.Zero(t, streamConn.consumerCalls)
}

func Test_AMQP10StreamConnectionString(t *testing.T) {
	for _, tt := range []struct {
		name       string
		tls        bool
		tenant     string
		wantPath   string
		wantScheme string
	}{
		{name: "defaults empty tenant", wantPath: "%2F", wantScheme: "rabbitmq-stream"},
		{name: "escapes tenant and uses TLS scheme", tls: true, tenant: "tenant/a", wantPath: "tenant%2Fa", wantScheme: "rabbitmq-stream+tls"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			bd := newTestBrokerDetails()
			bd.ConnectionConfig.Host = "broker.example"
			bd.ConnectionConfig.Tls = tt.tls
			bd.ConnectionConfig.Tenant = tt.tenant
			bd.ConnectionConfig.Credentials.Username = "user@name"
			bd.ConnectionConfig.Credentials.Password = "pass/word"

			got := streamConnectionString(bd)

			assert.Equal(t, tt.wantScheme+"://user%40name:pass%2Fword@broker.example:5552/"+tt.wantPath, got)
		})
	}
}

func Test_AMQP10StreamSubscribePassesConsumerSettingsAndDeliversMessages(t *testing.T) {
	source := newStreamSubscribeSource()
	source.SingleActiveConsumer = true
	source.PrefetchCount = 2
	source.Options = map[string]string{"Offset": "first", "ConsumerGroup": "workers"}
	consumer := &subscribeStreamConsumerStub{}
	streamConn := newSubscribeStreamConnectionStub()
	streamConn.consumer = consumer
	prov, bd, ctx := newStreamSubscribeFixture(t, streamConn)
	subCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	messages := make(chan *pb.Message, 2)
	done := make(chan *pb.Error, 1)
	go func() {
		done <- prov.Subscribe(subCtx, source, messages)
	}()

	var request subscribeStreamConsumerRequest
	select {
	case request = <-streamConn.consumerRequests:
	case <-time.After(time.Second):
		t.Fatal("stream consumer was not created")
	}
	assert.Equal(t, source.GetName(), request.streamName)
	assert.Equal(t, "workers", request.consumerName)
	assert.Equal(t, "first", request.offset)
	assert.True(t, request.singleActive)

	request.handler(stream.Delivery{
		Message: stream.Message{
			Body: []byte("event"),
			Headers: map[string]string{
				stream.ReceivedTimeHeaderName: "123456",
			},
		},
		StreamName: source.GetName(),
		Offset:     42,
	})

	var message *pb.Message
	select {
	case message = <-messages:
	case <-time.After(time.Second):
		t.Fatal("stream message was not delivered")
	}
	assert.Equal(t, []byte("event"), message.GetBody())
	assert.Equal(t, source.GetAddress(), message.GetAddress())
	assert.Equal(t, "42", message.GetHeaders()[stream.OffsetHeaderName])
	assert.Equal(t, "123456", message.GetHeaders()[stream.TimestampInMSHeaderName])
	assert.Equal(t, int64(1), bd.consumed.Load())

	value, ok := bd.ActiveMessages.Get(message.GetUuid())
	require.True(t, ok)
	active, ok := value.(stream.ActiveMessage)
	require.True(t, ok)
	streamConn.storeOffsetErr = errors.New("offset store failed")
	active.Ack()
	_, stillActive := bd.ActiveMessages.Get(message.GetUuid())
	assert.True(t, stillActive, "failed offset storage should leave the delivery available for another Ack")
	streamConn.storeOffsetErr = nil
	require.Nil(t, prov.Ack(ctx, message.GetUuid()))
	for attempt := 2; attempt <= 50; attempt++ {
		ackErr := prov.Ack(ctx, message.GetUuid())
		require.NotNil(t, ackErr, "ACK attempt %d", attempt)
		assert.Equal(t, "No message with uuid "+message.GetUuid(), ackErr.GetMessage(), "ACK attempt %d", attempt)
	}
	active.Ack()
	active.Nack()
	assert.Equal(t, []storedStreamOffset{{streamName: "events", consumerName: "workers", offset: 42}}, streamConn.storedOffsets)

	request.handler(stream.Delivery{
		Message:    stream.Message{Body: []byte("second event")},
		StreamName: source.GetName(),
		Offset:     43,
	})
	secondMessage := <-messages
	value, ok = bd.ActiveMessages.Get(secondMessage.GetUuid())
	require.True(t, ok)
	secondActive, ok := value.(stream.ActiveMessage)
	require.True(t, ok)
	require.Nil(t, prov.Nack(ctx, secondMessage.GetUuid()))
	var nackWG sync.WaitGroup
	for i := 0; i < 16; i++ {
		nackWG.Add(1)
		go func() {
			defer nackWG.Done()
			secondActive.Nack()
		}()
	}
	nackWG.Wait()
	nackErr := prov.Nack(ctx, secondMessage.GetUuid())
	require.NotNil(t, nackErr)
	assert.Equal(t, "No message with uuid "+secondMessage.GetUuid(), nackErr.GetMessage())
	_, secondMessageActive := bd.ActiveMessages.Get(secondMessage.GetUuid())
	assert.False(t, secondMessageActive, "provider Nack should clear the active stream delivery")
	secondActive.Nack()
	assert.Len(t, streamConn.storedOffsets, 1, "Nack must not store a committed offset")
	assert.Equal(t, int64(2), bd.consumed.Load())

	var restartedRequest subscribeStreamConsumerRequest
	select {
	case restartedRequest = <-streamConn.consumerRequests:
	case <-time.After(time.Second):
		t.Fatal("stream consumer was not restarted after Nack")
	}
	assert.Equal(t, "43", restartedRequest.offset, "restart should resume from the uncommitted nacked offset")
	restartedRequest.handler(stream.Delivery{
		Message:    stream.Message{Body: []byte("redelivered event")},
		StreamName: source.GetName(),
		Offset:     43,
	})
	laterMessage := <-messages
	laterValue, ok := bd.ActiveMessages.Get(laterMessage.GetUuid())
	require.True(t, ok)
	laterActive, ok := laterValue.(stream.ActiveMessage)
	require.True(t, ok)
	laterActive.Ack()
	assert.Equal(t, []storedStreamOffset{
		{streamName: "events", consumerName: "workers", offset: 42},
		{streamName: "events", consumerName: "workers", offset: 43},
	}, streamConn.storedOffsets, "redelivery should be acknowledged from its restarted consumer")
	_, laterMessageActive := bd.ActiveMessages.Get(laterMessage.GetUuid())
	assert.False(t, laterMessageActive)
	assert.Equal(t, int64(3), bd.consumed.Load())

	restartedRequest.handler(stream.Delivery{
		Message:    stream.Message{Body: []byte("unsettled event")},
		StreamName: source.GetName(),
		Offset:     44,
	})
	unsettledMessage := <-messages
	_, ok = bd.ActiveMessages.Get(unsettledMessage.GetUuid())
	require.True(t, ok, "unsettled stream delivery should remain active before subscription teardown")
	const otherSubscriptionMessageID = "other-subscription-message"
	bd.ActiveMessages.Add(otherSubscriptionMessageID, stream.ActiveMessage{})

	cancel()
	select {
	case err := <-done:
		require.Nil(t, err)
	case <-time.After(time.Second):
		t.Fatal("stream subscription did not stop after cancellation")
	}
	assert.True(t, consumer.closed)
	assert.Zero(t, bd.ActiveStreams.Load())
	_, unsettledMessageActive := bd.ActiveMessages.Get(unsettledMessage.GetUuid())
	assert.False(t, unsettledMessageActive, "subscription teardown should clear its unsettled stream delivery")
	_, otherSubscriptionMessageActive := bd.ActiveMessages.Get(otherSubscriptionMessageID)
	assert.True(t, otherSubscriptionMessageActive, "subscription teardown should preserve another subscription's delivery")
}

func Test_AMQP10StreamRetryRemainsUnsupported(t *testing.T) {
	streamConn := newSubscribeStreamConnectionStub()
	prov, bd, ctx := newStreamSubscribeFixture(t, streamConn)
	bd.ActiveMessages.Add("stream-message", stream.ActiveMessage{})

	retryErr := prov.Retry(ctx, newStreamSubscribeSource(), "stream-message", 1)

	require.NotNil(t, retryErr)
	assert.Contains(t, retryErr.GetMessage(), "Delayed retry is not supported for stream")
}

func Test_AMQP10StreamLaterAckCannotAdvancePastNackedOffset(t *testing.T) {
	ctx := context.Background()
	source := newStreamSubscribeSource()
	source.PrefetchCount = 2
	streamConn := newSubscribeStreamConnectionStub()
	bd := &BrokerDetails{CommonBrokerDetails: amqp.CommonBrokerDetails{ActiveMessages: util.NewConcurrentMap()}}
	activeDeliveries := newActiveDeliveryTracker(bd.ActiveMessages)
	messageChannel := make(chan *pb.Message, 2)
	restartRequests := newStreamReplayCoordinator()
	handler := streamMessageHandler(ctx, bd, source, streamConn, source.GetName(), messageChannel, activeDeliveries, restartRequests, 0)

	handler(stream.Delivery{Message: stream.Message{Body: []byte("failed")}, StreamName: source.GetName(), Offset: 10})
	failed := <-messageChannel
	failedValue, ok := bd.ActiveMessages.Get(failed.GetUuid())
	require.True(t, ok)
	failedActive, ok := failedValue.(stream.ActiveMessage)
	require.True(t, ok)
	failedActive.Nack()

	handler(stream.Delivery{Message: stream.Message{Body: []byte("later")}, StreamName: source.GetName(), Offset: 11})
	later := <-messageChannel
	laterValue, ok := bd.ActiveMessages.Get(later.GetUuid())
	require.True(t, ok)
	laterActive, ok := laterValue.(stream.ActiveMessage)
	require.True(t, ok)
	laterActive.Ack()

	assert.Empty(t, streamConn.storedOffsets, "later Ack must not store an offset past the Nacked item")
	request, ok := restartRequests.take()
	require.True(t, ok)
	assert.Equal(t, int64(10), request.offset, "replay should start at the nacked offset")
}

func Test_AMQP10StreamConcurrentNacksCoalesceEarliestOffset(t *testing.T) {
	ctx := context.Background()
	source := newStreamSubscribeSource()
	source.PrefetchCount = 2
	streamConn := newSubscribeStreamConnectionStub()
	bd := &BrokerDetails{CommonBrokerDetails: amqp.CommonBrokerDetails{ActiveMessages: util.NewConcurrentMap()}}
	activeDeliveries := newActiveDeliveryTracker(bd.ActiveMessages)
	messageChannel := make(chan *pb.Message, 2)
	restartRequests := newStreamReplayCoordinator()
	handler := streamMessageHandler(ctx, bd, source, streamConn, source.GetName(), messageChannel, activeDeliveries, restartRequests, 7)

	handler(stream.Delivery{Message: stream.Message{Body: []byte("nack first")}, StreamName: source.GetName(), Offset: 10})
	handler(stream.Delivery{Message: stream.Message{Body: []byte("nack second")}, StreamName: source.GetName(), Offset: 11})
	nackedMessage, secondNackedMessage := <-messageChannel, <-messageChannel
	nackedValue, ok := bd.ActiveMessages.Get(nackedMessage.GetUuid())
	require.True(t, ok)
	nacked, ok := nackedValue.(stream.ActiveMessage)
	require.True(t, ok)
	secondNackedValue, ok := bd.ActiveMessages.Get(secondNackedMessage.GetUuid())
	require.True(t, ok)
	secondNacked, ok := secondNackedValue.(stream.ActiveMessage)
	require.True(t, ok)

	var settlements sync.WaitGroup
	settlements.Add(2)
	go func() {
		defer settlements.Done()
		nacked.Nack()
	}()
	go func() {
		defer settlements.Done()
		secondNacked.Nack()
	}()
	settlements.Wait()

	request, ok := restartRequests.take()
	require.True(t, ok)
	assert.Equal(t, uint64(7), request.generation)
	assert.Equal(t, int64(10), request.offset, "coalesced replay must begin at the earliest failed offset")
	_, ok = restartRequests.take()
	assert.False(t, ok, "coalescing should leave exactly one restart request")
}

func Test_AMQP10StreamMessageHandlerStopsBlockedDeliveryOnCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	source := newStreamSubscribeSource()
	source.PrefetchCount = 1
	streamConn := newSubscribeStreamConnectionStub()
	bd := &BrokerDetails{
		CommonBrokerDetails: amqp.CommonBrokerDetails{
			ActiveMessages: util.NewConcurrentMap(),
		},
	}
	messageChannel := make(chan *pb.Message)
	activeDeliveries := newActiveDeliveryTracker(bd.ActiveMessages)
	handler := streamMessageHandler(ctx, bd, source, streamConn, source.GetName(), messageChannel, activeDeliveries, nil, 0)
	done := make(chan struct{})
	go func() {
		handler(stream.Delivery{
			Message:    stream.Message{Body: []byte("event")},
			StreamName: source.GetName(),
			Offset:     42,
		})
		close(done)
	}()

	require.Eventually(t, func() bool {
		return bd.ActiveMessages.Length() == 1
	}, time.Second, time.Millisecond, "delivery should be registered while forwarding is blocked")
	cancel()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("stream delivery callback did not stop after cancellation")
	}
	assert.Zero(t, bd.ActiveMessages.Length(), "cancelled delivery should not remain active")
	assert.Zero(t, bd.consumed.Load(), "cancelled delivery should not count as consumed")
}

func Test_AMQP10StreamSubscribeReturnsConsumerErrors(t *testing.T) {
	for _, tt := range []struct {
		name        string
		consumer    stream.Consumer
		consumerErr error
		wantMessage string
	}{
		{name: "consumer error", consumer: &subscribeStreamConsumerStub{}, consumerErr: errors.New("invalid offset"), wantMessage: "invalid offset"},
		{name: "nil consumer", wantMessage: "failed to create stream consumer"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := newStreamSubscribeSource()
			streamConn := newSubscribeStreamConnectionStub()
			streamConn.consumer = tt.consumer
			streamConn.consumerErr = tt.consumerErr
			prov, bd, ctx := newStreamSubscribeFixture(t, streamConn)

			err := prov.Subscribe(ctx, source, make(chan *pb.Message))

			require.NotNil(t, err)
			assert.Equal(t, tt.wantMessage, err.GetMessage())
			assert.Zero(t, bd.ActiveStreams.Load())
		})
	}
}

func Test_BrokerDetailsDisconnectClosesStreamConnection(t *testing.T) {
	streamConn := newSubscribeStreamConnectionStub()
	bd := &BrokerDetails{
		StreamConnection: streamConn,
		CommonBrokerDetails: amqp.CommonBrokerDetails{
			ClientIdentifier: "stream-disconnect",
			ActiveMessages:   util.NewConcurrentMap(),
		},
	}
	bd.State.Store(provider.CONNECTED)

	bd.disconnect()

	assert.Equal(t, 1, streamConn.closeCalls)
	assert.Nil(t, bd.StreamConnection)
	assert.Equal(t, uint32(provider.DISCONNECTED), bd.State.Load())
}
