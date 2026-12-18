// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package amqp10

import (
	"context"
	"errors"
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
	consumerErr      error
	connectCalls     int
	closeCalls       int
	closedChecks     int
	consumerCalls    int
	declaredStream   string
	declaredTTL      int64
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
	s.consumerRequests <- subscribeStreamConsumerRequest{
		streamName:   streamName,
		consumerName: consumerName,
		offset:       offset,
		singleActive: singleActive,
		handler:      handler,
	}
	return s.consumer, s.consumerErr
}

func (s *subscribeStreamConnectionStub) DeclareStream(streamName string, ttl int64) error {
	s.declaredStream = streamName
	s.declaredTTL = ttl
	return s.declareStreamErr
}

func (s *subscribeStreamConnectionStub) StoreOffset(streamName, consumerName string, offset int64) error {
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
		consumerRequests: make(chan subscribeStreamConsumerRequest, 1),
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
	require.Nil(t, prov.Ack(ctx, message.GetUuid()))

	request.handler(stream.Delivery{
		Message:    stream.Message{Body: []byte("second event")},
		StreamName: source.GetName(),
		Offset:     43,
	})
	secondMessage := <-messages

	const ackAttempts = 50
	for attempt := 2; attempt <= ackAttempts; attempt++ {
		ackErr := prov.Ack(ctx, message.GetUuid())
		require.NotNil(t, ackErr, "ACK attempt %d", attempt)
		assert.Equal(t, "No message with uuid "+message.GetUuid(), ackErr.GetMessage(), "ACK attempt %d", attempt)
	}
	// Simulate an overlapping ACK that looked up the delivery before the first ACK removed it.
	active.Ack()
	require.Equal(t, []storedStreamOffset{{streamName: "events", consumerName: "workers", offset: 42}}, streamConn.storedOffsets)

	secondValue, ok := bd.ActiveMessages.Get(secondMessage.GetUuid())
	require.True(t, ok)
	secondActive, ok := secondValue.(stream.ActiveMessage)
	require.True(t, ok)
	require.Nil(t, prov.Nack(ctx, secondMessage.GetUuid()))
	_, secondMessageActive := bd.ActiveMessages.Get(secondMessage.GetUuid())
	assert.False(t, secondMessageActive, "provider Nack should clear the active stream delivery")
	secondActive.Nack()
	assert.Len(t, streamConn.storedOffsets, 1, "Nack must not store a committed offset")
	assert.Equal(t, int64(2), bd.consumed.Load())

	request.handler(stream.Delivery{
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
	handler := streamMessageHandler(ctx, bd, source, streamConn, source.GetName(), messageChannel, activeDeliveries)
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
