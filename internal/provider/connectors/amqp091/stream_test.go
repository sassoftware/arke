// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package amqp091

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"testing"
	"time"

	pb "github.com/sassoftware/arke/api"
	iamqp "github.com/sassoftware/arke/internal/provider/connectors/amqp"
	"github.com/sassoftware/arke/internal/provider/connectors/amqp/track"
	rabbitstream "github.com/sassoftware/arke/internal/provider/connectors/rabbitmq/stream"
	"github.com/sassoftware/arke/internal/util"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
)

type streamConnectionMock struct {
	mock.Mock
	blockConnect time.Duration
}

func (m *streamConnectionMock) Connect() error {
	args := m.Called()
	if m.blockConnect > 0 {
		time.Sleep(m.blockConnect * time.Second)
	}
	return args.Error(0)
}

func (m *streamConnectionMock) Close() error {
	args := m.Called()
	return args.Error(0)
}

func (m *streamConnectionMock) IsClosed() bool {
	args := m.Called()
	return args.Bool(0)
}

func (m *streamConnectionMock) GetPublisher(_ string, _ string, confirm bool) rabbitstream.Publisher {
	args := m.Called(confirm)
	ret := args.Get(0)
	if ret == nil {
		return nil
	}
	return ret.(rabbitstream.Publisher)
}

func (m *streamConnectionMock) PutPublisher(confirm bool, _ rabbitstream.Publisher) {
	m.Called(confirm)
}

func (m *streamConnectionMock) NewConsumer(streamName string, consumerName string, offset string,
	handler func(rabbitstream.Delivery), singleActive bool) (rabbitstream.Consumer, error) {
	args := m.Called(streamName, consumerName, offset, handler, singleActive)
	msg := stockMessage(stockAddress())
	handler(rabbitstream.Delivery{Message: rabbitstream.Message{Body: msg.GetBody(), Headers: msg.GetHeaders()}, StreamName: streamName, Offset: 5})
	// Wait for handler() to send the message back
	time.Sleep(500 * time.Millisecond)
	ret := args.Get(0)
	if ret == nil {
		return nil, args.Error(1)
	}
	return ret.(*streamConsumerMock), args.Error(1)
}

func (m *streamConnectionMock) DeclareStream(_ string, _ int64) error {
	args := m.Called()
	return args.Error(0)
}

func (m *streamConnectionMock) GetConsumerOffset(streamName string, clientName string) (int64, error) {
	args := m.Called(streamName, clientName)
	return int64(args.Int(0)), args.Error(1)
}

func (m *streamConnectionMock) StoreOffset(streamName string, consumerName string, offset int64) error {
	args := m.Called(streamName, consumerName, offset)
	return args.Error(0)
}

func (m *streamConnectionMock) GetStreamOffset(streamName string) (int64, error) {
	args := m.Called(streamName)
	return int64(args.Int(0)), args.Error(1)
}

type streamPublisherMock struct {
	mock.Mock
}

func (m *streamPublisherMock) Publish(arg1 rabbitstream.Message) error {
	args := m.Called(arg1)
	return args.Error(0)
}

func (m *streamPublisherMock) Confirmations() <-chan rabbitstream.Confirmation {
	args := m.Called()
	ret := args.Get(0)
	if ret == nil {
		return nil
	}
	return ret.(<-chan rabbitstream.Confirmation)
}

func (m *streamPublisherMock) PublisherName() string {
	return ""
}

func (m *streamPublisherMock) StreamName() string {
	args := m.Called()
	return args.Get(0).(string)
}

func (m *streamPublisherMock) Close() error {
	args := m.Called()
	return args.Error(0)
}

type streamConsumerMock struct {
	mock.Mock
}

func Test_declareStreamSkipsKnownAndDoesNotCacheFailure(t *testing.T) {
	streamConnection := &streamConnectionMock{}
	streamConnection.On("DeclareStream").Return(nil).Once()
	bd := &BrokerDetails{StreamConnection: streamConnection, CommonBrokerDetails: iamqp.CommonBrokerDetails{KnownEntities: track.New()}}

	assert.NoError(t, bd.declareStream("stream", 0))
	assert.NoError(t, bd.declareStream("stream", 0))
	assert.True(t, bd.streamKnown("stream"))

	failingConnection := &streamConnectionMock{}
	failingConnection.On("DeclareStream").Return(errors.New("stream failed")).Twice()
	failingBD := &BrokerDetails{StreamConnection: failingConnection, CommonBrokerDetails: iamqp.CommonBrokerDetails{KnownEntities: track.New()}}

	assert.EqualError(t, failingBD.declareStream("failed", 0), "stream failed")
	assert.EqualError(t, failingBD.declareStream("failed", 0), "stream failed")
	assert.False(t, failingBD.streamKnown("failed"))
}

func (m *streamConsumerMock) Close() error {
	args := m.Called()
	return args.Error(0)
}

func stockStreamMessage(msg *pb.Message) rabbitstream.Message {
	return rabbitstream.Message{Body: msg.GetBody(), Headers: msg.GetHeaders()}
}

func Test_PublishStream(t *testing.T) {
	prov := NewAMQP091Provider()

	oldGetClientIdentifier := GetClientIdentifier
	GetClientIdentifier = func(context.Context) (string, error) {
		return "1234", nil
	}

	address := stockAddress()
	address.Type = pb.Address_STREAM
	msg := stockMessage(address)
	expectedMsg := stockStreamMessage(msg)

	pmock := &streamPublisherMock{}
	pmock.On("Publish", expectedMsg).Return(nil)
	smock := &streamConnectionMock{}
	smock.On("Connect").Return(nil)
	smock.On("IsClosed").Return(false)
	smock.On("GetPublisher", false).Return(pmock)
	smock.On("PutPublisher", false)

	oldNewStreamConn := NewStreamConn
	NewStreamConn = func(string, string, *tls.Config) rabbitstream.Connection {
		return smock
	}

	amock := &amqpConnectionMock{}
	amock.On("Connect").Return(nil)

	errs := make(chan amqp091Error)
	amock.On("NotifyClose").Return(errs)
	oldNewAmqpConn091 := NewAmqpConn091
	NewAmqpConn091 = func(string, string, *tls.Config) amqp091ConnectionShim {
		return amock
	}

	defer func() {
		GetClientIdentifier = oldGetClientIdentifier
		NewStreamConn = oldNewStreamConn
		NewAmqpConn091 = oldNewAmqpConn091
	}()

	ctx := context.Background()
	cc := &pb.ConnectionConfiguration{}
	err := prov.Connect(ctx, cc, false)
	defer stopWatcher(ctx, prov)
	assert.Nil(t, err)

	go func() {
		suberr := prov.PublishOne(ctx, msg)
		assert.Nil(t, suberr)
	}()

	time.Sleep(100 * time.Millisecond)

	pmock.AssertExpectations(t)
	smock.AssertExpectations(t)
	amock.AssertExpectations(t)
}

func Test_PublishStreamWithConfirm(t *testing.T) {
	prov := NewAMQP091Provider()

	oldGetClientIdentifier := GetClientIdentifier
	GetClientIdentifier = func(context.Context) (string, error) {
		return "1234", nil
	}

	address := stockAddress()
	address.Type = pb.Address_STREAM
	msg := stockMessage(address)
	msg.Confirm = true
	expectedMsg := stockStreamMessage(msg)

	pcChan := make(chan rabbitstream.Confirmation, 1)
	pcChan <- rabbitstream.Confirmation{Confirmed: true, PublishingID: 500}
	pmock := &streamPublisherMock{}
	pmock.On("Publish", expectedMsg).Return(nil)
	pmock.On("Confirmations").Return((<-chan rabbitstream.Confirmation)(pcChan))
	smock := &streamConnectionMock{}
	smock.On("Connect").Return(nil)
	smock.On("IsClosed").Return(false)
	smock.On("GetPublisher", true).Return(pmock)
	smock.On("PutPublisher", true)

	oldNewStreamConn := NewStreamConn
	NewStreamConn = func(string, string, *tls.Config) rabbitstream.Connection {
		return smock
	}

	amock := &amqpConnectionMock{}
	amock.On("Connect").Return(nil)

	errs := make(chan amqp091Error)
	amock.On("NotifyClose").Return(errs)
	oldNewAmqpConn091 := NewAmqpConn091
	NewAmqpConn091 = func(string, string, *tls.Config) amqp091ConnectionShim {
		return amock
	}

	defer func() {
		GetClientIdentifier = oldGetClientIdentifier
		NewStreamConn = oldNewStreamConn
		NewAmqpConn091 = oldNewAmqpConn091
	}()

	ctx := context.Background()
	cc := &pb.ConnectionConfiguration{}
	err := prov.Connect(ctx, cc, false)
	defer stopWatcher(ctx, prov)
	assert.Nil(t, err)

	go func() {
		suberr := prov.PublishOne(ctx, msg)
		assert.Nil(t, suberr)
	}()

	time.Sleep(100 * time.Millisecond)

	pmock.AssertExpectations(t)
	smock.AssertExpectations(t)
	amock.AssertExpectations(t)
}

func Test_PublishStreamFailed(t *testing.T) {
	prov := NewAMQP091Provider()

	oldGetClientIdentifier := GetClientIdentifier
	GetClientIdentifier = func(context.Context) (string, error) {
		return "1234", nil
	}

	address := stockAddress()
	address.Type = pb.Address_STREAM
	msg := stockMessage(address)
	expectedMsg := stockStreamMessage(msg)

	pmock := &streamPublisherMock{}
	pmock.On("Publish", expectedMsg).Return(errors.New("failed"))
	smock := &streamConnectionMock{}
	smock.On("Connect").Return(nil)
	smock.On("IsClosed").Return(false)
	smock.On("GetPublisher", false).Return(pmock)
	smock.On("PutPublisher", false).Return(nil)

	oldNewStreamConn := NewStreamConn
	NewStreamConn = func(string, string, *tls.Config) rabbitstream.Connection {
		return smock
	}

	amock := &amqpConnectionMock{}
	amock.On("Connect").Return(nil)

	errs := make(chan amqp091Error)
	amock.On("NotifyClose").Return(errs)
	oldNewAmqpConn091 := NewAmqpConn091
	NewAmqpConn091 = func(string, string, *tls.Config) amqp091ConnectionShim {
		return amock
	}

	defer func() {
		GetClientIdentifier = oldGetClientIdentifier
		NewStreamConn = oldNewStreamConn
		NewAmqpConn091 = oldNewAmqpConn091
	}()

	ctx := context.Background()
	cc := &pb.ConnectionConfiguration{}
	err := prov.Connect(ctx, cc, false)
	defer stopWatcher(ctx, prov)
	assert.Nil(t, err)

	suberr := prov.PublishOne(ctx, msg)
	assert.Equal(t, "failed", suberr.Message)

	time.Sleep(100 * time.Millisecond)

	amock.AssertExpectations(t)
	pmock.AssertExpectations(t)
	smock.AssertExpectations(t)
}

func Test_PublishStreamFailedConn(t *testing.T) {
	prov := NewAMQP091Provider()

	oldGetClientIdentifier := GetClientIdentifier
	GetClientIdentifier = func(context.Context) (string, error) {
		return "1234", nil
	}

	address := stockAddress()
	address.Type = pb.Address_STREAM
	msg := stockMessage(address)

	pmock := &streamPublisherMock{}
	smock := &streamConnectionMock{}
	smock.On("Connect").Return(errors.New("Failed connection"))

	oldNewStreamConn := NewStreamConn
	NewStreamConn = func(string, string, *tls.Config) rabbitstream.Connection {
		return smock
	}

	amock := &amqpConnectionMock{}
	amock.On("Connect").Return(nil)

	errs := make(chan amqp091Error)
	amock.On("NotifyClose").Return(errs)
	oldNewAmqpConn091 := NewAmqpConn091
	NewAmqpConn091 = func(string, string, *tls.Config) amqp091ConnectionShim {
		return amock
	}

	defer func() {
		GetClientIdentifier = oldGetClientIdentifier
		NewStreamConn = oldNewStreamConn
		NewAmqpConn091 = oldNewAmqpConn091
	}()

	ctx := context.Background()
	cc := &pb.ConnectionConfiguration{}
	err := prov.Connect(ctx, cc, false)
	defer stopWatcher(ctx, prov)
	assert.Nil(t, err)

	suberr := prov.PublishOne(ctx, msg)
	assert.Equal(t, "failed to create stream connection to broker: Failed connection", suberr.Message)

	time.Sleep(100 * time.Millisecond)

	amock.AssertExpectations(t)
	pmock.AssertExpectations(t)
	smock.AssertExpectations(t)
}

func Test_PublishStreamNotConn(t *testing.T) {
	prov := NewAMQP091Provider()

	oldGetClientIdentifier := GetClientIdentifier
	GetClientIdentifier = func(context.Context) (string, error) {
		return "1234", nil
	}

	address := stockAddress()
	address.Type = pb.Address_STREAM
	msg := stockMessage(address)

	pmock := &streamPublisherMock{}
	smock := &streamConnectionMock{}
	smock.On("Connect").Return(nil)
	smock.On("IsClosed").Return(true)

	oldNewStreamConn := NewStreamConn
	NewStreamConn = func(string, string, *tls.Config) rabbitstream.Connection {
		return smock
	}

	amock := &amqpConnectionMock{}
	amock.On("Connect").Return(nil)

	errs := make(chan amqp091Error)
	amock.On("NotifyClose").Return(errs)
	oldNewAmqpConn091 := NewAmqpConn091
	NewAmqpConn091 = func(string, string, *tls.Config) amqp091ConnectionShim {
		return amock
	}

	defer func() {
		GetClientIdentifier = oldGetClientIdentifier
		NewStreamConn = oldNewStreamConn
		NewAmqpConn091 = oldNewAmqpConn091
	}()

	ctx := context.Background()
	cc := &pb.ConnectionConfiguration{}
	err := prov.Connect(ctx, cc, false)
	defer stopWatcher(ctx, prov)
	assert.Nil(t, err)

	suberr := prov.PublishOne(ctx, msg)
	assert.Equal(t, "connection to broker is closed", suberr.Message)

	time.Sleep(100 * time.Millisecond)

	amock.AssertExpectations(t)
	pmock.AssertExpectations(t)
	smock.AssertExpectations(t)
}

func Test_SubscribeStream(t *testing.T) {
	prov := NewAMQP091Provider()

	oldGetClientIdentifier := GetClientIdentifier
	GetClientIdentifier = func(context.Context) (string, error) {
		return "1234", nil
	}
	smock := &streamConnectionMock{}
	smock.On("Connect").Return(nil)
	smock.On("IsClosed").Return(false)
	smock.On("DeclareStream").Return(nil)

	subjects := make([]string, 0)
	subjects = append(subjects, "subject1")
	address := stockAddress()
	address.Type = pb.Address_STREAM
	src := &pb.Source{Name: "srcname",
		Address:       address,
		Options:       map[string]string{"Offset": "0", "MessageTTL": "500"},
		Type:          pb.Source_STREAM,
		PrefetchCount: 4}

	pmock := &streamConsumerMock{}
	pmock.On("Close").Return(nil)
	smock.On("NewConsumer", src.GetName(), src.GetName(), src.GetOptions()["Offset"], mock.Anything, mock.AnythingOfType("bool")).Return(pmock, nil)
	smock.On("StoreOffset", src.GetName(), src.GetName(), mock.Anything).Return(nil)
	oldNewStreamConn := NewStreamConn
	NewStreamConn = func(string, string, *tls.Config) rabbitstream.Connection {
		return smock
	}

	cmock := &amqpChannelMock{}

	amock := &amqpConnectionMock{}
	amock.On("Connect").Return(nil)
	amock.On("IsClosed").Return(false)
	amock.On("Close").Return(nil)

	errs := make(chan amqp091Error)
	amock.On("NotifyClose").Return(errs)
	oldNewAmqpConn091 := NewAmqpConn091
	NewAmqpConn091 = func(string, string, *tls.Config) amqp091ConnectionShim {
		return amock
	}

	defer func() {
		GetClientIdentifier = oldGetClientIdentifier
		NewAmqpConn091 = oldNewAmqpConn091
		NewStreamConn = oldNewStreamConn
	}()

	ctx, cancel := context.WithCancel(context.Background())
	cc := &pb.ConnectionConfiguration{}
	err := prov.Connect(ctx, cc, false)
	defer stopWatcher(ctx, prov)
	assert.Nil(t, err)
	var msg *pb.Message

	mc := make(chan *pb.Message)
	defer close(mc)

	go func() {
		suberr := prov.Subscribe(ctx, src, mc)
		assert.Nil(t, suberr)
	}()

	msg = <-mc

	err = prov.Ack(ctx, msg.GetUuid())
	assert.NotNil(t, msg)
	assert.Nil(t, err)
	assert.NotNil(t, msg.GetAddress())
	assert.Equal(t, msg.GetAddress(), src.GetAddress())
	assert.Equal(t, msg.GetAddress().GetSubjects(), subjects)

	prov.Disconnect(ctx)
	cancel()
	time.Sleep(1000 * time.Millisecond)

	// address type is STREAM: exchange and binding must NOT be declared
	cmock.AssertNumberOfCalls(t, "ExchangeDeclare", 0)
	cmock.AssertNumberOfCalls(t, "QueueBind", 0)
	cmock.AssertExpectations(t)
	amock.AssertExpectations(t)
	pmock.AssertExpectations(t)
	smock.AssertExpectations(t)
}

func Test_SubscribeStreamBadOpt(t *testing.T) {
	prov := NewAMQP091Provider()

	oldGetClientIdentifier := GetClientIdentifier
	GetClientIdentifier = func(context.Context) (string, error) {
		return "1234", nil
	}
	smock := &streamConnectionMock{}

	pmock := &streamConsumerMock{}
	oldNewStreamConn := NewStreamConn
	NewStreamConn = func(string, string, *tls.Config) rabbitstream.Connection {
		return smock
	}

	cmock := &amqpChannelMock{}

	amock := &amqpConnectionMock{}
	amock.On("Connect").Return(nil)
	amock.On("IsClosed").Return(false)
	amock.On("Close").Return(nil)

	errs := make(chan amqp091Error)
	amock.On("NotifyClose").Return(errs)
	oldNewAmqpConn091 := NewAmqpConn091
	NewAmqpConn091 = func(string, string, *tls.Config) amqp091ConnectionShim {
		return amock
	}

	defer func() {
		GetClientIdentifier = oldGetClientIdentifier
		NewAmqpConn091 = oldNewAmqpConn091
		NewStreamConn = oldNewStreamConn
	}()

	address := stockAddress()
	address.Type = pb.Address_STREAM
	src := &pb.Source{Name: "srcname",
		Address:       address,
		Options:       map[string]string{"Offset": "0", "BadOpt": "true"},
		Type:          pb.Source_STREAM,
		PrefetchCount: 4}

	cc := &pb.ConnectionConfiguration{}
	ctx, cancel := context.WithCancel(context.Background())
	err := prov.Connect(ctx, cc, false)
	defer stopWatcher(ctx, prov)
	assert.Nil(t, err)

	mc := make(chan *pb.Message)
	defer close(mc)

	suberr := prov.Subscribe(ctx, src, mc)
	assert.Equal(t, "streams do not support the following source options: [BadOpt]", suberr.Message)

	prov.Disconnect(ctx)
	cancel()
	amock.AssertExpectations(t)
	pmock.AssertExpectations(t)
	smock.AssertExpectations(t)
	cmock.AssertExpectations(t)
}

func Test_streamSubscribe(t *testing.T) {
	prov := NewAMQP091Provider().(*amqp091provider)

	origNewAmqpConn091 := NewAmqpConn091
	origNewStreamConn := NewStreamConn
	origGetClientIdentifier := GetClientIdentifier
	GetClientIdentifier = func(context.Context) (string, error) {
		return "1234", nil
	}

	defer func() {
		GetClientIdentifier = origGetClientIdentifier
		NewAmqpConn091 = origNewAmqpConn091
		NewStreamConn = origNewStreamConn
	}()

	address := stockAddress()
	address.Type = pb.Address_STREAM
	source := &pb.Source{Name: "srcname",
		Address:       address,
		Options:       map[string]string{"Offset": "0"},
		Type:          pb.Source_STREAM,
		PrefetchCount: 4}

	var subTests = []struct {
		singleActiveConsumerEnabled bool
		consumerGroupCalled         string
		consumerGroupOpt            string
		returnError                 string
	}{
		{false, source.GetName(), "", ""},
		{true, "myConsumerGroup", "myConsumerGroup", ""},
		{true, "", "", "no ConsumerGroup option set"},
	}
	for _, subt := range subTests {
		src := source
		src.SingleActiveConsumer = subt.singleActiveConsumerEnabled

		if subt.singleActiveConsumerEnabled {
			src.Options["ConsumerGroup"] = subt.consumerGroupOpt
		}

		bd := &BrokerDetails{}
		bd.ActiveMessages = util.NewConcurrentMap()
		ctx, cancel := context.WithCancel(context.Background())

		mc := make(chan *pb.Message)
		go func() {
			<-mc
		}()
		defer close(mc)

		errs := make(chan amqp091Error)

		amock := &amqpConnectionMock{}
		amock.On("Connect").Return(nil)
		amock.On("IsClosed").Return(false)
		amock.On("Close").Return(nil)
		amock.On("NotifyClose").Return(errs)
		NewAmqpConn091 = func(string, string, *tls.Config) amqp091ConnectionShim {
			return amock
		}

		cmock := &amqpChannelMock{}
		cmock.On("Close").Return(nil)
		amock.On("NewChannel", false).Return(cmock, nil)
		bd.Connection = amock

		pmock := &streamConsumerMock{}
		pmock.On("Close").Return(nil)

		smock := &streamConnectionMock{}
		smock.On("Connect").Return(nil)
		smock.On("IsClosed").Return(false)
		smock.On("DeclareStream").Return(nil)
		smock.On("NewConsumer", src.GetName(), subt.consumerGroupCalled, "0", mock.Anything, mock.AnythingOfType("bool")).Return(pmock, nil)

		NewStreamConn = func(string, string, *tls.Config) rabbitstream.Connection {
			return smock
		}

		go func() {
			time.Sleep(1 * time.Second)
			cancel()
		}()

		err := prov.streamSubscribe(ctx, bd, src, mc)

		if subt.returnError == "" {
			assert.Nil(t, err)
		} else {
			assert.NotNil(t, err)
			assert.Contains(t, err.GetMessage(), subt.returnError)
		}
	}
}

func Test_streamSubscribe_NewConsumerResult(t *testing.T) {
	address := stockAddress()
	address.Type = pb.Address_STREAM

	tests := []struct {
		name        string
		consumerNil bool
		consumerErr error
		wantErr     string
	}{
		{
			name:        "consumer with error returns provider error",
			consumerErr: errors.New("Invalid Offset"),
			wantErr:     "Invalid Offset",
		},
		{
			name:        "nil consumer with error returns provider error",
			consumerNil: true,
			consumerErr: errors.New("connection refused"),
			wantErr:     "connection refused",
		},
		{
			name:        "nil consumer without error returns provider error",
			consumerNil: true,
			wantErr:     "failed to create stream consumer",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			source := &pb.Source{
				Name:          "srcname",
				Address:       address,
				Options:       map[string]string{"Offset": "0"},
				Type:          pb.Source_STREAM,
				PrefetchCount: 4,
			}

			consumer := &streamConsumerMock{}
			consumer.On("Close").Return(nil)
			var consumerResult rabbitstream.Consumer = consumer
			if tt.consumerNil {
				consumerResult = nil
			}

			streamConn := &streamConnectionMock{}
			streamConn.On("IsClosed").Return(false)
			streamConn.On("DeclareStream").Return(nil)
			streamConn.On("NewConsumer", source.GetName(), source.GetName(), "0", mock.Anything, false).
				Return(consumerResult, tt.consumerErr)

			bd := &BrokerDetails{StreamConnection: streamConn}
			bd.ActiveMessages = util.NewConcurrentMap()

			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			messages := make(chan *pb.Message, 1)

			err := NewAMQP091Provider().(*amqp091provider).streamSubscribe(ctx, bd, source, messages)
			if tt.wantErr == "" {
				assert.Nil(t, err)
				consumer.AssertExpectations(t)
			} else {
				if assert.NotNil(t, err) {
					assert.Contains(t, err.GetMessage(), tt.wantErr)
				}
				consumer.AssertNotCalled(t, "Close")
			}
			streamConn.AssertExpectations(t)
		})
	}
}

func Test_streamSubscribeStopsBlockedDeliveryOnCancellation(t *testing.T) {
	address := stockAddress()
	address.Type = pb.Address_STREAM
	source := &pb.Source{
		Name:          "srcname",
		Address:       address,
		Options:       map[string]string{"Offset": "0"},
		Type:          pb.Source_STREAM,
		PrefetchCount: 1,
	}
	consumer := &streamConsumerMock{}
	consumer.On("Close").Return(nil)
	streamConn := &streamConnectionMock{}
	streamConn.On("IsClosed").Return(false).Twice()
	streamConn.On("DeclareStream").Return(nil).Once()
	streamConn.On("NewConsumer", source.GetName(), source.GetName(), "0", mock.Anything, false).
		Return(consumer, nil).Once()

	bd := &BrokerDetails{
		StreamConnection: streamConn,
	}
	bd.ActiveMessages = util.NewConcurrentMap()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	messageChannel := make(chan *pb.Message)
	done := make(chan *pb.Error, 1)
	go func() {
		done <- NewAMQP091Provider().(*amqp091provider).streamSubscribe(ctx, bd, source, messageChannel)
	}()

	assert.Eventually(t, func() bool {
		return bd.ActiveMessages.Length() == 1
	}, time.Second, time.Millisecond, "delivery should be registered while forwarding is blocked")
	cancel()

	select {
	case err := <-done:
		assert.Nil(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("stream subscription did not stop after cancellation")
	}
	assert.Zero(t, bd.ActiveMessages.Length(), "cancelled delivery should not remain active")
	assert.Zero(t, bd.consumed.Load(), "cancelled delivery should not count as consumed")
	assert.Zero(t, bd.ActiveStreams.Load())
	consumer.AssertExpectations(t)
	streamConn.AssertExpectations(t)
}

func Test_SubscribeStreamAutoDeleteOrExclusive(t *testing.T) {
	prov := NewAMQP091Provider()

	oldGetClientIdentifier := GetClientIdentifier
	GetClientIdentifier = func(context.Context) (string, error) {
		return "1234", nil
	}
	smock := &streamConnectionMock{}

	pmock := &streamConsumerMock{}
	oldNewStreamConn := NewStreamConn
	NewStreamConn = func(string, string, *tls.Config) rabbitstream.Connection {
		return smock
	}

	cmock := &amqpChannelMock{}

	amock := &amqpConnectionMock{}
	amock.On("Connect").Return(nil)
	amock.On("IsClosed").Return(false)
	amock.On("Close").Return(nil)

	errs := make(chan amqp091Error)
	amock.On("NotifyClose").Return(errs)
	oldNewAmqpConn091 := NewAmqpConn091
	NewAmqpConn091 = func(string, string, *tls.Config) amqp091ConnectionShim {
		return amock
	}

	defer func() {
		GetClientIdentifier = oldGetClientIdentifier
		NewAmqpConn091 = oldNewAmqpConn091
		NewStreamConn = oldNewStreamConn
	}()

	address := stockAddress()
	address.Type = pb.Address_STREAM
	src := &pb.Source{Name: "srcname",
		Address:       address,
		Options:       map[string]string{"Offset": "0"},
		Exclusive:     false,
		AutoDelete:    true,
		Type:          pb.Source_STREAM,
		PrefetchCount: 4}

	cc := &pb.ConnectionConfiguration{}
	ctx, cancel := context.WithCancel(context.Background())
	err := prov.Connect(ctx, cc, false)
	defer stopWatcher(ctx, prov)
	assert.Nil(t, err)

	mc := make(chan *pb.Message)
	defer close(mc)

	suberr := prov.Subscribe(ctx, src, mc)
	assert.Equal(t, "streams do not support AutoDelete or Exclusive", suberr.Message)

	src.Exclusive = true
	suberr = prov.Subscribe(ctx, src, mc)
	assert.Equal(t, "streams do not support AutoDelete or Exclusive", suberr.Message)

	src.AutoDelete = false
	suberr = prov.Subscribe(ctx, src, mc)
	assert.Equal(t, "streams do not support AutoDelete or Exclusive", suberr.Message)

	prov.Disconnect(ctx)
	cancel()
	amock.AssertExpectations(t)
	pmock.AssertExpectations(t)
	smock.AssertExpectations(t)
	cmock.AssertExpectations(t)
}

func Test_SubscribeStreamInvalidTTL(t *testing.T) {
	prov := NewAMQP091Provider()

	oldGetClientIdentifier := GetClientIdentifier
	GetClientIdentifier = func(context.Context) (string, error) {
		return "1234", nil
	}
	smock := &streamConnectionMock{}
	smock.On("Connect").Return(nil)
	smock.On("IsClosed").Return(false)

	pmock := &streamConsumerMock{}
	oldNewStreamConn := NewStreamConn
	NewStreamConn = func(string, string, *tls.Config) rabbitstream.Connection {
		return smock
	}

	cmock := &amqpChannelMock{}

	amock := &amqpConnectionMock{}
	amock.On("Connect").Return(nil)
	amock.On("IsClosed").Return(false)
	amock.On("Close").Return(nil)

	errs := make(chan amqp091Error)
	amock.On("NotifyClose").Return(errs)
	oldNewAmqpConn091 := NewAmqpConn091
	NewAmqpConn091 = func(string, string, *tls.Config) amqp091ConnectionShim {
		return amock
	}

	defer func() {
		GetClientIdentifier = oldGetClientIdentifier
		NewAmqpConn091 = oldNewAmqpConn091
		NewStreamConn = oldNewStreamConn
	}()

	address := stockAddress()
	address.Type = pb.Address_STREAM
	src := &pb.Source{Name: "srcname",
		Address:       address,
		Options:       map[string]string{"Offset": "0", "MessageTTL": "true"},
		Type:          pb.Source_STREAM,
		PrefetchCount: 4}

	cc := &pb.ConnectionConfiguration{}
	ctx, cancel := context.WithCancel(context.Background())
	err := prov.Connect(ctx, cc, false)
	defer stopWatcher(ctx, prov)
	assert.Nil(t, err)

	mc := make(chan *pb.Message)
	defer close(mc)

	suberr := prov.Subscribe(ctx, src, mc)
	assert.Equal(t, "value for MessageTTL option must be a quoted integer", suberr.Message)

	prov.Disconnect(ctx)
	cancel()
	amock.AssertExpectations(t)
	pmock.AssertExpectations(t)
	smock.AssertExpectations(t)
	cmock.AssertExpectations(t)
}

func Test_SubscribeStreamFailedConn(t *testing.T) {
	prov := NewAMQP091Provider()

	oldGetClientIdentifier := GetClientIdentifier
	GetClientIdentifier = func(context.Context) (string, error) {
		return "1234", nil
	}
	smock := &streamConnectionMock{}
	smock.On("Connect").Return(errors.New("Failed Connection"))

	pmock := &streamConsumerMock{}
	oldNewStreamConn := NewStreamConn
	NewStreamConn = func(string, string, *tls.Config) rabbitstream.Connection {
		return smock
	}

	cmock := &amqpChannelMock{}

	amock := &amqpConnectionMock{}
	amock.On("Connect").Return(nil)
	amock.On("IsClosed").Return(false)
	amock.On("Close").Return(nil)

	errs := make(chan amqp091Error)
	amock.On("NotifyClose").Return(errs)
	oldNewAmqpConn091 := NewAmqpConn091
	NewAmqpConn091 = func(string, string, *tls.Config) amqp091ConnectionShim {
		return amock
	}

	defer func() {
		GetClientIdentifier = oldGetClientIdentifier
		NewAmqpConn091 = oldNewAmqpConn091
		NewStreamConn = oldNewStreamConn
	}()

	address := stockAddress()
	address.Type = pb.Address_STREAM
	src := &pb.Source{Name: "srcname",
		Address:       address,
		Options:       map[string]string{"Offset": "0"},
		Type:          pb.Source_STREAM,
		PrefetchCount: 4}

	cc := &pb.ConnectionConfiguration{}
	err := prov.Connect(ctx, cc, false)
	defer stopWatcher(ctx, prov)
	assert.Nil(t, err)

	mc := make(chan *pb.Message)
	defer close(mc)

	suberr := prov.Subscribe(ctx, src, mc)
	assert.Equal(t, "failed to create stream connection to broker: Failed Connection", suberr.Message)

	prov.Disconnect(ctx)
	amock.AssertExpectations(t)
	pmock.AssertExpectations(t)
	smock.AssertExpectations(t)
	cmock.AssertExpectations(t)
}

func Test_SubscribeStreamNotConn(t *testing.T) {
	prov := NewAMQP091Provider()

	oldGetClientIdentifier := GetClientIdentifier
	GetClientIdentifier = func(context.Context) (string, error) {
		return "1234", nil
	}
	smock := &streamConnectionMock{}
	smock.On("Connect").Return(nil)
	smock.On("IsClosed").Return(true)

	pmock := &streamConsumerMock{}
	oldNewStreamConn := NewStreamConn
	NewStreamConn = func(string, string, *tls.Config) rabbitstream.Connection {
		return smock
	}

	cmock := &amqpChannelMock{}

	amock := &amqpConnectionMock{}
	amock.On("Connect").Return(nil)
	amock.On("IsClosed").Return(false)
	amock.On("Close").Return(nil)

	errs := make(chan amqp091Error)
	amock.On("NotifyClose").Return(errs)
	oldNewAmqpConn091 := NewAmqpConn091
	NewAmqpConn091 = func(string, string, *tls.Config) amqp091ConnectionShim {
		return amock
	}

	defer func() {
		GetClientIdentifier = oldGetClientIdentifier
		NewAmqpConn091 = oldNewAmqpConn091
		NewStreamConn = oldNewStreamConn
	}()

	address := stockAddress()
	address.Type = pb.Address_STREAM
	src := &pb.Source{Name: "srcname",
		Address:       address,
		Options:       map[string]string{"Offset": "0"},
		Type:          pb.Source_STREAM,
		PrefetchCount: 4}

	cc := &pb.ConnectionConfiguration{}
	err := prov.Connect(ctx, cc, false)
	defer stopWatcher(ctx, prov)
	assert.Nil(t, err)

	mc := make(chan *pb.Message)
	defer close(mc)

	suberr := prov.Subscribe(ctx, src, mc)
	assert.Equal(t, "connection to broker is closed", suberr.Message)

	prov.Disconnect(ctx)
	amock.AssertExpectations(t)
	pmock.AssertExpectations(t)
	smock.AssertExpectations(t)
	cmock.AssertExpectations(t)
}

func Test_SubscribeStreamFailedDeclare(t *testing.T) {
	prov := NewAMQP091Provider()

	oldGetClientIdentifier := GetClientIdentifier
	GetClientIdentifier = func(context.Context) (string, error) {
		return "1234", nil
	}
	smock := &streamConnectionMock{}
	smock.On("Connect").Return(nil)
	smock.On("IsClosed").Return(false)
	smock.On("DeclareStream").Return(errors.New("Failed stream declare"))

	pmock := &streamConsumerMock{}
	oldNewStreamConn := NewStreamConn
	NewStreamConn = func(string, string, *tls.Config) rabbitstream.Connection {
		return smock
	}

	cmock := &amqpChannelMock{}

	amock := &amqpConnectionMock{}
	amock.On("Connect").Return(nil)
	amock.On("IsClosed").Return(false)
	amock.On("Close").Return(nil)

	errs := make(chan amqp091Error)
	amock.On("NotifyClose").Return(errs)
	oldNewAmqpConn091 := NewAmqpConn091
	NewAmqpConn091 = func(string, string, *tls.Config) amqp091ConnectionShim {
		return amock
	}

	defer func() {
		GetClientIdentifier = oldGetClientIdentifier
		NewAmqpConn091 = oldNewAmqpConn091
		NewStreamConn = oldNewStreamConn
	}()

	address := stockAddress()
	address.Type = pb.Address_STREAM
	src := &pb.Source{Name: "srcname",
		Address:       address,
		Options:       map[string]string{"Offset": "0", "MessageTTL": "500"},
		Type:          pb.Source_STREAM,
		PrefetchCount: 4}

	ctx, cancel := context.WithCancel(context.Background())
	cc := &pb.ConnectionConfiguration{}
	err := prov.Connect(ctx, cc, false)
	defer stopWatcher(ctx, prov)
	assert.Nil(t, err)

	mc := make(chan *pb.Message)
	defer close(mc)

	suberr := prov.Subscribe(ctx, src, mc)
	assert.Equal(t, "failed to declare stream: Failed stream declare", suberr.GetMessage())
	assert.True(t, suberr.GetIsFatal())

	prov.Disconnect(ctx)
	cancel()
	time.Sleep(500 * time.Millisecond)

	amock.AssertExpectations(t)
	pmock.AssertExpectations(t)
	smock.AssertExpectations(t)
	cmock.AssertExpectations(t)
}

func Test_StreamRetry(t *testing.T) {
	prov := NewAMQP091Provider()

	oldGetClientIdentifier := GetClientIdentifier
	GetClientIdentifier = func(context.Context) (string, error) {
		return "1234", nil
	}

	address := stockAddress()
	address.Type = pb.Address_STREAM
	src := &pb.Source{Name: "srcname",
		Address:       address,
		Options:       map[string]string{"Offset": "0", "MessageTTL": "500"},
		Type:          pb.Source_STREAM,
		PrefetchCount: 4}

	smock := &streamConnectionMock{}
	smock.On("Connect").Return(nil)
	smock.On("IsClosed").Return(false)
	smock.On("DeclareStream").Return(nil)

	pmock := &streamConsumerMock{}
	pmock.On("Close").Return(nil)
	smock.On("NewConsumer", src.GetName(), src.GetName(), src.GetOptions()["Offset"], mock.Anything, mock.AnythingOfType("bool")).Return(pmock, nil)
	oldNewStreamConn := NewStreamConn
	NewStreamConn = func(string, string, *tls.Config) rabbitstream.Connection {
		return smock
	}

	cmock := &amqpChannelMock{}

	amock := &amqpConnectionMock{}
	amock.On("Connect").Return(nil)
	amock.On("IsClosed").Return(false)
	amock.On("Close").Return(nil)

	errs := make(chan amqp091Error)
	amock.On("NotifyClose").Return(errs)
	oldNewAmqpConn091 := NewAmqpConn091
	NewAmqpConn091 = func(string, string, *tls.Config) amqp091ConnectionShim {
		return amock
	}

	defer func() {
		GetClientIdentifier = oldGetClientIdentifier
		NewAmqpConn091 = oldNewAmqpConn091
		NewStreamConn = oldNewStreamConn
	}()

	ctx, cancel := context.WithCancel(context.Background())
	cc := &pb.ConnectionConfiguration{}
	err := prov.Connect(ctx, cc, false)
	defer stopWatcher(ctx, prov)
	assert.Nil(t, err)
	var msg *pb.Message

	mc := make(chan *pb.Message)
	defer close(mc)

	go func() {
		suberr := prov.Subscribe(ctx, src, mc)
		assert.Nil(t, suberr)
	}()

	msg = <-mc

	assert.NotNil(t, msg)
	err = prov.Retry(ctx, src, msg.GetUuid(), 1)
	assert.Nil(t, err)

	prov.Disconnect(ctx)
	cancel()
	time.Sleep(1000 * time.Millisecond)

	amock.AssertExpectations(t)
	pmock.AssertExpectations(t)
	smock.AssertExpectations(t)
	cmock.AssertExpectations(t)
}

func Test_Subscribe_Stream_DeclareOnly(t *testing.T) {
	oldGetClientIdentifier := GetClientIdentifier
	GetClientIdentifier = func(context.Context) (string, error) {
		return "1234", nil
	}

	oldNewAmqpConn091 := NewAmqpConn091

	defer func() {
		GetClientIdentifier = oldGetClientIdentifier
		NewAmqpConn091 = oldNewAmqpConn091
	}()

	var declareOnlyTests = []struct {
		declareError error
	}{
		{nil},
		{errors.New("declareError")},
	}

	for _, dot := range declareOnlyTests {
		t.Run(fmt.Sprintf("DeclareOnlyTests declareError %s", dot.declareError),
			func(t *testing.T) {
				prov := NewAMQP091Provider()

				addr := &pb.Address{Subjects: []string{"routingkey"}, Name: "address", Type: pb.Address_STREAM}
				src := &pb.Source{Address: addr, Name: "queue", Type: pb.Source_STREAM, DeclareOnly: true}

				smock := &streamConnectionMock{}
				smock.On("Connect").Return(nil)
				smock.On("IsClosed").Return(false)
				smock.On("DeclareStream").Return(dot.declareError)

				oldNewStreamConn := NewStreamConn
				NewStreamConn = func(string, string, *tls.Config) rabbitstream.Connection {
					return smock
				}

				amock := &amqpConnectionMock{}
				amock.On("Connect").Return(nil)

				errs := make(chan amqp091Error)
				amock.On("NotifyClose").Return(errs)

				NewAmqpConn091 = func(string, string, *tls.Config) amqp091ConnectionShim {
					return amock
				}

				defer func() {
					NewStreamConn = oldNewStreamConn
				}()

				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				cc := &pb.ConnectionConfiguration{}
				err := prov.Connect(ctx, cc, false)
				assert.Nil(t, err)
				defer stopWatcher(ctx, prov)

				mc := make(chan *pb.Message)
				defer close(mc)

				err = prov.Subscribe(ctx, src, mc)
				if dot.declareError == nil {
					assert.Nil(t, err)
				} else {
					assert.NotNil(t, err)
				}
				smock.AssertExpectations(t)
				amock.AssertExpectations(t)
			})
	}
}

// Test_streamSubscribe_ExchangeAndBindingDeclaration verifies that
// when subscribing to a Source_STREAM source, an exchange and
// binding are declared on the AMQP channel if (and only if) the address type
// is NOT Address_STREAM.
func Test_streamSubscribe_ExchangeAndBindingDeclaration(t *testing.T) {
	tests := map[string]struct {
		addressType           pb.Address_TargetType
		expectExchangeDeclare bool
		expectQueueBind       bool
		needsManagementServer bool // cleanupBindings makes HTTP calls only when bindings are actually declared
	}{
		"non-stream address type declares exchange and binding": {
			addressType:           pb.Address_TOPIC,
			expectExchangeDeclare: true,
			expectQueueBind:       true,
			needsManagementServer: true,
		},
		"stream address type skips exchange and binding": {
			addressType:           pb.Address_STREAM,
			expectExchangeDeclare: false,
			expectQueueBind:       false,
			needsManagementServer: false,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			prov := NewAMQP091Provider()

			oldGetClientIdentifier := GetClientIdentifier
			GetClientIdentifier = func(context.Context) (string, error) {
				return "1234", nil
			}
			oldNewAmqpConn091 := NewAmqpConn091
			oldNewStreamConn := NewStreamConn
			defer func() {
				GetClientIdentifier = oldGetClientIdentifier
				NewAmqpConn091 = oldNewAmqpConn091
				NewStreamConn = oldNewStreamConn
			}()

			const addressName = "addressName"
			const sourceName = "srcName"
			addr := &pb.Address{
				Name:     addressName,
				Subjects: []string{"subject1"},
				Type:     tc.addressType,
			}
			src := &pb.Source{
				Name:        sourceName,
				Address:     addr,
				Type:        pb.Source_STREAM,
				Options:     map[string]string{"Offset": "0"},
				DeclareOnly: true, // stop after declare; avoids consumer setup
			}

			// stream connection mock
			smock := &streamConnectionMock{}
			smock.On("Connect").Return(nil)
			smock.On("IsClosed").Return(false)
			smock.On("DeclareStream").Return(nil)
			NewStreamConn = func(string, string, *tls.Config) rabbitstream.Connection {
				return smock
			}

			// amqp channel mock – ExchangeDeclare and QueueBind are only
			// expected when the address type is not Address_STREAM
			cmock := &amqpChannelMock{}
			if tc.expectExchangeDeclare {
				cmock.On("ExchangeDeclare", addressName, "topic", false).Return(nil)
			}
			if tc.expectQueueBind {
				cmock.On("QueueBind", sourceName, "subject1", addressName, mock.Anything).Return(nil)
			}

			// amqp connection mock
			amock := &amqpConnectionMock{}
			amock.On("Connect").Return(nil)
			errs := make(chan amqp091Error)
			amock.On("NotifyClose").Return(errs)
			if tc.expectExchangeDeclare {
				// declareExchange calls StandbyChannel to obtain the channel used
				// for ExchangeDeclare; wire it up only when it is expected to be called.
				amock.On("StandbyChannel").Return(cmock, nil)
			}
			NewAmqpConn091 = func(string, string, *tls.Config) amqp091ConnectionShim {
				return amock
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			cc := &pb.ConnectionConfiguration{}

			// The cleanupBindings call inside declareBinding issues an HTTP
			// request to the management API; wire that up when needed.
			if tc.needsManagementServer {
				msrv := mockManagementRequestServer()
				defer msrv.Close()
				u, serr := url.Parse(msrv.URL)
				assert.Nil(t, serr)
				cc.Host = u.Hostname()
				cc.Tenant = testTenant
				i, _ := strconv.Atoi(u.Port())
				cc.AdminPort = int32(i) //nolint:gosec
			}

			connectErr := prov.Connect(ctx, cc, false)
			assert.Nil(t, connectErr)

			mc := make(chan *pb.Message)
			defer close(mc)

			subscribeErr := prov.Subscribe(ctx, src, mc)
			assert.Nil(t, subscribeErr)

			// Core assertions: verify exchange and binding call counts
			cmock.AssertNumberOfCalls(t, "ExchangeDeclare", func() int {
				if tc.expectExchangeDeclare {
					return 1
				}
				return 0
			}())
			cmock.AssertNumberOfCalls(t, "QueueBind", func() int {
				if tc.expectQueueBind {
					return 1
				}
				return 0
			}())

			cmock.AssertExpectations(t)
			amock.AssertExpectations(t)
			smock.AssertExpectations(t)
		})
	}
}
