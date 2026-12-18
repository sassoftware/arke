// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package amqp091

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net/url"
	"reflect"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/rabbitmq/rabbitmq-stream-go-client/pkg/amqp"
	"github.com/rabbitmq/rabbitmq-stream-go-client/pkg/message"
	"github.com/rabbitmq/rabbitmq-stream-go-client/pkg/stream"
	pb "github.com/sassoftware/arke/api"
	"github.com/sassoftware/arke/internal/util"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
)

type streamConnectionMock struct {
	mock.Mock
	blockConnect time.Duration
	// handlerOut, when set, takes the handler instead of calling it, so a
	// test can deliver messages and advance the consumer offset itself.
	handlerOut chan stream.MessagesHandler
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

func (m *streamConnectionMock) GetPublisher(_ string, _ string, confirm bool) streamPublisherShim {
	args := m.Called(confirm)
	ret := args.Get(0)
	if ret == nil {
		return nil
	}
	return ret.(streamPublisherShim)
}

func (m *streamConnectionMock) PutPublisher(confirm bool, _ streamPublisherShim) {
	m.Called(confirm)
}

func (m *streamConnectionMock) NewConsumer(streamName string, consumerName string, offset string, prefetch int,
	handler stream.MessagesHandler, singleActive bool) (streamConsumerShim, error) {
	args := m.Called(streamName, consumerName, offset, prefetch, handler, singleActive)
	if m.handlerOut != nil {
		m.handlerOut <- handler
	} else {
		addr := stockAddress()
		addr.Name = streamName
		cCtx := stockStreamConsumerContext()
		sMsg := stockAmqp10Message(stockMessage(addr))
		handler(cCtx, &sMsg)
		// Wait for handler() to send the message back
		time.Sleep(500 * time.Millisecond)
	}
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

func (m *streamConnectionMock) GetPublisherName() string {
	return ""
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

func (m *streamPublisherMock) Publish(_ context.Context, arg1 streamMessage) error {
	args := m.Called(arg1)
	return args.Error(0)
}

func (m *streamPublisherMock) GetPCChannel() chan streamMessageResponseShim {
	args := m.Called()
	ret := args.Get(0)
	if ret == nil {
		return nil
	}
	return ret.(chan streamMessageResponseShim)
}

func (m *streamPublisherMock) GetPublisherName() string {
	return ""
}

func (m *streamPublisherMock) GetStreamName() string {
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

func (m *streamConsumerMock) Close() error {
	args := m.Called()
	return args.Error(0)
}

// Closed mirrors the RabbitMQ HA consumer: it reconnects internally
// and never signals closure, so existing expectations are unaffected.
func (m *streamConsumerMock) Closed() <-chan struct{} {
	return nil
}

type streamMessageResponseShimMock struct {
	confirmed bool
	msg       message.StreamMessage
	err       error
	pubID     int64
}

func (mrs streamMessageResponseShimMock) IsConfirmed() bool {
	return mrs.confirmed
}
func (mrs streamMessageResponseShimMock) GetPublishingId() int64 {
	return mrs.pubID
}
func (mrs streamMessageResponseShimMock) GetError() error {
	return mrs.err
}
func (mrs streamMessageResponseShimMock) GetMessage() message.StreamMessage {
	return mrs.msg
}

func stockStreamMessage(msg *pb.Message) streamMessage {
	expectedMsg := streamMessage{}
	expectedMsg.Body = msg.GetBody()
	expectedMsg.Headers = make(map[string]string)
	expectedMsg.Headers["Content-Type"] = msg.Headers["Content-Type"]
	expectedMsg.Headers["Content-Encoding"] = msg.Headers["Content-Encoding"]
	expectedMsg.Headers["Additional-Header"] = msg.Headers["Additional-Header"]

	return expectedMsg
}

func stockAmqp10Message(msg *pb.Message) amqp.Message {
	sMsg := amqp.Message{}
	sMsg.Data = [][]byte{msg.GetBody()}
	return sMsg
}

func stockMessageConfirm(orig streamMessage) message.StreamMessage {
	newMsg := toStreamMessage(orig)

	appProps := newMsg.GetApplicationProperties()
	props := newMsg.GetMessageProperties()
	amqpMessage := &amqp.Message{Properties: props, ApplicationProperties: appProps, Data: newMsg.GetData()}
	v := reflect.ValueOf(newMsg).Elem()
	fieldValue := v.FieldByName("message")
	fieldValue = reflect.NewAt(fieldValue.Type(), unsafe.Pointer(fieldValue.UnsafeAddr())).Elem()
	fieldValue.Set(reflect.ValueOf(amqpMessage))

	return newMsg
}

func stockStreamConsumerContext() stream.ConsumerContext {
	con := &stream.Consumer{}
	setFieldValue(con, "currentOffset", int64(5))
	newMux := new(sync.RWMutex)
	setFieldValue(con, "mutex", newMux)
	return stream.ConsumerContext{Consumer: con}
}

func setFieldValue(target any, fieldName string, value any) {
	rv := reflect.ValueOf(target)
	for rv.Kind() == reflect.Pointer && !rv.IsNil() {
		rv = rv.Elem()
	}
	if !rv.CanAddr() {
		panic("target must be addressable")
	}
	if rv.Kind() != reflect.Struct {
		panic(fmt.Sprintf(
			"unable to set the '%s' field value of the type %T, target must be a struct",
			fieldName,
			target,
		))
	}
	rf := rv.FieldByName(fieldName)

	reflect.NewAt(rf.Type(), unsafe.Pointer(rf.UnsafeAddr())).Elem().Set(reflect.ValueOf(value))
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
	NewStreamConn = func(string, string, *tls.Config) streamConnectionShim {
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

	confirmMsg := stockMessageConfirm(expectedMsg)
	confirmMsg.SetPublishingId(500)
	resp := streamMessageResponseShimMock{
		msg:       confirmMsg,
		confirmed: true,
		pubID:     500,
		err:       nil,
	}

	pcChan := make(chan streamMessageResponseShim, 1)
	pcChan <- resp
	pmock := &streamPublisherMock{}
	pmock.On("Publish", expectedMsg).Return(nil)
	pmock.On("GetPCChannel").Return(pcChan)
	smock := &streamConnectionMock{}
	smock.On("Connect").Return(nil)
	smock.On("IsClosed").Return(false)
	smock.On("GetPublisher", true).Return(pmock)
	smock.On("PutPublisher", true)

	oldNewStreamConn := NewStreamConn
	NewStreamConn = func(string, string, *tls.Config) streamConnectionShim {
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
	NewStreamConn = func(string, string, *tls.Config) streamConnectionShim {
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
	NewStreamConn = func(string, string, *tls.Config) streamConnectionShim {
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
	NewStreamConn = func(string, string, *tls.Config) streamConnectionShim {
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
	src := &pb.Source{Name: testSrcName,
		Address:       address,
		Options:       map[string]string{offsetOption: "0", testMessageTTLOption: "500"},
		Type:          pb.Source_STREAM,
		PrefetchCount: 4}

	pmock := &streamConsumerMock{}
	pmock.On("Close").Return(nil)
	smock.On("NewConsumer", src.GetName(), src.GetName(), src.GetOptions()["Offset"], int(src.GetPrefetchCount()), mock.Anything, mock.AnythingOfType("bool")).Return(pmock, nil)
	smock.On("StoreOffset", src.GetName(), src.GetName(), mock.Anything).Return(nil)
	oldNewStreamConn := NewStreamConn
	NewStreamConn = func(string, string, *tls.Config) streamConnectionShim {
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
	NewStreamConn = func(string, string, *tls.Config) streamConnectionShim {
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
	src := &pb.Source{Name: testSrcName,
		Address:       address,
		Options:       map[string]string{offsetOption: "0", "BadOpt": "true"},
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
	source := &pb.Source{Name: testSrcName,
		Address:       address,
		Options:       map[string]string{offsetOption: "0"},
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
		bd.activeMessages = util.NewConcurrentMap()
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
		smock.On("NewConsumer", src.GetName(), subt.consumerGroupCalled, "0", int(src.GetPrefetchCount()), mock.Anything, mock.AnythingOfType("bool")).Return(pmock, nil)

		NewStreamConn = func(string, string, *tls.Config) streamConnectionShim {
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

func Test_SubscribeStreamAutoDeleteOrExclusive(t *testing.T) {
	prov := NewAMQP091Provider()

	oldGetClientIdentifier := GetClientIdentifier
	GetClientIdentifier = func(context.Context) (string, error) {
		return "1234", nil
	}
	smock := &streamConnectionMock{}

	pmock := &streamConsumerMock{}
	oldNewStreamConn := NewStreamConn
	NewStreamConn = func(string, string, *tls.Config) streamConnectionShim {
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
	src := &pb.Source{Name: testSrcName,
		Address:       address,
		Options:       map[string]string{offsetOption: "0"},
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
	NewStreamConn = func(string, string, *tls.Config) streamConnectionShim {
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
	src := &pb.Source{Name: testSrcName,
		Address:       address,
		Options:       map[string]string{offsetOption: "0", testMessageTTLOption: "true"},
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
	NewStreamConn = func(string, string, *tls.Config) streamConnectionShim {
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
	src := &pb.Source{Name: testSrcName,
		Address:       address,
		Options:       map[string]string{offsetOption: "0"},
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
	NewStreamConn = func(string, string, *tls.Config) streamConnectionShim {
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
	src := &pb.Source{Name: testSrcName,
		Address:       address,
		Options:       map[string]string{offsetOption: "0"},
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
	NewStreamConn = func(string, string, *tls.Config) streamConnectionShim {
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
	src := &pb.Source{Name: testSrcName,
		Address:       address,
		Options:       map[string]string{offsetOption: "0", testMessageTTLOption: "500"},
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
	src := &pb.Source{Name: testSrcName,
		Address:       address,
		Options:       map[string]string{offsetOption: "0", testMessageTTLOption: "500"},
		Type:          pb.Source_STREAM,
		PrefetchCount: 4}

	smock := &streamConnectionMock{}
	smock.On("Connect").Return(nil)
	smock.On("IsClosed").Return(false)
	smock.On("DeclareStream").Return(nil)

	pmock := &streamConsumerMock{}
	pmock.On("Close").Return(nil)
	smock.On("NewConsumer", src.GetName(), src.GetName(), src.GetOptions()[offsetOption], int(src.GetPrefetchCount()), mock.Anything, mock.AnythingOfType("bool")).Return(pmock, nil)
	oldNewStreamConn := NewStreamConn
	NewStreamConn = func(string, string, *tls.Config) streamConnectionShim {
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

				addr := &pb.Address{Subjects: []string{testRoutingKey}, Name: testAddress, Type: pb.Address_STREAM}
				src := &pb.Source{Address: addr, Name: testQueue, Type: pb.Source_STREAM, DeclareOnly: true}

				smock := &streamConnectionMock{}
				smock.On("Connect").Return(nil)
				smock.On("IsClosed").Return(false)
				smock.On("DeclareStream").Return(dot.declareError)

				oldNewStreamConn := NewStreamConn
				NewStreamConn = func(string, string, *tls.Config) streamConnectionShim {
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
				Options:     map[string]string{offsetOption: "0"},
				DeclareOnly: true, // stop after declare; avoids consumer setup
			}

			// stream connection mock
			smock := &streamConnectionMock{}
			smock.On("Connect").Return(nil)
			smock.On("IsClosed").Return(false)
			smock.On("DeclareStream").Return(nil)
			NewStreamConn = func(string, string, *tls.Config) streamConnectionShim {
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

// unconnectedGuardStreamConn records whether stats methods are invoked on a
// stream connection that has not successfully completed Connect().
type unconnectedGuardStreamConn struct {
	streamConnectionMock
	connectErr        error
	connectEntered    chan struct{} // closed when Connect starts
	connectRelease    chan struct{} // Connect blocks until closed (if non-nil)
	connected         atomic.Bool
	usedBeforeConnect atomic.Bool
}

func (g *unconnectedGuardStreamConn) Connect() error {
	if g.connectEntered != nil {
		close(g.connectEntered)
	}
	if g.connectRelease != nil {
		<-g.connectRelease
	}
	if g.connectErr == nil {
		g.connected.Store(true)
	}
	return g.connectErr
}

func (g *unconnectedGuardStreamConn) GetConsumerOffset(string, string) (int64, error) {
	if !g.connected.Load() {
		g.usedBeforeConnect.Store(true)
	}
	return 0, nil
}

func (g *unconnectedGuardStreamConn) GetStreamOffset(string) (int64, error) {
	if !g.connected.Load() {
		g.usedBeforeConnect.Store(true)
	}
	return 0, nil
}

func setupStreamStatsTest(t *testing.T, guard *unconnectedGuardStreamConn) (*amqp091provider, *BrokerDetails, *pb.Source) {
	t.Helper()
	oldGetClientIdentifier := GetClientIdentifier
	oldNewStreamConn := NewStreamConn
	t.Cleanup(func() {
		GetClientIdentifier = oldGetClientIdentifier
		NewStreamConn = oldNewStreamConn
	})
	GetClientIdentifier = func(context.Context) (string, error) { return "1234", nil }
	NewStreamConn = func(string, string, *tls.Config) streamConnectionShim { return guard }

	msrv := mockManagementRequestServer()
	t.Cleanup(msrv.Close)
	u, err := url.Parse(msrv.URL)
	assert.NoError(t, err)
	port, _ := strconv.Atoi(u.Port())

	bd := &BrokerDetails{connectionConfig: &pb.ConnectionConfiguration{
		Credentials: &pb.Credentials{Username: testUser, Password: testPassword},
		Host:        u.Hostname(),
		Tenant:      testTenant,
		AdminPort:   int32(port), //nolint:gosec
	}}
	prov := NewAMQP091Provider().(*amqp091provider)
	prov.connections.Add("1234", bd)

	src := &pb.Source{
		Name:    "sourceStream",
		Type:    pb.Source_STREAM,
		Address: &pb.Address{Name: "addressStream", Type: pb.Address_STREAM, Subjects: []string{testRoutingKey}},
	}
	return prov, bd, src
}

// If getStreamConnection fails in SourceStats, the error is ignored and
// getStreamOrQueueStats still uses the never-connected bd.StreamConnection.
func Test_SourceStats_streamConnectFailureDoesNotUseUnconnectedConnection(t *testing.T) {
	guard := &unconnectedGuardStreamConn{connectErr: errors.New("connect failed")}
	prov, _, src := setupStreamStatsTest(t, guard)

	var stats *pb.SourceStats
	assert.NotPanics(t, func() { stats = prov.SourceStats(ctx, src) })

	assert.False(t, guard.usedBeforeConnect.Load(),
		"stats were queried on a stream connection whose Connect() failed")
	assert.NotNil(t, stats.GetError(), "SourceStats should report the stream connection failure")
}

// Simulates Subscribe (getStreamConnection) still inside Connect() while a
// concurrent SourceStats call sees a non-nil bd.StreamConnection and uses it.
func Test_SourceStats_concurrentWithStreamConnect(t *testing.T) {
	guard := &unconnectedGuardStreamConn{
		connectEntered: make(chan struct{}),
		connectRelease: make(chan struct{}),
	}
	prov, bd, src := setupStreamStatsTest(t, guard)

	subscribeDone := make(chan *pb.Error, 1)
	go func() { subscribeDone <- prov.getStreamConnection(bd) }()

	select {
	case <-guard.connectEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("subscribe never reached Connect()")
	}

	// SourceStats must wait for Connect() rather than use the half-initialized connection.
	statsDone := make(chan struct{})
	go func() {
		defer close(statsDone)
		assert.NotPanics(t, func() { prov.SourceStats(ctx, src) })
	}()
	time.Sleep(200 * time.Millisecond)
	assert.False(t, guard.usedBeforeConnect.Load(),
		"SourceStats used the stream connection before Connect() completed")

	close(guard.connectRelease)
	assert.Nil(t, <-subscribeDone)
	<-statsDone
	assert.False(t, guard.usedBeforeConnect.Load())
}

// A stream ack stores the offset of the acknowledged message, not the
// consumer's current offset, which advances with every newer delivery (the
// LavinMQ shim advances a single stand-in consumer per delivery). Storing the
// newer offset skips messages the client never acked.
func Test_StreamAckStoresDeliveryOffset(t *testing.T) {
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
	src := &pb.Source{Name: testSrcName,
		Address:       address,
		Options:       map[string]string{offsetOption: "0"},
		Type:          pb.Source_STREAM,
		PrefetchCount: 4}

	amock := &amqpConnectionMock{}
	amock.On("Connect").Return(nil)
	amock.On("IsClosed").Return(false)
	amock.On("Close").Return(nil)
	amock.On("NotifyClose").Return(make(chan amqp091Error))
	NewAmqpConn091 = func(string, string, *tls.Config) amqp091ConnectionShim {
		return amock
	}

	cmock := &amqpChannelMock{}
	cmock.On("Close").Return(nil)
	amock.On("NewChannel", false).Return(cmock, nil)

	pmock := &streamConsumerMock{}
	pmock.On("Close").Return(nil)

	handlerOut := make(chan stream.MessagesHandler, 1)
	smock := &streamConnectionMock{handlerOut: handlerOut}
	smock.On("Connect").Return(nil)
	smock.On("IsClosed").Return(false)
	smock.On("DeclareStream").Return(nil)
	smock.On("NewConsumer", src.GetName(), src.GetName(), "0", int(src.GetPrefetchCount()), mock.Anything, false).Return(pmock, nil)
	NewStreamConn = func(string, string, *tls.Config) streamConnectionShim {
		return smock
	}

	bd := &BrokerDetails{ClientIdentifier: "1234", Connection: amock, activeMessages: util.NewConcurrentMap()}
	mc := make(chan *pb.Message, 1)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan *pb.Error, 1)
	go func() { done <- prov.streamSubscribe(ctx, bd, src, mc) }()
	defer func() {
		cancel()
		<-done
	}()

	var handler stream.MessagesHandler
	select {
	case handler = <-handlerOut:
	case <-time.After(5 * time.Second):
		t.Fatal("stream handler was not registered")
	}

	consumer := newLavinStreamConsumer()
	setStreamConsumerOffset(consumer, 5)
	handler(stream.ConsumerContext{Consumer: consumer},
		&amqp.Message{Data: [][]byte{[]byte("x")}, ApplicationProperties: map[string]any{}})
	msg := <-mc
	// A newer delivery advances the consumer offset before the client acks.
	setStreamConsumerOffset(consumer, 9)

	smock.On("StoreOffset", src.GetName(), src.GetName(), int64(5)).Return(nil).Once()
	stm, ok := bd.activeMessages.Get(msg.GetUuid())
	if !assert.True(t, ok, "delivered message must be tracked as active") {
		return
	}
	stm.(streamMessage).Ack()
	smock.AssertExpectations(t)
}
