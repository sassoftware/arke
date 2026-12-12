// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package amqp091

import (
	"strings"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
	pb "github.com/sassoftware/arke/api"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Brokers differ on empty header tables: RabbitMQ round-trips them, while
// LavinMQ delivers nil Headers. Consumers assign into Headers, so the
// conversion must always produce a writable map.
func TestFromAmqpMessageNilHeadersBecomesEmptyMap(t *testing.T) {
	msg := fromAmqpMessage(amqp.Delivery{Body: []byte("x")})
	require.NotNil(t, msg.Headers)
	msg.Headers["k"] = "v" // must not panic
	assert.Equal(t, "v", msg.Headers["k"])
}

const (
	lavinMQProduct  = "LavinMQ"
	rabbitMQProduct = "RabbitMQ"
	productKey      = "product"
)

func TestServerProductFromProperties(t *testing.T) {
	assert.Equal(t, lavinMQProduct, serverProductFromProperties(amqp.Table{productKey: lavinMQProduct}))
	assert.Equal(t, rabbitMQProduct, serverProductFromProperties(amqp.Table{productKey: rabbitMQProduct}))
	assert.Empty(t, serverProductFromProperties(nil))
	assert.Empty(t, serverProductFromProperties(amqp.Table{productKey: 42}))
}

func TestBrokerIsLavinMQ(t *testing.T) {
	assert.True(t, (&BrokerDetails{serverProduct: lavinMQProduct}).brokerIsLavinMQ())
	assert.True(t, (&BrokerDetails{serverProduct: "lavinmq"}).brokerIsLavinMQ())
	assert.False(t, (&BrokerDetails{serverProduct: rabbitMQProduct}).brokerIsLavinMQ())
	assert.False(t, (&BrokerDetails{}).brokerIsLavinMQ())
}

func TestGetStreamConnectionLavinMQ(t *testing.T) {
	prov := &amqp091provider{}
	bd := &BrokerDetails{
		serverProduct: lavinMQProduct,
		connectionConfig: &pb.ConnectionConfiguration{
			Host: "127.0.0.1", Port: 1,
			Credentials: &pb.Credentials{Username: "guest", Password: "guest"},
		},
	}
	// LavinMQ gets an AMQP-backed stream connection; dialing an
	// unreachable broker fails with a connect error, not "not supported".
	err := prov.getStreamConnection(bd)
	require.NotNil(t, err)
	assert.Contains(t, err.GetMessage(), "failed to create stream connection")
	assert.NotContains(t, err.GetMessage(), "not supported")
	assert.Nil(t, bd.StreamConnection)

	conn := NewLavinStreamConnection(bd)
	_, isLavin := conn.(*lavinStreamConnection)
	assert.True(t, isLavin)
}

func TestLavinStreamConsumeArgs(t *testing.T) {
	cases := []struct {
		offset string
		last   int64
		want   interface{}
	}{
		{"first", -1, streamOffsetFirst},
		{"continue", -1, int64(1)},
		{"continue", 4, int64(6)},
		{"last", 4, streamOffsetLast},
		{"next", 4, streamOffsetNext},
		{"", 4, streamOffsetNext},
		{"7", 4, int64(8)},
	}
	for _, tc := range cases {
		args, err := lavinStreamConsumeArgs(tc.offset, tc.last)
		require.NoError(t, err, tc.offset)
		assert.Equal(t, tc.want, args["x-stream-offset"], tc.offset)
	}
	_, err := lavinStreamConsumeArgs("bogus", 0)
	assert.Error(t, err)
}

func TestLavinOffsetQueueName(t *testing.T) {
	assert.Equal(t, "arke.streamoffsets.s1.consA", lavinOffsetQueueName("s1", "consA"))
	assert.Equal(t, "arke.streamoffsets.a_b.c_d", lavinOffsetQueueName("a/b", "c:d"))
	long := strings.Repeat("x", 300)
	assert.LessOrEqual(t, len(lavinOffsetQueueName(long, long)), 255)
}

func TestSetStreamConsumerOffset(t *testing.T) {
	consumer := newLavinStreamConsumer()
	setStreamConsumerOffset(consumer, 42)
	assert.Equal(t, int64(42), consumer.GetOffset())
	assert.Equal(t, "", consumer.GetStreamName())
}

func TestAddReceivedTimestampHeader(t *testing.T) {
	lavin := &BrokerDetails{serverProduct: lavinMQProduct}
	headers := map[string]string{}
	lavin.addReceivedTimestampHeader(headers)
	assert.Contains(t, headers, timeStampInMSHeaderName)

	// Existing interceptor-stamped value is kept.
	headers[timeStampInMSHeaderName] = "123"
	lavin.addReceivedTimestampHeader(headers)
	assert.Equal(t, "123", headers[timeStampInMSHeaderName])

	// RabbitMQ path is untouched (interceptor owns the header there).
	rabbit := &BrokerDetails{serverProduct: rabbitMQProduct}
	rabbitHeaders := map[string]string{}
	rabbit.addReceivedTimestampHeader(rabbitHeaders)
	assert.NotContains(t, rabbitHeaders, timeStampInMSHeaderName)
}

func TestFromAmqpMessageKeepsHeaders(t *testing.T) {
	msg := fromAmqpMessage(amqp.Delivery{Body: []byte("x"), Headers: amqp.Table{"a": "b"}})
	assert.Equal(t, "b", msg.Headers["a"])
}
