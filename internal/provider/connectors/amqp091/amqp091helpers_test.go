// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package amqp091

import (
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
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

func TestGetStreamConnectionRejectsLavinMQ(t *testing.T) {
	prov := &amqp091provider{}
	bd := &BrokerDetails{serverProduct: lavinMQProduct}
	err := prov.getStreamConnection(bd)
	require.NotNil(t, err)
	assert.Contains(t, err.GetMessage(), "not supported")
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
