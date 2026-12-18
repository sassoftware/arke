// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package amqp091

import (
	"crypto/tls"
	"fmt"
	"strconv"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// contains more easily unit testable code from the shim

// NewAmqp091Connection Create a new Amqp091Connection object with a connection string and tls config
func NewAmqp091Connection(connStr string, clientIdentifier string, tlsCfg *tls.Config) amqp091ConnectionShim {
	return &amqp091Connection{connStr: connStr, tlsCfg: tlsCfg, clientIdentifier: clientIdentifier}
}

func amqpConfig(connName string, tlsCfg *tls.Config) amqp.Config {
	properties := make(amqp.Table)
	properties["connection_name"] = connName
	cfg := amqp.Config{
		TLSClientConfig: tlsCfg,
		Heartbeat:       10 * time.Second,
		Locale:          "en_US",
		Properties:      properties,
	}
	return cfg
}

// addReceivedTimestampHeader stamps timestamp_in_ms on LavinMQ deliveries.
// RabbitMQ deployments set the header with the set_header_timestamp message
// interceptor; LavinMQ has no message interceptors, so stamp it here instead.
// An existing header (from the interceptor) is never overwritten.
func (bd *BrokerDetails) addReceivedTimestampHeader(headers map[string]string) {
	if _, ok := headers[timeStampInMSHeaderName]; ok || !bd.brokerIsLavinMQ() {
		return
	}
	headers[timeStampInMSHeaderName] = strconv.FormatInt(time.Now().UnixMilli(), 10)
}

// serverProductFromProperties extracts the broker product name (for example
// "RabbitMQ" or "LavinMQ") from the AMQP connection handshake properties.
func serverProductFromProperties(props amqp.Table) string {
	if product, ok := props["product"].(string); ok {
		return product
	}
	return ""
}

func toAmqpTable(at amqp091Table) amqp.Table {
	// amqp091Table and amqp.Table share the same underlying type
	// (map[string]interface{}), so a direct conversion is zero-cost and avoids
	// allocating and copying a new map on every Publish call.
	return amqp.Table(at)
}

func fromAmqpTable(tab amqp.Table) amqp091Table {
	// Same zero-cost conversion on the receive path.
	return amqp091Table(tab)
}

func fromTableToMap(tab amqp091Table) map[string]string {
	table := make(map[string]string)
	for key, val := range tab {
		table[key] = fmt.Sprintf("%v", val)
	}
	return table
}

func toAmqpMessage(msg *amqp091Message) amqp.Publishing {
	pub := amqp.Publishing{}
	pub.Body = msg.Body
	pub.DeliveryMode = uint8(msg.DeliveryMode) //nolint:gosec
	pub.Headers = toAmqpTable(msg.Headers)
	pub.ContentType = msg.ContentType
	pub.ContentEncoding = msg.ContentEncoding
	pub.Timestamp = time.Now()
	return pub
}

func fromAmqpMessage(del amqp.Delivery) amqp091Message {
	msg := amqp091Message{}
	msg.SetDelivery(del)
	msg.Body = del.Body
	msg.DeliveryMode = int(del.DeliveryMode)
	msg.Headers = fromAmqpTable(del.Headers)
	if msg.Headers == nil {
		// LavinMQ drops empty header tables, so a delivered message can
		// have nil Headers where RabbitMQ round-trips an empty table.
		// Callers assign tracing/retry headers into this map.
		msg.Headers = make(amqp091Table)
	}
	msg.ContentType = del.ContentType
	msg.ContentEncoding = del.ContentEncoding
	msg.DeliveryTag = del.DeliveryTag
	return msg
}
