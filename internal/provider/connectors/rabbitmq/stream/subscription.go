// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package stream

import (
	"errors"
	"fmt"
	"strconv"
)

const (
	// Port is the RabbitMQ Stream protocol's default port.
	Port = 5552

	// OffsetHeaderName identifies the stream offset attached to a delivery.
	OffsetHeaderName = "x-current-offset"
	// ReceivedTimeHeaderName is RabbitMQ's original received-time header.
	ReceivedTimeHeaderName = "x-opt-rabbitmq-received-time"
	// TimestampInMSHeaderName is the normalized timestamp header used by Arke.
	TimestampInMSHeaderName = "timestamp_in_ms"
)

var supportedSubscriptionOptions = map[string]struct{}{
	"Offset":        {},
	"MessageTTL":    {},
	"ConsumerGroup": {},
}

// ActiveMessage contains the settlement callbacks for an active stream delivery.
type ActiveMessage struct {
	Ack  func()
	Nack func()
}

// ValidateSubscriptionSource checks the common RabbitMQ Stream source rules.
// The returned unsupported option names are intended for provider-specific logging.
func ValidateSubscriptionSource(options map[string]string, autoDelete, exclusive bool) ([]string, error) {
	unsupported := make([]string, 0)
	for option := range options {
		if _, ok := supportedSubscriptionOptions[option]; !ok {
			unsupported = append(unsupported, option)
		}
	}
	if len(unsupported) > 0 {
		return unsupported, fmt.Errorf("streams do not support the following source options: %s", unsupported)
	}
	if autoDelete || exclusive {
		return nil, errors.New("streams do not support AutoDelete or Exclusive")
	}
	return nil, nil
}

// ParseMessageTTL parses the common stream MessageTTL source option.
func ParseMessageTTL(options map[string]string) (int64, error) {
	value, ok := options["MessageTTL"]
	if !ok {
		return 0, nil
	}
	ttl, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, errors.New("value for MessageTTL option must be a quoted integer")
	}
	return ttl, nil
}

// ResolveConsumerName returns the stream consumer name for the source options.
func ResolveConsumerName(sourceName string, singleActiveConsumer bool, options map[string]string) (string, error) {
	if !singleActiveConsumer {
		return sourceName, nil
	}
	if consumerGroup := options["ConsumerGroup"]; consumerGroup != "" {
		return consumerGroup, nil
	}
	return "", errors.New("single active consumer requested but no ConsumerGroup option set")
}

// AddDeliveryHeaders attaches the common stream offset and timestamp headers.
func AddDeliveryHeaders(headers map[string]string, offset int64) map[string]string {
	if headers == nil {
		headers = make(map[string]string)
	}
	headers[OffsetHeaderName] = strconv.FormatInt(offset, 10)
	if receivedAt, ok := headers[ReceivedTimeHeaderName]; ok {
		headers[TimestampInMSHeaderName] = receivedAt
	}
	return headers
}
