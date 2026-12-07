// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package amqp10

import (
	goamqp "github.com/Azure/go-amqp"
	ramqp "github.com/rabbitmq/rabbitmq-amqp-go-client/pkg/rabbitmqamqp"
	pb "github.com/sassoftware/arke/api"
)

const (
	errMsgOneSubject      = "exactly one subject allowed in an Address with Publish"
	errMsgConfirm         = "Unsupported: Publish does not support publish confirmation"
	errMsgPublisherName   = "PublisherName not set on message, PublisherName is required when PublishID is set"
	errMsgQueueDedup      = "Message deduplication is not supported by Queue types"
	errMsgStreamDedup     = "Message deduplication is not supported by the AMQP 1.0 provider"
	errMsgPublisherClosed = "publisher connection to broker was lost"
)

// publishTarget builds the destination for msg: queues and streams are addressed as queues,
// everything else as an exchange with the subject as routing key. The library
// percent-encodes both per the RabbitMQ AMQP address v2 format.
func publishTarget(msg *pb.Message) ramqp.ITargetAddress {
	address := msg.GetAddress()
	if t := address.GetType(); t == pb.Address_STREAM || t == pb.Address_QUEUE {
		return &ramqp.QueueAddress{Queue: address.GetName()}
	}
	return &ramqp.ExchangeAddress{Exchange: address.GetName(), Key: address.GetSubjects()[0]}
}

// buildPublishMessage validates msg and converts it for sending. A returned
// error is a per-message error: it belongs on errChan and does not end the stream.
func buildPublishMessage(msg *pb.Message) (*goamqp.Message, *pb.Error) {
	if msg.GetConfirm() {
		return nil, &pb.Error{Message: errMsgConfirm}
	}
	if len(msg.GetAddress().GetSubjects()) != 1 {
		return nil, &pb.Error{Message: errMsgOneSubject}
	}
	if msg.GetPublishId() > 0 {
		switch {
		case msg.GetAddress().GetType() != pb.Address_STREAM:
			return nil, &pb.Error{Message: errMsgQueueDedup}
		case msg.GetPublisherName() == "":
			return nil, &pb.Error{Message: errMsgPublisherName}
		default:
			// To do that, you must use stream protocol
			return nil, &pb.Error{Message: errMsgStreamDedup}
		}
	}

	amqpMsg := goamqp.NewMessage(msg.GetBody())
	amqpMsg.Header = &goamqp.MessageHeader{Durable: msg.GetPersistent()}
	amqpMsg.Properties = &goamqp.MessageProperties{}
	if headers := msg.GetHeaders(); len(headers) > 0 {
		amqpMsg.ApplicationProperties = make(map[string]any, len(headers))
		for name, value := range headers {
			amqpMsg.ApplicationProperties[name] = value
			switch name {
			case headerContentType:
				amqpMsg.Properties.ContentType = &value
			case headerContentEncoding:
				amqpMsg.Properties.ContentEncoding = &value
			}
		}
	}
	if err := ramqp.MessagePropertyToAddress(amqpMsg, publishTarget(msg)); err != nil {
		return nil, &pb.Error{Message: err.Error()}
	}
	return amqpMsg, nil
}
