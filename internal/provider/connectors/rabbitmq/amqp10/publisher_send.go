// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package amqp10

import (
	"context"
	"errors"
	"fmt"

	goamqp "github.com/Azure/go-amqp"
	ramqp "github.com/rabbitmq/rabbitmq-amqp-go-client/pkg/rabbitmqamqp"
	pb "github.com/sassoftware/arke/api"
	"github.com/sassoftware/arke/i18n"
	"github.com/sassoftware/arke/internal/util"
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

// publishStream serves one provider.Publish call. The server expects exactly one
// errChan value per message, so every received message ends in one errChan write
// or in a returned error (which the server forwards itself). Never both.
func (bd *BrokerDetails) publishStream(ctx context.Context, messageChannel <-chan *pb.Message, errChan chan<- *pb.Error) *pb.Error {
	bd.UpdateLastPubSubEvent()
	bd.IncrementStreamCount()
	defer bd.DecrementStreamCount()

	h, err := bd.acquirePublisher(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return &pb.Error{Message: err.Error()}
	}
	cycleEnded := &pb.Error{Message: errMsgPublisherClosed}
	callback := bd.publishResultCallback(h)

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-h.down:
			return cycleEnded
		case msg := <-messageChannel:
			if msg == nil {
				return nil
			}
			amqpMsg, perr := buildPublishMessage(msg)
			if perr == nil {
				// The stream ctx only bounds the in-flight slot and the
				// confirmation wait; the callback never touches errChan.
				if err := h.publisher.PublishAsync(ctx, amqpMsg, callback); err != nil {
					if ctx.Err() != nil {
						return nil
					}
					h.manager.reportFailure(h, err)
					return &pb.Error{Message: err.Error()}
				}
			}
			select {
			case errChan <- perr:
			case <-ctx.Done():
				return nil
			case <-h.down:
				return cycleEnded
			}
		}
	}
}

// publishResultCallback handles broker outcomes after the stream loop has moved
// on, so it only logs and counts.
func (bd *BrokerDetails) publishResultCallback(h *publisherHandle) ramqp.PublishAsyncCallback {
	return func(result *ramqp.PublishResult, err error) {
		if err != nil {
			if !errors.Is(err, context.Canceled) {
				util.Logger.Warn(i18n.ClientPublishError, err.Error(), bd.ClientIdentifier)
				h.manager.reportFailure(h, err)
			}
			return
		}
		switch outcome := result.Outcome.(type) {
		case *ramqp.StateAccepted:
			bd.produced.Add(1)
			util.Logger.Trace(i18n.ClientPublished, bd.ClientIdentifier)
		case *ramqp.StateRejected:
			reason := "message rejected by broker"
			if result.MessageRejectedError != nil {
				reason = fmt.Sprintf("%s: %v", reason, result.MessageRejectedError)
			} else if outcome.Error != nil {
				reason = fmt.Sprintf("%s: %v", reason, outcome.Error)
			}
			util.Logger.Warn(i18n.ClientPublishError, reason, bd.ClientIdentifier)
		case *ramqp.StateReleased:
			util.Logger.Warn(i18n.ClientPublishError, "message released by broker", bd.ClientIdentifier)
		default:
			util.Logger.Warn(i18n.ClientPublishError, fmt.Sprintf("unexpected publish outcome %T", outcome), bd.ClientIdentifier)
		}
	}
}
