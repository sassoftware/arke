// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package amqp10

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"sync"

	pb "github.com/sassoftware/arke/api"
	"github.com/sassoftware/arke/i18n"
	"github.com/sassoftware/arke/internal/provider/connectors/rabbitmq/stream"
	"github.com/sassoftware/arke/internal/util"
)

func (prov *rabbitMQAMQP10Provider) streamSubscribe(ctx context.Context, bd *BrokerDetails, source *pb.Source, messageChannel chan<- *pb.Message) *pb.Error {
	if err := validateStreamSource(source, bd.ClientIdentifier); err != nil {
		return err
	}

	streamConn, err := bd.getStreamConnection()
	if err != nil {
		return &pb.Error{Message: err.Error()}
	}
	if streamConn.IsClosed() {
		return &pb.Error{Message: "connection to broker is closed"}
	}

	ttl, parseErr := stream.ParseMessageTTL(source.GetOptions())
	if parseErr != nil {
		return &pb.Error{Message: parseErr.Error()}
	}
	if err := prov.declareStreamSource(source, bd, streamConn, ttl); err != nil {
		return err
	}
	if source.GetDeclareOnly() {
		return nil
	}

	consumerName, err := stream.ResolveConsumerName(source.GetName(), source.GetSingleActiveConsumer(), source.GetOptions())
	if err != nil {
		return &pb.Error{Message: err.Error()}
	}

	activeDeliveries := newActiveDeliveryTracker(bd.ActiveMessages)
	handleMessages := streamMessageHandler(ctx, bd, source, streamConn, consumerName, messageChannel, activeDeliveries)
	consumer, err := streamConn.NewConsumer(source.GetName(), consumerName, source.GetOptions()["Offset"], handleMessages, source.GetSingleActiveConsumer())
	if err != nil {
		return &pb.Error{Message: err.Error()}
	}
	if consumer == nil {
		return &pb.Error{Message: "failed to create stream consumer"}
	}

	bd.IncrementStreamCount()
	defer bd.DecrementStreamCount()
	defer activeDeliveries.cleanupActiveDeliveries()
	defer func() { _ = consumer.Close() }()
	<-ctx.Done()
	return nil
}

func validateStreamSource(source *pb.Source, clientIdentifier string) *pb.Error {
	unsupported, err := stream.ValidateSubscriptionSource(source.GetOptions(), source.GetAutoDelete(), source.GetExclusive())
	for _, option := range unsupported {
		util.Logger.Info(i18n.ClientUnsupportedSourceOption, option, clientIdentifier)
	}
	if err != nil {
		return &pb.Error{Message: err.Error()}
	}
	return nil
}

func (prov *rabbitMQAMQP10Provider) declareStreamSource(source *pb.Source, bd *BrokerDetails, streamConn stream.Connection, ttl int64) *pb.Error {
	if source.GetAddress().GetType() != pb.Address_STREAM {
		if err := prov.declareExchange(source.GetAddress(), bd); err != nil {
			return &pb.Error{Message: err.Error()}
		}
	}
	if !bd.EntityTracker().StreamExists(source.GetName()) {
		if err := streamConn.DeclareStream(source.GetName(), ttl); err != nil {
			return &pb.Error{IsFatal: true, Message: fmt.Sprintf("failed to declare stream: %s", err.Error())}
		}
		bd.EntityTracker().AddStream(source.GetName())
	}
	if source.GetAddress().GetType() != pb.Address_STREAM {
		if err := prov.declareBindings(source, bd); err != nil {
			return &pb.Error{Message: err.Error()}
		}
	}
	return nil
}

func streamMessageHandler(ctx context.Context, bd *BrokerDetails, source *pb.Source, streamConn stream.Connection, consumerName string, messageChannel chan<- *pb.Message, activeDeliveries *activeDeliveryTracker) func(stream.Delivery) {
	latch := util.NewBlockingLatch(ctx, uint(source.GetPrefetchCount())) //nolint:gosec
	return func(delivery stream.Delivery) {
		messageUUID := util.GenUUID()
		headers := stream.AddDeliveryHeaders(delivery.Message.Headers, delivery.Offset)

		message := &pb.Message{
			Uuid:    messageUUID,
			Body:    delivery.Message.Body,
			Headers: headers,
			Address: source.GetAddress(),
		}

		consumerGroup := ""
		if group := source.GetOptions()["ConsumerGroup"]; group != "" {
			consumerGroup = fmt.Sprintf(" (%s)", group)
		}
		if err := latch.Increment(); err != nil {
			return
		}

		var settlementOnce sync.Once
		active := stream.ActiveMessage{
			Ack: func() {
				settlementOnce.Do(func() {
					activeDeliveries.delete(messageUUID)
					latch.Decrement()
					util.Logger.Tracef("Ack of message(%s) on stream %s%s with offset %d", messageUUID, delivery.StreamName, consumerGroup, delivery.Offset)
					if err := streamConn.StoreOffset(source.GetName(), consumerName, delivery.Offset); err != nil {
						util.Logger.Debugf("Ack of message(%s) on stream %s%s failed: %s", messageUUID, delivery.StreamName, consumerGroup, err.Error())
					}
				})
			},
			Nack: func() {
				settlementOnce.Do(func() {
					activeDeliveries.delete(messageUUID)
					util.Logger.Tracef("Nack of message(%s) on stream %s%s with offset %d", messageUUID, delivery.StreamName, consumerGroup, delivery.Offset)
					latch.Decrement()
				})
			},
		}
		if !activeDeliveries.add(messageUUID, active) {
			latch.Decrement()
			return
		}
		select {
		case messageChannel <- message:
			bd.consumed.Add(1)
		case <-ctx.Done():
			activeDeliveries.delete(messageUUID)
			latch.Decrement()
		}
	}
}

func (bd *BrokerDetails) getStreamConnection() (stream.Connection, error) {
	bd.Lock()
	if bd.ClientDisconnect.Load() {
		bd.Unlock()
		return nil, errors.New("provider has been disconnected")
	}
	if bd.StreamConnection == nil {
		bd.StreamConnection = stream.NewConnection(streamConnectionString(bd), bd.ClientIdentifier, bd.tlsConfig)
	}
	streamConn := bd.StreamConnection
	bd.Unlock()

	if streamConn.IsClosed() {
		if err := streamConn.Connect(); err != nil {
			return nil, fmt.Errorf("failed to create stream connection to broker: %w", err)
		}
	}
	return streamConn, nil
}

func streamConnectionString(bd *BrokerDetails) string {
	config := bd.ConnectionConfig
	tenant := config.GetTenant()
	if tenant == "" {
		tenant = "/"
	}
	scheme := "rabbitmq-stream"
	if config.GetTls() {
		scheme += "+tls"
	}
	return fmt.Sprintf("%s://%s:%s@%s:%d/%s", scheme,
		url.QueryEscape(config.GetCredentials().GetUsername()),
		url.QueryEscape(config.GetCredentials().GetPassword()),
		config.GetHost(), stream.Port, url.QueryEscape(tenant))
}
