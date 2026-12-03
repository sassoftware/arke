// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package amqp10

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strconv"

	pb "github.com/sassoftware/arke/api"
	"github.com/sassoftware/arke/i18n"
	"github.com/sassoftware/arke/internal/provider/connectors/rabbitmq/stream"
	"github.com/sassoftware/arke/internal/util"
)

const (
	streamPort                   = 5552
	streamOffsetHeaderName       = "x-current-offset"
	rabbitReceivedTimeHeaderName = "x-opt-rabbitmq-received-time"
	timeStampInMSHeaderName      = "timestamp_in_ms"
)

// activeStreamMessage stores the settlement operations for a stream delivery.
// The provider Ack and Nack methods must dispatch to these callbacks.
type activeStreamMessage struct {
	Ack  func()
	Nack func()
}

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

	ttl, parseErr := parseStreamTTL(source)
	if parseErr != nil {
		return parseErr
	}
	if err := prov.declareStreamSource(source, bd, streamConn, ttl); err != nil {
		return err
	}
	if source.GetDeclareOnly() {
		return nil
	}

	consumerName, err := streamConsumerName(source)
	if err != nil {
		return &pb.Error{Message: err.Error()}
	}

	handleMessages := streamMessageHandler(ctx, bd, source, streamConn, consumerName, messageChannel)
	consumer, err := streamConn.NewConsumer(source.GetName(), consumerName, source.GetOptions()["Offset"], handleMessages, source.GetSingleActiveConsumer())
	if err != nil {
		return &pb.Error{Message: err.Error()}
	}
	if consumer == nil {
		return &pb.Error{Message: "failed to create stream consumer"}
	}

	bd.IncrementStreamCount()
	defer bd.DecrementStreamCount()
	<-ctx.Done()
	_ = consumer.Close()
	return nil
}

func validateStreamSource(source *pb.Source, clientIdentifier string) *pb.Error {
	unsupported := make([]string, 0)
	for option := range source.GetOptions() {
		if _, ok := supportedStreamSourceOptions[option]; !ok {
			util.Logger.Info(i18n.ClientUnsupportedSourceOption, option, clientIdentifier)
			unsupported = append(unsupported, option)
		}
	}
	if len(unsupported) > 0 {
		return &pb.Error{Message: fmt.Sprintf("streams do not support the following source options: %s", unsupported)}
	}
	if source.GetAutoDelete() || source.GetExclusive() {
		return &pb.Error{Message: "streams do not support AutoDelete or Exclusive"}
	}
	return nil
}

func parseStreamTTL(source *pb.Source) (int64, *pb.Error) {
	value, ok := source.GetOptions()["MessageTTL"]
	if !ok {
		return 0, nil
	}
	ttl, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, &pb.Error{Message: "value for MessageTTL option must be a quoted integer"}
	}
	return ttl, nil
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

func streamConsumerName(source *pb.Source) (string, error) {
	consumerName := source.GetName()
	if source.GetSingleActiveConsumer() {
		consumerName = source.GetOptions()["ConsumerGroup"]
		if consumerName == "" {
			return "", errors.New("single active consumer requested but no ConsumerGroup option set")
		}
	}
	return consumerName, nil
}

func streamMessageHandler(ctx context.Context, bd *BrokerDetails, source *pb.Source, streamConn stream.Connection, consumerName string, messageChannel chan<- *pb.Message) func(stream.Delivery) {
	latch := util.NewBlockingLatch(ctx, uint(source.GetPrefetchCount())) //nolint:gosec
	return func(delivery stream.Delivery) {
		messageUUID := util.GenUUID()
		headers := delivery.Message.Headers
		if headers == nil {
			headers = make(map[string]string)
		}
		headers[streamOffsetHeaderName] = strconv.FormatInt(delivery.Offset, 10)
		if receivedAt, ok := headers[rabbitReceivedTimeHeaderName]; ok {
			headers[timeStampInMSHeaderName] = receivedAt
		}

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

		active := activeStreamMessage{
			Ack: func() {
				latch.Decrement()
				util.Logger.Tracef("Ack of message(%s) on stream %s%s with offset %d", messageUUID, delivery.StreamName, consumerGroup, delivery.Offset)
				if err := streamConn.StoreOffset(source.GetName(), consumerName, delivery.Offset); err != nil {
					util.Logger.Debugf("Ack of message(%s) on stream %s%s failed: %s", messageUUID, delivery.StreamName, consumerGroup, err.Error())
				}
			},
			Nack: func() {
				util.Logger.Tracef("Nack of message(%s) on stream %s%s with offset %d", messageUUID, delivery.StreamName, consumerGroup, delivery.Offset)
				latch.Decrement()
			},
		}
		bd.ActiveMessages.Add(messageUUID, active)
		messageChannel <- message
		bd.consumed.Add(1)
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
		config.GetHost(), streamPort, url.QueryEscape(tenant))
}
