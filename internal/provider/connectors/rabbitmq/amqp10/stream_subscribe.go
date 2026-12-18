// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package amqp10

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"sync"

	pb "github.com/sassoftware/arke/api"
	"github.com/sassoftware/arke/i18n"
	"github.com/sassoftware/arke/internal/provider/connectors/rabbitmq/stream"
	"github.com/sassoftware/arke/internal/util"
)

type streamOffsetSettlement struct {
	offset int64
	acked  bool
}

type streamReplayRequest struct {
	generation uint64
	offset     int64
}

type streamReplayCoordinator struct {
	mu      sync.Mutex
	pending *streamReplayRequest
	wake    chan struct{}
}

func newStreamReplayCoordinator() *streamReplayCoordinator {
	return &streamReplayCoordinator{wake: make(chan struct{}, 1)}
}

func (c *streamReplayCoordinator) enqueue(request streamReplayRequest) bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	if c.pending == nil || c.pending.generation != request.generation {
		c.pending = &request
	} else {
		*c.pending = mergeStreamReplayRequests(*c.pending, request)
	}
	c.mu.Unlock()
	select {
	case c.wake <- struct{}{}:
	default:
	}
	return true
}

func (c *streamReplayCoordinator) take() (streamReplayRequest, bool) {
	if c == nil {
		return streamReplayRequest{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.pending == nil {
		return streamReplayRequest{}, false
	}
	request := *c.pending
	c.pending = nil
	return request, true
}

func mergeStreamReplayRequests(current, next streamReplayRequest) streamReplayRequest {
	// Replay starts at the earliest failed offset so concurrent Nacks do not
	// skip any failed deliveries from this consumer generation.
	if next.offset < current.offset {
		current.offset = next.offset
	}
	return current
}

// streamOffsetTracker commits only an acknowledged prefix of deliveries. Once
// a delivery is nacked, later acknowledgements must not advance the checkpoint
// past it; those deliveries are replayed from the last committed offset after
// the consumer is recreated.
type streamOffsetTracker struct {
	mu             sync.Mutex
	blocked        bool
	pending        []*streamOffsetSettlement
	firstOffset    int64
	hasFirstOffset bool
	lastCommitted  int64
	hasCommitted   bool
}

func (t *streamOffsetTracker) register(offset int64) *streamOffsetSettlement {
	settlement := &streamOffsetSettlement{offset: offset}
	t.mu.Lock()
	if !t.blocked {
		if !t.hasFirstOffset {
			t.firstOffset = offset
			t.hasFirstOffset = true
		}
		t.pending = append(t.pending, settlement)
	}
	t.mu.Unlock()
	return settlement
}

func (t *streamOffsetTracker) ack(settlement *streamOffsetSettlement, storeOffset func(int64) error) (bool, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.blocked {
		return true, nil
	}

	settlement.acked = true
	contiguous := 0
	var checkpoint int64
	for _, pending := range t.pending {
		if !pending.acked {
			break
		}
		contiguous++
		checkpoint = pending.offset
	}
	if contiguous == 0 {
		return true, nil
	}
	if err := storeOffset(checkpoint); err != nil {
		return false, err
	}
	t.lastCommitted = checkpoint
	t.hasCommitted = true
	remaining := len(t.pending) - contiguous
	copy(t.pending[:remaining], t.pending[contiguous:])
	clear(t.pending[remaining:])
	t.pending = t.pending[:remaining]
	return true, nil
}

func (t *streamOffsetTracker) nack(fallbackOffset int64) int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.blocked = true
	t.pending = nil
	if t.hasCommitted {
		return t.lastCommitted + 1
	}
	if t.hasFirstOffset {
		return t.firstOffset
	}
	return fallbackOffset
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

	restartRequests := newStreamReplayCoordinator()
	generation := uint64(0)
	offset := source.GetOptions()["Offset"]
	var activeDeliveries *activeDeliveryTracker
	var consumer stream.Consumer
	createConsumer := func() *pb.Error {
		activeDeliveries = newActiveDeliveryTracker(bd.ActiveMessages)
		handleMessages := streamMessageHandler(ctx, bd, source, streamConn, consumerName, messageChannel, activeDeliveries, restartRequests, generation)
		created, err := streamConn.NewConsumer(source.GetName(), consumerName, offset, handleMessages, source.GetSingleActiveConsumer())
		if err != nil {
			return &pb.Error{Message: err.Error()}
		}
		if created == nil {
			return &pb.Error{Message: "failed to create stream consumer"}
		}
		consumer = created
		return nil
	}
	if err := createConsumer(); err != nil {
		return err
	}
	bd.IncrementStreamCount()
	defer bd.DecrementStreamCount()
	defer func() {
		if activeDeliveries != nil {
			activeDeliveries.cleanupActiveDeliveries()
		}
	}()
	defer func() {
		if consumer != nil {
			_ = consumer.Close()
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-restartRequests.wake:
			request, ok := restartRequests.take()
			if !ok {
				continue
			}
			if request.generation != generation {
				continue
			}
			if err := consumer.Close(); err != nil {
				return &pb.Error{Message: fmt.Sprintf("failed to close stream consumer for replay: %v", err)}
			}
			consumer = nil
			activeDeliveries.cleanupActiveDeliveries()
			offset = strconv.FormatInt(request.offset, 10)
			generation++
			if err := createConsumer(); err != nil {
				return err
			}
		}
	}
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

func streamMessageHandler(ctx context.Context, bd *BrokerDetails, source *pb.Source, streamConn stream.Connection, consumerName string, messageChannel chan<- *pb.Message, activeDeliveries *activeDeliveryTracker, restartRequests *streamReplayCoordinator, generation uint64) func(stream.Delivery) {
	latch := util.NewBlockingLatch(ctx, uint(source.GetPrefetchCount())) //nolint:gosec
	offsetTracker := &streamOffsetTracker{}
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

		var settleMu sync.Mutex
		settled := false
		offsetSettlement := offsetTracker.register(delivery.Offset)
		replay := func() bool {
			settleMu.Lock()
			defer settleMu.Unlock()
			if settled {
				return false
			}
			replayOffset := offsetTracker.nack(delivery.Offset)
			settled = true
			activeDeliveries.delete(messageUUID)
			if !restartRequests.enqueue(streamReplayRequest{generation: generation, offset: replayOffset}) {
				return false
			}
			latch.Decrement()
			return true
		}
		active := stream.ActiveMessage{
			Ack: func() {
				settleMu.Lock()
				defer settleMu.Unlock()
				if settled {
					return
				}
				util.Logger.Tracef("Ack of message(%s) on stream %s%s with offset %d", messageUUID, delivery.StreamName, consumerGroup, delivery.Offset)
				acknowledged, err := offsetTracker.ack(offsetSettlement, func(offset int64) error {
					return streamConn.StoreOffset(source.GetName(), consumerName, offset)
				})
				if !acknowledged {
					util.Logger.Debugf("Ack of message(%s) on stream %s%s failed: %s", messageUUID, delivery.StreamName, consumerGroup, err.Error())
					return
				}
				settled = true
				activeDeliveries.delete(messageUUID)
				latch.Decrement()
			},
			Nack: func() {
				util.Logger.Tracef("Nack of message(%s) on stream %s%s with offset %d", messageUUID, delivery.StreamName, consumerGroup, delivery.Offset)
				replay()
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
