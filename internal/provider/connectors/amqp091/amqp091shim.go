// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package amqp091

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"os"
	"strconv"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/sassoftware/arke/i18n"
	"github.com/sassoftware/arke/internal/util"
	"github.com/stretchr/testify/mock"
)

// maxAcquiredCount is the x-acquired-count threshold above which Nack forces
// requeue=false regardless of the caller's argument.  Override via
// ARKE_MAX_ACQUIRED_COUNT.
var maxAcquiredCount int32

func init() {
	maxAcquiredCount = 20
	if v := os.Getenv("ARKE_MAX_ACQUIRED_COUNT"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 32); err == nil && n > 0 {
			maxAcquiredCount = int32(n)
		}
	}
	util.Logger.Debugf("ARKE_MAX_ACQUIRED_COUNT set to : %d\n", maxAcquiredCount)
}

// amqp091ConnectionShim Shim so we can do unit testing
type amqp091ConnectionShim interface {
	Connect() error
	Close() error
	IsClosed() bool
	NewChannel(bool) (amqp091ChannelShim, error)
	NotifyClose(chan amqp091Error) chan amqp091Error
	// non-confirming channel that can be used and redeclared as needed
	StandbyChannel() (amqp091ChannelShim, error)
}

// amqp091ChannelShim Shim so we can do unit testing
type amqp091ChannelShim interface {
	Close() error
	IsClosed() bool
	Publish(string, string, amqp091Message) error
	ExchangeDeclare(string, string, bool) error
	ExchangeBind(string, string, string) error
	SetPrefetch(int) error
	QueueDeclare(string, bool, bool, amqp091Table) error
	QueueBind(string, string, string, amqp091Table) error
	Consume(string, bool, bool) (<-chan amqp091Message, error)
	NotifyClose(chan amqp091Error) chan amqp091Error
	ensureChannel() error
}

// amqp091Connection A connection to the broker
type amqp091Connection struct {
	amqp091ConnectionShim //nolint:unused
	serverProduct         string
	connection            *amqp.Connection
	connStr               string
	tlsCfg                *tls.Config
	clientIdentifier      string
	channelLock           sync.Mutex
	// should not be used for publishing and subscribing. only use for declaring exchanges/bindings/queue
	standbyChannel *amqp091Channel
	standbyLock    sync.Mutex
}

// amqp091Channel A channel
type amqp091Channel struct {
	amqp091ChannelShim //nolint:unused
	channel            *amqp.Channel
	connection         *amqp091Connection
	channelLock        sync.Mutex
	prefetch           int
	confirm            bool
}

// amqp091Error Error
type amqp091Error struct {
	error amqp.Error
}

// amqp091Message Structure of a message
type amqp091Message struct {
	delivery        interface{}
	Body            []byte
	DeliveryMode    int
	ContentType     string
	ContentEncoding string
	Headers         amqp091Table
	DeliveryTag     uint64
}

// amqp091Table Simple map
type amqp091Table map[string]interface{}

// Connect Connect to the broker
func (ac *amqp091Connection) Connect() error {
	cfg := amqpConfig(ac.clientIdentifier, ac.tlsCfg)

	conn, err := amqp.DialConfig(ac.connStr, cfg)
	if err != nil {
		return err
	}
	ac.connection = conn
	ac.serverProduct = serverProductFromProperties(conn.Properties)
	return nil
}

// ServerProduct returns the broker product name from the AMQP handshake
// (for example "RabbitMQ" or "LavinMQ"), or "" if the broker did not send one.
func (ac *amqp091Connection) ServerProduct() string {
	return ac.serverProduct
}

// NewChannel Create a new channel on the connection
func (ac *amqp091Connection) NewChannel(confirm bool) (amqp091ChannelShim, error) {
	ac.channelLock.Lock()
	defer ac.channelLock.Unlock()
	ch, err := ac.connection.Channel()
	if err != nil {
		return nil, err
	}
	if confirm {
		err := ch.Confirm(false)
		if err != nil {
			util.Logger.Debugf("Error setting confirm on channel : %v", err)
			return nil, err
		}
	}
	ach := &amqp091Channel{channel: ch, connection: ac, confirm: confirm}
	return ach, nil
}

// NotifyClose Channel to receive connection close notifications on
func (ac *amqp091Connection) NotifyClose(rec chan amqp091Error) chan amqp091Error {
	amqpErrors := ac.connection.NotifyClose(make(chan *amqp.Error, cap(rec)))

	go func() {
		defer func() {
			if err := recover(); err != nil {
				return
			}
		}()
		for {
			select {
			case amqpErr := <-amqpErrors:
				var err amqp091Error
				if amqpErr != nil {
					err = amqp091Error{*amqpErr}
				}
				util.Logger.Debugf("Received notify for client %v : %v", ac.clientIdentifier, err)
				select {
				case rec <- err:
					return
				default:
					return
				}
			case <-rec:
				util.Logger.Debugf("Received rec notify for client %v", ac.clientIdentifier)
				// this should theoretically happen only if the subscribe function
				// sends a message on the rec channel while we are waiting
				// for actual errors from amqpErrors
				return
			}
		}
	}()
	return rec
}

// Close Close the connection to the broker
func (ac *amqp091Connection) Close() error {
	return ac.connection.Close()
}

// IsClosed Is the connection to the broker still open
func (ac *amqp091Connection) IsClosed() bool {
	return ac.connection.IsClosed()
}

func (ac *amqp091Connection) StandbyChannel() (amqp091ChannelShim, error) {
	ac.standbyLock.Lock()
	defer ac.standbyLock.Unlock()
	// ensure the channel exists and is connected
	if ac.standbyChannel == nil {
		ch, err := ac.NewChannel(false)
		if err != nil {
			return nil, err
		}
		ac.standbyChannel = ch.(*amqp091Channel)
		return ac.standbyChannel, nil
	}
	err := ac.standbyChannel.ensureChannel()
	if err != nil {
		return nil, err
	}
	return ac.standbyChannel, nil
}

// Close Close the channel
func (ch *amqp091Channel) Close() error {
	return ch.channel.Close()
}

func (ch *amqp091Channel) IsClosed() bool {
	ch.channelLock.Lock()
	defer ch.channelLock.Unlock()
	return ch.channel.IsClosed()
}

func (ch *amqp091Channel) ensureChannel() error {
	ch.channelLock.Lock()
	defer ch.channelLock.Unlock()
	if ch.channel.IsClosed() {
		newCh, err := ch.connection.NewChannel(ch.confirm)
		if err != nil {
			util.Logger.Debug(i18n.EnsureChannelError, ch.connection.clientIdentifier, err)
			return err
		}
		ch.channel = newCh.(*amqp091Channel).channel
	}

	if ch.prefetch > 0 {
		return ch.channel.Qos(ch.prefetch, 0, false)
	}

	return nil
}

// ExchangeDeclare Declare a new exchange
func (ch *amqp091Channel) ExchangeDeclare(addressName, exchangeType string, autoDelete bool) error {
	err := ch.ensureChannel()
	if err != nil {
		return err
	}

	// RabbitMQ has issues with transient queues, therefore we always set Durable to true PSGO-649
	return ch.channel.ExchangeDeclare(addressName, exchangeType, true, autoDelete, false, false, nil)
}

// ExchangeBind Bind an exchange to another exchange
func (ch *amqp091Channel) ExchangeBind(addressName, subject, parentName string) error {
	err := ch.ensureChannel()
	if err != nil {
		return err
	}

	return ch.channel.ExchangeBind(addressName, subject, parentName, false, nil)
}

// QueueDeclare Create a queue
func (ch *amqp091Channel) QueueDeclare(name string, autoDelete, exclusive bool, args amqp091Table) error {
	err := ch.ensureChannel()
	if err != nil {
		return err
	}

	// RabbitMQ has issues with transient queues, therefore we always pass Durable=true (PSGO-649)
	_, err = ch.channel.QueueDeclare(name, true, autoDelete, exclusive, false, toAmqpTable(args))
	return err
}

// SetPrefetch Sets quality of service on the channel
func (ch *amqp091Channel) SetPrefetch(prefetchCount int) error {
	ch.prefetch = prefetchCount

	return ch.ensureChannel()
}

// QueueBind Binds an queue to an exchange with subject/arguments
func (ch *amqp091Channel) QueueBind(name, subject, destination string, args amqp091Table) error {
	err := ch.ensureChannel()
	if err != nil {
		return err
	}

	return ch.channel.QueueBind(name, subject, destination, true, toAmqpTable(args))
}

// Consume Consume messages from a queue
func (ch *amqp091Channel) Consume(subject string, autoAck, exclusive bool) (<-chan amqp091Message, error) {
	err := ch.ensureChannel()
	if err != nil {
		return nil, err
	}

	delChan, err := ch.channel.Consume(subject, "", autoAck, exclusive, false, false, nil)

	if err != nil {
		return nil, err
	}

	msgChan := make(chan amqp091Message, 10)

	go func() {
		for del := range delChan {
			msgChan <- fromAmqpMessage(del)
		}
	}()
	return msgChan, nil
}

// Publish Publish a message to an exchange, if msg.Confirm is set we wait for publish confirmation
func (ch *amqp091Channel) Publish(addressName, subject string, msg amqp091Message) error {
	err := ch.ensureChannel()
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if !ch.confirm {
		return ch.channel.PublishWithContext(ctx, addressName, subject, false, false, toAmqpMessage(&msg))
	}

	dc, pErr := ch.channel.PublishWithDeferredConfirmWithContext(ctx, addressName, subject, false, false, toAmqpMessage(&msg))
	if pErr != nil {
		return pErr
	}
	if dc == nil {
		util.Logger.Debugf("Requested publish confirmation but was denied %v", ch.connection.clientIdentifier)
		return nil
	}
	// Wait for confirmation from the server
	recv := dc.Wait()
	if !recv {
		util.Logger.Debugf("Publish confirmation failed %v", ch.connection.clientIdentifier)
		return errors.New("Publish confirmation failed")
	}
	return nil
}

// channelNotifyCloseTimeout is the interval at which the channel-close fallback
// timer fires. Exposed as a variable so tests can shorten it without modifying
// production code.
var channelNotifyCloseTimeout = 10 * time.Second

// channelNotifyCloseLoop is the goroutine body for amqp091Channel.NotifyClose.
// standalone function so unit tests don't need a *amqp.Channel
func channelNotifyCloseLoop(cancelErrors <-chan string, closeErrors <-chan *amqp.Error,
	rec chan amqp091Error, isClosed func() bool, clientID string,
	timeout time.Duration) {
	defer func() {
		if err := recover(); err != nil {
			return
		}
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		select {
		case amqpErr := <-cancelErrors:
			var err amqp091Error
			if amqpErr != "" {
				err.error = amqp.Error{Reason: amqpErr}
			}
			util.Logger.Debugf("Received channel cancel notify for client %v : %v", clientID, err)
			select {
			case rec <- err:
				return
			default:
				return
			}
		case amqpErr := <-closeErrors:
			var err amqp091Error
			if amqpErr != nil {
				err = amqp091Error{*amqpErr}
			}
			util.Logger.Debugf("Received channel close notify for client %v : %v", clientID, err)
			select {
			case rec <- err:
				return
			default:
				return
			}
		case <-rec:
			util.Logger.Debugf("Received channel rec notify for client %v", clientID)
			// this should theoretically happen only if the subscribe function
			// sends a message on the rec channel while we are waiting
			return
		case <-timer.C:
			// Should not be necessary, but just in case the channel is closed and we don't get a notification,
			// we will check if the channel is closed and send a notification if it is. This is to prevent a
			// deadlock if the channel is closed and we are waiting for a notification that will never come.
			if isClosed() {
				msg := fmt.Sprintf("Channel closed for client %v", clientID)
				util.Logger.Debugf("%v, sending notify", msg)
				select {
				case rec <- amqp091Error{error: amqp.Error{Reason: msg}}:
				default:
				}
				return
			}
			// Channel is still open — reset the timer and keep waiting.
			timer.Reset(timeout)
		}
	}
}

// NotifyClose will be notified of deleted queues, or channel closures
func (ch *amqp091Channel) NotifyClose(rec chan amqp091Error) chan amqp091Error {
	cancelErrors := ch.channel.NotifyCancel(make(chan string, cap(rec)))
	closeErrors := ch.channel.NotifyClose(make(chan *amqp.Error, cap(rec)))

	go channelNotifyCloseLoop(cancelErrors, closeErrors, rec, ch.IsClosed, ch.connection.clientIdentifier, channelNotifyCloseTimeout)
	return rec
}

// Ack Ack a message
func (msg *amqp091Message) Ack() error {
	// For unit testing
	switch msg.delivery.(type) { //nolint:gocritic
	case amqp.Delivery:
		return msg.delivery.(amqp.Delivery).Ack(false)
	case *mock.Mock:
		args := msg.delivery.(*mock.Mock).Called()
		return args.Error(0)
	}
	return nil
}

// Nack Nack a message
func (msg *amqp091Message) Nack(requeue bool) error {
	if requeue {
		// Cap redelivery: if x-acquired-count already exceeds the threshold the
		// broker (4.3+) will not enforce delivery-limit, so force a dead-letter.
		if maxAcquiredCountHit(msg.Headers) {
			util.Logger.Debug("message exceeds delivery-limit, can not be retried")
			requeue = false
		}
	}
	// For unit testing
	switch msg.delivery.(type) { //nolint:gocritic
	case amqp.Delivery:
		return msg.delivery.(amqp.Delivery).Nack(false, requeue)
	case *mock.Mock:
		args := msg.delivery.(*mock.Mock).Called(false, requeue)
		return args.Error(0)
	}
	return nil
}

func maxAcquiredCountHit(headers amqp091Table) bool {
	maxed := false
	if c, ok := headers["x-acquired-count"]; ok {
		var count int32
		switch n := c.(type) {
		case int32:
			count = n
		case int64:
			count = int32(n) //nolint:gosec
		}
		if count > maxAcquiredCount {
			maxed = true
		}
	}
	return maxed
}

// Error Error
func (e *amqp091Error) Error() string {
	return e.error.Error()
}

// Code Error code from amqp.Error
func (e *amqp091Error) Code() int {
	return e.error.Code
}

// newAmqp091Error New error
func newAmqp091Error(e string, code int) amqp091Error {
	err := amqp091Error{}
	err.error = amqp.Error{Reason: e, Code: code}
	return err
}

// SetDelivery convenience method for unit tests
func (msg *amqp091Message) SetDelivery(delivery interface{}) {
	msg.delivery = delivery
}
