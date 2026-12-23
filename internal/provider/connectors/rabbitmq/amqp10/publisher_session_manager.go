// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package amqp10

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	goamqp "github.com/Azure/go-amqp"
	rabbitmqamqp "github.com/rabbitmq/rabbitmq-amqp-go-client/pkg/rabbitmqamqp"
	ramqp "github.com/rabbitmq/rabbitmq-amqp-go-client/pkg/rabbitmqamqp"
	pb "github.com/sassoftware/arke/api"
	"github.com/sassoftware/arke/i18n"
	"github.com/sassoftware/arke/internal/provider"
	"github.com/sassoftware/arke/internal/util"
)

const (
	errMsgOneSubject      = "exactly one subject allowed in an Address with Publish"
	errMsgConfirm         = "Unsupported: Publish does not support publish confirmation"
	errMsgPublisherName   = "PublisherName not set on message, PublisherName is required when PublishID is set"
	errMsgQueueDedup      = "Message deduplication is not supported by Queue types"
	errMsgStreamDedup     = "Message deduplication is not supported by the AMQP 1.0 provider"
	errMsgPublisherClosed = "publisher connection to broker was lost"

	publisherCloseTimeout = 5 * time.Second
)

// publisherStableCycle is how long a cycle must last before a failure in it no
// longer counts toward the recovery attempt limit.
var publisherStableCycle = 10 * time.Second

// publisherAcquireTimeout bounds how long acquirePublisher waits for a usable
// cycle, matching the wait the server applies in WaitForConnect.
var publisherAcquireTimeout = provider.CONNECTTIMEOUT * time.Second

var (
	errPublisherManagerStopped = errors.New("publisher session manager stopped")
	errPublisherUnavailable    = errors.New("publisher is unavailable: broker connection is closed or disconnected")
	errPublisherAcquireTimeout = errors.New("timed out waiting for the publisher to become available")
)

// publisherHandle is what a stream needs to send during one cycle. It is issued
// only while the cycle is active and must not be reused once down is closed.
type publisherHandle struct {
	publisher  rabbitMQAMQP10PublisherShim
	epoch      uint64
	generation uint64
	down       <-chan struct{}
	manager    *PublisherSessionManager
	stats      publishStats
	// sends is the manager's in-flight send counter for this publisher; see beginSend.
	sends *sync.WaitGroup
}

// beginSend reserves the right to use the publisher. It fails once the cycle
// has ended, so detachAndClose never closes a publisher a send is about to use.
func (h *publisherHandle) beginSend() bool {
	h.manager.mu.Lock()
	defer h.manager.mu.Unlock()
	if !h.manager.active || h.manager.epoch != h.epoch {
		return false
	}
	h.sends.Add(1)
	return true
}

// publish serves one provider.Publish call. The server expects exactly one
// errChan value per message, so every received message ends in one errChan write
// or in a returned error (which the server forwards itself). Never both.
func (h *publisherHandle) publish(ctx context.Context, messageChannel <-chan *pb.Message, errChan chan<- *pb.Error) *pb.Error {
	cycleEnded := &pb.Error{Message: errMsgPublisherClosed, IsFatal: true}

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
				if !h.beginSend() {
					return cycleEnded
				}
				err := h.publisher.PublishAsync(ctx, amqpMsg, h.resultCallback(msg))
				h.sends.Done()
				if err != nil {
					if ctx.Err() != nil {
						return nil
					}
					h.manager.reportFailure(h, err)
					return &pb.Error{Message: err.Error(), IsFatal: true}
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

// resultCallback handles the broker outcome of msg after the stream loop has
// moved on. As in AMQP 0.9.1, broker outcomes are not reported to the
// publisher: only dead-link errors recreate the publisher, and rejected,
// released and unexpected outcomes are logged without the body.
func (h *publisherHandle) resultCallback(msg *pb.Message) rabbitmqamqp.PublishAsyncCallback {
	clientID := h.stats.clientID()
	return func(result *rabbitmqamqp.PublishResult, err error) {
		if err != nil {
			if !errors.Is(err, context.Canceled) {
				util.Logger.Warn(i18n.ClientPublishError, err.Error(), clientID)
				h.manager.reportFailure(h, err)
			}
			return
		}
		failure := publishFailureDescription(result)
		if failure == "" {
			h.stats.recordPublished()
			util.Logger.Trace(i18n.ClientPublished, clientID)
			return
		}
		// One Warn per rejected or released message can flood the log when a
		// queue or node is down and thousands of messages are in flight.
		util.Logger.Warn(i18n.ClientPublishError, fmt.Sprintf("%s (%s)", failure, describeMessage(msg)), clientID)
	}
}

// PublisherSessionManager owns the broker's single anonymous publisher on top of
// the shared SessionManager. It never reads messages: streams send through
// handles for the current cycle. A cycle is one Running period; it starts in
// starting and ends when running returns or recovering/stopping runs.
type PublisherSessionManager struct {
	SessionManager

	// mu guards the fields below. It is never held across a blocking call.
	mu        sync.Mutex
	publisher rabbitMQAMQP10PublisherShim
	// sends counts sends in flight on publisher, across cycles. It is created
	// with the publisher so detachAndClose waits only for that publisher's sends.
	sends          *sync.WaitGroup
	active         bool
	epoch          uint64
	down           chan struct{}
	connGeneration uint64
	changed        chan struct{}
	stopped        bool

	// recreate is set by reportFailure when the publisher's link is dead.
	// failureGeneration is the connection generation of the handle that failed.
	recreate          bool
	failureGeneration uint64
	failureWake       chan struct{}

	pubLinkGeneration atomic.Uint64

	// closeWG tracks background publisher closes so disconnect and tests can wait.
	closeWG sync.WaitGroup
}

func newPublisherSessionManager(bd *BrokerDetails) *PublisherSessionManager {
	p := &PublisherSessionManager{
		SessionManager: SessionManager{
			ctx:   bd.ctx,
			bd:    bd,
			state: newSessionStateMachine(),
		},
		failureWake: make(chan struct{}, 1),
	}
	p.configureStateTransitions()
	return p
}

func (p *PublisherSessionManager) configureStateTransitions() {
	p.state.registerTransitionFunc(sessionStateStarting, p.starting)
	p.state.registerTransitionFunc(sessionStateRunning, p.running)
	p.state.registerTransitionFunc(sessionStateRecovering, p.recovering)
	p.state.registerTransitionFunc(sessionStateStopping, p.stopping)
}

func (p *PublisherSessionManager) starting() (sessionState, *sessionStateTransitionError) {
	register := func() { p.bd.registerPublisherSessionManager(p) }
	if next, done := p.preflight(register); done {
		return next, nil
	}
	if next := p.ensurePublisher(); next != sessionStateNone {
		return next, nil
	}
	p.startCycle()
	return sessionStateRunning, nil
}

// ensurePublisher creates the anonymous publisher when there is none. It returns
// a state other than None when the manager must leave Starting instead; a
// recoverable failure is recorded on lastRecoveryError for waitForReconnect to
// report once recovery attempts are exhausted.
func (p *PublisherSessionManager) ensurePublisher() sessionState {
	p.mu.Lock()
	exists := p.publisher != nil
	p.mu.Unlock()
	if exists {
		return sessionStateNone
	}

	conn := p.bd.connection()
	if conn == nil {
		// disconnect() clears the connection, so there is nothing to publish on.
		return sessionStateStopping
	}

	linkName := fmt.Sprintf("%s-publisher-%d", p.bd.ClientIdentifier, p.pubLinkGeneration.Add(1))
	opts := &ramqp.PublisherOptions{
		Id:             linkName,
		SenderLinkName: linkName,
	}
	// The anonymous publisher has no target; each message carries its own To.
	publisher, err := conn.NewPublisher(p.ctx, nil, opts)
	if err != nil {
		if p.ctx.Err() != nil || p.bd.ClientDisconnect.Load() {
			return sessionStateStopping
		}
		p.lastRecoveryError = &sessionStateTransitionError{
			name:             sessionNamePublisher,
			err:              err,
			msg:              "an error occurred while creating the publisher",
			clientIdentifier: p.bd.ClientIdentifier,
		}
		return sessionStateRecovering
	}
	p.mu.Lock()
	p.publisher = publisher
	p.sends = &sync.WaitGroup{}
	p.mu.Unlock()
	return sessionStateNone
}

// running only waits for the cycle to end; streams do their own sending.
func (p *PublisherSessionManager) running() (sessionState, *sessionStateTransitionError) {
	events := p.events()
	started := time.Now()
	for {
		select {
		case <-p.ctx.Done():
			p.endCycle()
			return sessionStateStopping, nil
		case <-p.failureWake:
			if p.hasRecreate() {
				p.endCycle()
				if time.Since(started) >= publisherStableCycle {
					p.resetRecovery()
				}
				return sessionStateRecovering, nil
			}
		case <-events:
			if next := p.takeEventAfter(p.connectionGeneration); next != sessionStateNone {
				p.endCycle()
				p.resetRecoveryIfRecovering(next)
				return next, nil
			}
		}
	}
}

// recovering keeps the publisher by default: the client library re-attaches its
// sender link when the connection returns. When a send failure marked the link
// dead and the connection generation did not change since that failure, the
// library did not re-attach it, so the publisher is replaced.
func (p *PublisherSessionManager) recovering() (sessionState, *sessionStateTransitionError) {
	p.endCycle()
	recreate, failureGeneration := p.takeRecreate()
	next, transitionErr := p.waitForReconnect(sessionNamePublisher, "")
	if recreate && next == sessionStateStarting && failureGeneration == p.connectionGeneration {
		p.detachAndClose()
	}
	return next, transitionErr
}

func (p *PublisherSessionManager) hasRecreate() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.recreate
}

func (p *PublisherSessionManager) takeRecreate() (bool, uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	recreate, generation := p.recreate, p.failureGeneration
	p.recreate = false
	return recreate, generation
}

// isDeadLinkError reports whether err means the sender link, its session or its
// connection is gone, so the publisher cannot send until it is re-attached.
func isDeadLinkError(err error) bool {
	var linkErr *goamqp.LinkError
	var sessionErr *goamqp.SessionError
	var connErr *goamqp.ConnError
	return errors.As(err, &linkErr) || errors.As(err, &sessionErr) || errors.As(err, &connErr)
}

// reportFailure records a send failure seen through h. Only dead-link errors
// count. Reports from a finished cycle, or repeats within the same cycle, are
// ignored, so concurrent failures from one dead link cause one recreation.
func (p *PublisherSessionManager) reportFailure(h *publisherHandle, err error) {
	if err == nil || errors.Is(err, context.Canceled) {
		return
	}
	if !isDeadLinkError(err) {
		util.Logger.Debugf("ignoring publish error of type %T for client %s: %v", err, p.bd.ClientIdentifier, err)
		return
	}
	p.mu.Lock()
	if !p.active || p.epoch != h.epoch || p.recreate {
		p.mu.Unlock()
		return
	}
	p.recreate = true
	p.failureGeneration = h.generation
	// End the cycle now so waitHandle cannot issue the dead cycle's handle
	// before running() gets to endCycle.
	p.endCycleLocked()
	p.mu.Unlock()
	util.Logger.Warn(i18n.PublisherSendFailure, p.bd.ClientIdentifier, fmt.Sprintf("%T", err), err.Error())
	select {
	case p.failureWake <- struct{}{}:
	default:
	}
}

func (p *PublisherSessionManager) stopping() (sessionState, *sessionStateTransitionError) {
	p.endCycle()
	p.detachAndClose()
	p.markStopped()
	// Only remove our own entry; a newer manager may now own the field.
	p.bd.clearPublisherSessionManager(p)
	return sessionStateStopped, nil
}

// startCycle opens a new cycle. It marks the manager active only after down
// exists, so an issued handle never sees a closed or missing down channel.
func (p *PublisherSessionManager) startCycle() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.epoch++
	p.down = make(chan struct{})
	p.connGeneration = p.connectionGeneration
	p.active = true
	p.signalChangedLocked()
}

// endCycle closes the current cycle, if any. Clearing active and closing down
// in one locked step keeps both consistent for anyone issuing a handle.
func (p *PublisherSessionManager) endCycle() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.endCycleLocked()
}

// endCycleLocked is endCycle for callers holding p.mu.
func (p *PublisherSessionManager) endCycleLocked() {
	if !p.active {
		return
	}
	p.active = false
	close(p.down)
	p.signalChangedLocked()
}

// signalChangedLocked wakes everyone waiting on activeSignal. Callers hold p.mu.
// A replaced channel is used instead of a sync.Cond because waiters must also
// select on ctx.Done() and a timeout, which Cond.Wait cannot do.
func (p *PublisherSessionManager) signalChangedLocked() {
	if p.changed != nil {
		close(p.changed)
	}
	p.changed = make(chan struct{})
}

// activeSignal returns a channel that is closed the next time active changes.
func (p *PublisherSessionManager) activeSignal() <-chan struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.changed == nil {
		p.changed = make(chan struct{})
	}
	return p.changed
}

// markStopped records that this manager will never run again and wakes
// anything waiting for a handle.
func (p *PublisherSessionManager) markStopped() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stopped {
		return
	}
	p.stopped = true
	p.signalChangedLocked()
}

func (p *PublisherSessionManager) isStopped() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.stopped
}

// waitHandle returns a handle for the current cycle, waiting while the manager
// is starting or recovering. The wait is bounded by ctx and
// publisherAcquireTimeout. It waits on the active-change signal rather than the
// state machine, which can already read Running while no cycle is active.
func (p *PublisherSessionManager) waitHandle(ctx context.Context) (*publisherHandle, error) {
	timer := time.NewTimer(publisherAcquireTimeout)
	defer timer.Stop()
	for {
		p.mu.Lock()
		if p.active && p.publisher != nil {
			h := &publisherHandle{
				publisher:  p.publisher,
				epoch:      p.epoch,
				generation: p.connGeneration,
				down:       p.down,
				manager:    p,
				stats:      p.bd,
				sends:      p.sends,
			}
			p.mu.Unlock()
			return h, nil
		}
		if p.stopped {
			p.mu.Unlock()
			return nil, errPublisherManagerStopped
		}
		// Taken under the same lock as the checks, so a change after Unlock
		// has already closed this channel.
		if p.changed == nil {
			p.changed = make(chan struct{})
		}
		signal := p.changed
		p.mu.Unlock()

		select {
		case <-signal:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
			return nil, errPublisherAcquireTimeout
		}
	}
}

// detachAndClose removes the publisher so nothing can reach it, then closes it
// in the background once sends already inside PublishAsync have returned (or
// publisherCloseTimeout passed). Close waits for in-flight confirmations, which
// must not hold up a transition. Callers end the cycle first, so no new send
// can begin on this publisher.
func (p *PublisherSessionManager) detachAndClose() {
	p.mu.Lock()
	publisher, sends := p.publisher, p.sends
	p.publisher, p.sends = nil, nil
	if publisher != nil {
		p.closeWG.Add(1)
	}
	p.mu.Unlock()
	if publisher == nil {
		return
	}
	go func() {
		defer p.closeWG.Done()
		ctx, cancel := context.WithTimeout(context.Background(), publisherCloseTimeout)
		defer cancel()
		drained := make(chan struct{})
		go func() {
			sends.Wait()
			close(drained)
		}()
		select {
		case <-drained:
		case <-ctx.Done():
		}
		if err := publisher.Close(ctx); err != nil {
			util.Logger.Warn(i18n.PublisherCloseError, p.bd.ClientIdentifier, err.Error())
		}
	}()
}

// waitClosed blocks until all background publisher closes have finished.
func (p *PublisherSessionManager) waitClosed() {
	p.closeWG.Wait()
}

// publishTarget builds the destination for msg: streams are addressed as queues,
// everything else (including QUEUE, as in the AMQP 0.9.1 path) as an exchange with
// the subject as routing key. The library percent-encodes both per the RabbitMQ
// AMQP address v2 format.
func publishTarget(msg *pb.Message) ramqp.ITargetAddress {
	address := msg.GetAddress()
	if address.GetType() == pb.Address_STREAM {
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

// describeMessage identifies a message for logs and errors without exposing
// its body or headers.
func describeMessage(msg *pb.Message) string {
	addr := msg.GetAddress()
	subject := ""
	if subjects := addr.GetSubjects(); len(subjects) > 0 {
		subject = subjects[0]
	}
	return fmt.Sprintf("address=%s/%s type=%s uuid=%q bodyBytes=%d",
		addr.GetName(), subject, addr.GetType(), msg.GetUuid(), len(msg.GetBody()))
}

// publishFailureDescription explains a non-accepted outcome, or returns "" for
// an accepted one. Rejected outcomes carry the queue and reason from the
// broker's error info (RabbitMQ 4.3+).
func publishFailureDescription(result *rabbitmqamqp.PublishResult) string {
	switch outcome := result.Outcome.(type) {
	case *rabbitmqamqp.StateAccepted:
		return ""
	case *rabbitmqamqp.StateRejected:
		queue, reason := "", ""
		if outcome.Error != nil {
			if v, ok := outcome.Error.Info["queue"].(string); ok {
				queue = v
			}
			if v, ok := outcome.Error.Info["reason"].(string); ok {
				reason = v
			}
			if reason == "" {
				reason = outcome.Error.Description
			}
		}
		if rejected := result.MessageRejectedError; rejected != nil {
			if queue == "" {
				queue = rejected.RejectedBy
			}
			if reason == "" {
				reason = rejected.Reason
			}
		}
		return fmt.Sprintf("message rejected by broker: queue=%q reason=%q", queue, reason)
	case *rabbitmqamqp.StateReleased:
		return "message released by broker"
	default:
		return fmt.Sprintf("unexpected publish outcome %T", outcome)
	}
}
