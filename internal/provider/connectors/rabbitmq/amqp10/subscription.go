// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package amqp10

import (
	"context"
	"sync"

	ramqp "github.com/rabbitmq/rabbitmq-amqp-go-client/pkg/rabbitmqamqp"
	pb "github.com/sassoftware/arke/api"
	"github.com/sassoftware/arke/internal/util"
)

type Subscription struct {
	ctx                context.Context
	source             *pb.Source
	bd                 *BrokerDetails
	publisher          *ramqp.Publisher
	state              *subscribeStateMachine
	messageCh          chan<- *pb.Message
	recoveryAttempts   int
	lastRecoveryError  *subscribeStateTransitionError
	consumerGeneration uint64
	session            *consumerSession

	eventMu           sync.Mutex
	pendingEvent      subscribeState
	pendingGeneration uint64
	eventWake         chan struct{}
}

// events returns the channel signalled when a connection event is pending.
func (s *Subscription) events() <-chan struct{} {
	s.eventMu.Lock()
	defer s.eventMu.Unlock()
	if s.eventWake == nil {
		s.eventWake = make(chan struct{}, 1)
	}
	return s.eventWake
}

// notify hands a connection-driven state request (Recovering or Stopping) to the
// subscription without blocking. The transition mutex is held while running()
// blocks, so events cannot go through transitionState. Stopping is never
// downgraded by a later Recovering request.
func (s *Subscription) notify(state subscribeState, generation uint64) {
	if state != subscribeStateRecovering && state != subscribeStateStopping {
		return
	}
	s.events()
	s.eventMu.Lock()
	defer s.eventMu.Unlock()

	// Decide whether the new request replaces the pending one.
	if s.pendingEvent != subscribeStateStopping && // never replace stopping (terminal state)
		(state == subscribeStateStopping || // always accept stopping
			s.pendingEvent != subscribeStateRecovering || // skip redundant replacement
			generation > s.pendingGeneration) { // unless its a newer generation
		s.pendingEvent = state
		s.pendingGeneration = generation
	}
	select {
	case s.eventWake <- struct{}{}:
	default:
	}
}

// takeEventAfter consumes an event, ignoring Recovering requests covered by the
// consumer's generation. Newer reconnects and all Stopping requests must be handled.
func (s *Subscription) takeEventAfter(generation uint64) subscribeState {
	state, eventGeneration := s.takePendingEvent()
	if state == subscribeStateRecovering && eventGeneration <= generation {
		return subscribeStateNone
	}
	return state
}

// takePendingEvent atomically returns and clears the event and its generation,
// so a concurrent notification cannot be lost or paired with the wrong generation.
// A buffered wake-up may remain after the event is consumed.
func (s *Subscription) takePendingEvent() (subscribeState, uint64) {
	s.eventMu.Lock()
	defer s.eventMu.Unlock()
	state := s.pendingEvent
	generation := s.pendingGeneration
	s.pendingEvent = subscribeStateNone
	s.pendingGeneration = 0
	return state, generation
}

// activeDelivery lets consumer teardown remove only handles owned by one subscription.
type activeDelivery struct {
	subscription *Subscription
	delivery     ramqp.IDeliveryContext
}

// activeDeliveryTracker records the active-message entries owned by one
// subscription so teardown can clean both queue and stream deliveries.
type activeDeliveryTracker struct {
	mu             sync.Mutex
	closed         bool
	activeMessages *util.ConcurrentMap
	ownedMessages  map[string]struct{}
}

func newActiveDeliveryTracker(activeMessages *util.ConcurrentMap) *activeDeliveryTracker {
	return &activeDeliveryTracker{
		activeMessages: activeMessages,
		ownedMessages:  make(map[string]struct{}),
	}
}

func (t *activeDeliveryTracker) add(uuid string, message any) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return false
	}
	t.activeMessages.Add(uuid, message)
	t.ownedMessages[uuid] = struct{}{}
	return true
}

func (t *activeDeliveryTracker) delete(uuid string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.activeMessages.Delete(uuid)
	delete(t.ownedMessages, uuid)
}

func (t *activeDeliveryTracker) cleanupActiveDeliveries() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.closed = true
	messageIDs := make([]string, 0, len(t.ownedMessages))
	for uuid := range t.ownedMessages {
		messageIDs = append(messageIDs, uuid)
		delete(t.ownedMessages, uuid)
	}
	cleanupActiveDeliveries(t.activeMessages, nil, messageIDs)
}

// cleanupActiveDeliveries removes only active-message entries owned by the
// given queue subscription or stream delivery tracker.
func cleanupActiveDeliveries(activeMessages *util.ConcurrentMap, subscription *Subscription, ownedStreamMessageIDs []string) {
	if subscription != nil {
		for _, uuid := range activeMessages.GetList() {
			value, ok := activeMessages.Get(uuid)
			if !ok {
				continue
			}
			delivery, ok := value.(*activeDelivery)
			if ok && delivery.subscription == subscription {
				activeMessages.DeleteIfEqual(uuid, delivery)
			}
		}
	}
	for _, uuid := range ownedStreamMessageIDs {
		activeMessages.Delete(uuid)
	}
}

// peekStopping reports whether a Stopping request is pending, leaving it queued.
func (s *Subscription) peekStopping() bool {
	s.eventMu.Lock()
	defer s.eventMu.Unlock()
	return s.pendingEvent == subscribeStateStopping
}
