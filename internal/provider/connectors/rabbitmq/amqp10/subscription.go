// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package amqp10

import (
	"sync"

	"github.com/sassoftware/arke/internal/util"
)

// activeDeliveryTracker records the active-message entries owned by one stream
// subscription so teardown can clean up its outstanding deliveries.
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
	for uuid := range t.ownedMessages {
		t.activeMessages.Delete(uuid)
		delete(t.ownedMessages, uuid)
	}
}
