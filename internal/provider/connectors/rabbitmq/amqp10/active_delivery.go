// Copyright © 2026, SAS Institute Inc., Cary, NC, USA. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package amqp10

import (
	"errors"
	"sync"

	ramqp "github.com/rabbitmq/rabbitmq-amqp-go-client/pkg/rabbitmqamqp"
)

// activeDelivery lets consumer teardown remove only handles owned by one consumer.
type activeDelivery struct {
	subscription *ConsumerSessionManager
	delivery     ramqp.IDeliveryContext
	settlement   *deliverySettlement
}

func newActiveDelivery(subscription *ConsumerSessionManager, delivery ramqp.IDeliveryContext) activeDelivery {
	if delivery == nil {
		return activeDelivery{
			subscription: subscription,
		}
	}
	return activeDelivery{
		subscription: subscription,
		delivery:     delivery,
		settlement:   &deliverySettlement{},
	}
}

var errSettlementInProgress = errors.New("settlement already in progress")
var errDeliveryReleased = errors.New("broker released a delivery after acknowledgement timeout")

// deliverySettlement serializes dispositions on one delivery context.
type deliverySettlement struct {
	mu      sync.Mutex
	settled bool
}

func (delivery activeDelivery) settle(settle func(ramqp.IDeliveryContext) error) error {
	if delivery.settlement == nil {
		return settle(delivery.delivery)
	}
	if !delivery.settlement.mu.TryLock() {
		return errSettlementInProgress
	}
	defer delivery.settlement.mu.Unlock()
	if delivery.settlement.settled {
		return errSettlementInProgress
	}
	if err := settle(delivery.delivery); err != nil {
		return err
	}
	delivery.settlement.settled = true
	return nil
}
