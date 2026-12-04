// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package amqp10

import (
	"context"
	"runtime"
	"testing"
	"time"

	goamqp "github.com/Azure/go-amqp"
	ramqp "github.com/rabbitmq/rabbitmq-amqp-go-client/pkg/rabbitmqamqp"
	pb "github.com/sassoftware/arke/api"
	"github.com/sassoftware/arke/internal/provider"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func pubMsg(typ pb.Address_TargetType, name string, subjects ...string) *pb.Message {
	return &pb.Message{
		Address: &pb.Address{Type: typ, Name: name, Subjects: subjects},
		Body:    []byte("body"),
	}
}

type publishRun struct {
	msgs chan *pb.Message
	errs chan *pb.Error
	done chan *pb.Error
}

func startPublish(ctx context.Context, bd *BrokerDetails) *publishRun {
	r := &publishRun{msgs: make(chan *pb.Message), errs: make(chan *pb.Error), done: make(chan *pb.Error, 1)}
	go func() { r.done <- bd.publishStream(ctx, r.msgs, r.errs) }()
	return r
}

// send delivers msg and returns the single errChan response.
func (r *publishRun) send(t *testing.T, msg *pb.Message) *pb.Error {
	t.Helper()
	select {
	case r.msgs <- msg:
	case <-time.After(2 * time.Second):
		t.Fatal("message not consumed")
	}
	select {
	case e := <-r.errs:
		return e
	case <-time.After(2 * time.Second):
		t.Fatal("no errChan response")
	}
	return nil
}

func Test_PublishSendsMappedMessages(t *testing.T) {
	stub := newPublisherStub(false)
	bd, _ := newTestPublisherBD(t, stub)
	r := startPublish(context.Background(), bd)

	m := pubMsg(pb.Address_TOPIC, "ex", "rk/1")
	m.Persistent = true
	m.Headers = map[string]string{"Content-Type": "text/plain", "Content-Encoding": "gzip", "k": "v"}
	assert.Nil(t, r.send(t, m))
	assert.Nil(t, r.send(t, pubMsg(pb.Address_QUEUE, "q", "ignored")))
	assert.Nil(t, r.send(t, pubMsg(pb.Address_STREAM, "s", "ignored")))

	sent := stub.sentMessages()
	require.Len(t, sent, 3)
	assert.Equal(t, "/exchanges/ex/rk%2F1", *sent[0].Properties.To)
	assert.True(t, sent[0].Header.Durable)
	assert.Equal(t, "text/plain", *sent[0].Properties.ContentType)
	assert.Equal(t, "gzip", *sent[0].Properties.ContentEncoding)
	assert.Equal(t, "v", sent[0].ApplicationProperties["k"])
	assert.Equal(t, "/queues/q", *sent[1].Properties.To)
	assert.Equal(t, "/queues/s", *sent[2].Properties.To)
	assert.False(t, sent[1].Header.Durable)

	require.Eventually(t, func() bool { return bd.produced.Load() == 3 }, 2*time.Second, time.Millisecond)
	close(r.msgs)
	assert.Nil(t, <-r.done)
}

func Test_PublishPerMessageErrorsKeepStreamAlive(t *testing.T) {
	stub := newPublisherStub(false)
	bd, _ := newTestPublisherBD(t, stub)
	r := startPublish(context.Background(), bd)

	confirm := pubMsg(pb.Address_QUEUE, "q", "a")
	confirm.Confirm = true
	dedup := pubMsg(pb.Address_STREAM, "s", "a")
	dedup.PublishId = 1

	assert.Equal(t, errMsgOneSubject, r.send(t, pubMsg(pb.Address_QUEUE, "q")).GetMessage())
	assert.Equal(t, errMsgOneSubject, r.send(t, pubMsg(pb.Address_QUEUE, "q", "a", "b")).GetMessage())
	assert.Equal(t, errMsgConfirm, r.send(t, confirm).GetMessage())
	assert.NotNil(t, r.send(t, dedup))
	assert.Empty(t, stub.sentMessages())

	assert.Nil(t, r.send(t, pubMsg(pb.Address_QUEUE, "q", "a")))
	select {
	case e := <-r.errs:
		t.Fatalf("unexpected extra errChan value: %v", e)
	case <-time.After(50 * time.Millisecond):
	}
}

func Test_PublishCycleEndReturnsErrorWithoutErrChanWrite(t *testing.T) {
	stub := newPublisherStub(false)
	bd, _ := newTestPublisherBD(t, stub)
	r := startPublish(context.Background(), bd)
	assert.Nil(t, r.send(t, pubMsg(pb.Address_QUEUE, "q", "a")))

	generation := bd.setConnectionState(provider.CONNECTING)
	bd.notifySessionManagers(sessionStateRecovering, generation)
	var e *pb.Error
	select {
	case e = <-r.done:
	case <-time.After(2 * time.Second):
		t.Fatal("Publish did not return")
	}
	require.NotNil(t, e)
	select {
	case v := <-r.errs:
		t.Fatalf("link error written to errChan: %v", v)
	default:
	}

	// A retry after the broker returns succeeds on the new cycle.
	bd.setConnectionState(provider.CONNECTED)
	r2 := startPublish(context.Background(), bd)
	assert.Nil(t, r2.send(t, pubMsg(pb.Address_QUEUE, "q", "a")))
}

func Test_PublishSendFailureIsReturned(t *testing.T) {
	stub := newPublisherStub(false)
	stub.publishFn = func(context.Context, *goamqp.Message, ramqp.PublishAsyncCallback) error {
		return &goamqp.LinkError{}
	}
	bd, _ := newTestPublisherBD(t, stub)
	r := startPublish(context.Background(), bd)
	r.msgs <- pubMsg(pb.Address_QUEUE, "q", "a")
	select {
	case e := <-r.done:
		assert.NotNil(t, e)
	case <-time.After(2 * time.Second):
		t.Fatal("Publish did not return")
	}
	assert.Empty(t, r.errs)
}

func Test_PublishStreamsAreIndependent(t *testing.T) {
	stub := newPublisherStub(false)
	bd, _ := newTestPublisherBD(t, stub)
	ctx1, cancel1 := context.WithCancel(context.Background())
	r1 := startPublish(ctx1, bd)
	r2 := startPublish(context.Background(), bd)
	assert.Nil(t, r1.send(t, pubMsg(pb.Address_QUEUE, "q", "a")))
	cancel1()
	assert.Nil(t, <-r1.done)
	assert.Nil(t, r2.send(t, pubMsg(pb.Address_QUEUE, "q", "a")))
}

func Test_PublishNoLeakWhenStreamDiesWithPendingErrChanWrite(t *testing.T) {
	stub := newPublisherStub(false)
	bd, _ := newTestPublisherBD(t, stub)
	before := runtime.NumGoroutine()
	ctx, cancel := context.WithCancel(context.Background())
	r := startPublish(ctx, bd)
	r.msgs <- pubMsg(pb.Address_QUEUE, "q", "a") // nobody reads errs
	require.Eventually(t, func() bool { return len(stub.sentMessages()) == 1 }, 2*time.Second, time.Millisecond)
	cancel()
	assert.Nil(t, <-r.done)
	assert.Eventually(t, func() bool { return runtime.NumGoroutine() <= before+3 }, 2*time.Second, 10*time.Millisecond)
}

func Test_PublishReturnsErrorWhenBrokerUnavailable(t *testing.T) {
	bd, _ := newTestPublisherBD(t, newPublisherStub(false))
	bd.setConnectionState(provider.DISCONNECTED)
	r := startPublish(context.Background(), bd)
	e := <-r.done
	require.NotNil(t, e)
}
