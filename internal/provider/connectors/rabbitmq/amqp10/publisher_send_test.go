// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package amqp10

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"testing"
	"time"

	goamqp "github.com/Azure/go-amqp"
	ramqp "github.com/rabbitmq/rabbitmq-amqp-go-client/pkg/rabbitmqamqp"
	pb "github.com/sassoftware/arke/api"
	"github.com/sassoftware/arke/internal/provider"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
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
	go func() { r.done <- bd.publish(ctx, r.msgs, r.errs) }()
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

	oneSubjectErr := r.send(t, pubMsg(pb.Address_QUEUE, "q"))
	assert.Equal(t, errMsgOneSubject, oneSubjectErr.GetMessage())
	assert.False(t, oneSubjectErr.GetIsFatal())
	oneSubjectErr2 := r.send(t, pubMsg(pb.Address_QUEUE, "q", "a", "b"))
	assert.Equal(t, errMsgOneSubject, oneSubjectErr2.GetMessage())
	assert.False(t, oneSubjectErr2.GetIsFatal())
	confirmErr := r.send(t, confirm)
	assert.Equal(t, errMsgConfirm, confirmErr.GetMessage())
	assert.False(t, confirmErr.GetIsFatal())
	dedupErr := r.send(t, dedup)
	require.NotNil(t, dedupErr)
	assert.False(t, dedupErr.GetIsFatal())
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
	assert.True(t, e.GetIsFatal())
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
		require.NotNil(t, e)
		assert.True(t, e.GetIsFatal())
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
	// Unlike a dead publisher link, a broker that was never reachable does
	// not need IsFatal: the caller has not lost an established connection.
	assert.False(t, e.GetIsFatal())
}

// newRecreateBD returns a bd whose NewPublisher hands out the given stubs in order.
func newRecreateBD(t *testing.T, stubs ...*publisherStub) (*BrokerDetails, *rabbitMQAMQP10ConnectionMock) {
	t.Helper()
	bd, conn := newTestPublisherBD(t, stubs[0])
	conn.ExpectedCalls = nil
	for _, s := range stubs {
		conn.On("NewPublisher", mock.Anything, mock.Anything, mock.Anything).Return(s, nil).Once()
	}
	return bd, conn
}

func waitDown(t *testing.T, h *publisherHandle) {
	t.Helper()
	select {
	case <-h.down:
	case <-time.After(3 * time.Second):
		t.Fatal("cycle did not end")
	}
}

func Test_PublisherFailureRecreatesPublisherAfterSilentRestartFailure(t *testing.T) {
	first, second := newPublisherStub(false), newPublisherStub(false)
	bd, conn := newRecreateBD(t, first, second)
	h, err := bd.acquirePublisher(context.Background())
	require.NoError(t, err)

	// Concurrent failures from one dead link produce a single recreation.
	var wg sync.WaitGroup
	for range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			h.manager.reportFailure(h, &goamqp.LinkError{})
		}()
	}
	wg.Wait()
	waitDown(t, h)

	h2, err := bd.acquirePublisher(context.Background())
	require.NoError(t, err)
	assert.Same(t, second, h2.publisher)
	assert.Equal(t, uint64(2), h2.epoch)
	h2.manager.waitClosed()
	assert.True(t, first.closed())
	assert.False(t, second.closed())
	conn.AssertNumberOfCalls(t, "NewPublisher", 2)
}

func Test_PublisherFailureIgnored(t *testing.T) {
	stub := newPublisherStub(false)
	bd, conn := newRecreateBD(t, stub)
	h, err := bd.acquirePublisher(context.Background())
	require.NoError(t, err)

	for _, e := range []error{errors.New("validation"), context.Canceled, context.DeadlineExceeded, nil} {
		h.manager.reportFailure(h, e)
	}
	assert.False(t, h.manager.hasRecreate())

	stale := *h
	stale.epoch = h.epoch + 1
	h.manager.reportFailure(&stale, &goamqp.SessionError{})
	assert.False(t, h.manager.hasRecreate())
	select {
	case <-h.down:
		t.Fatal("cycle ended")
	default:
	}
	conn.AssertNumberOfCalls(t, "NewPublisher", 1)
}

func Test_PublisherFailureFromFinishedCycleIgnored(t *testing.T) {
	bd, _ := newRecreateBD(t, newPublisherStub(false))
	h, err := bd.acquirePublisher(context.Background())
	require.NoError(t, err)
	cyclePublisher(t, bd, h.manager, 2)
	h.manager.reportFailure(h, &goamqp.ConnError{})
	assert.False(t, h.manager.hasRecreate())
}

func Test_PublisherFailureFromOlderGenerationKeepsPublisher(t *testing.T) {
	stub := newPublisherStub(false)
	bd, conn := newRecreateBD(t, stub)
	h, err := bd.acquirePublisher(context.Background())
	require.NoError(t, err)

	// A failure raced with a reconnect: it carries the generation from before.
	h.manager.mu.Lock()
	h.manager.recreate = true
	h.manager.failureGeneration = h.generation
	h.manager.mu.Unlock()
	cyclePublisher(t, bd, h.manager, 2)

	assert.False(t, h.manager.hasRecreate())
	h2, err := bd.acquirePublisher(context.Background())
	require.NoError(t, err)
	assert.Same(t, stub, h2.publisher)
	assert.False(t, stub.closed())
	conn.AssertNumberOfCalls(t, "NewPublisher", 1)
}

func Test_PublishDeadLinkOnSendRecreatesPublisher(t *testing.T) {
	first, second := newPublisherStub(false), newPublisherStub(false)
	first.publishFn = func(context.Context, *goamqp.Message, ramqp.PublishAsyncCallback) error {
		return &goamqp.LinkError{}
	}
	bd, _ := newRecreateBD(t, first, second)
	r := startPublish(context.Background(), bd)
	r.msgs <- pubMsg(pb.Address_QUEUE, "q", "a")
	require.NotNil(t, <-r.done)

	r2 := startPublish(context.Background(), bd)
	assert.Nil(t, r2.send(t, pubMsg(pb.Address_QUEUE, "q", "a")))
	assert.Len(t, second.sentMessages(), 1)
}
