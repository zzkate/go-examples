package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// сбросить глобальный пул очередей между тестами
func resetQueues() {
	qMutex.Lock()
	queues = map[string]*Queue{}
	qMutex.Unlock()
}

func TestQueueFIFO(t *testing.T) {
	q := NewQueue()
	q.Push(&QueueMessage{Value: "cat"})
	q.Push(&QueueMessage{Value: "dog"})

	m1 := q.WaitForNext(0)
	m2 := q.WaitForNext(0)

	if m1 == nil || m1.Value != "cat" {
		t.Fatalf("первое сообщение = %v, ожидалось cat", m1)
	}
	if m2 == nil || m2.Value != "dog" {
		t.Fatalf("второе сообщение = %v, ожидалось dog", m2)
	}
}

func TestQueueTimeoutReturnsNil(t *testing.T) {
	q := NewQueue()
	m := q.WaitForNext(10 * time.Millisecond)
	if m != nil {
		t.Fatalf("ожидалось nil по таймауту, получено %v", m.Value)
	}
}

// сообщение, положенное в момент ожидания, должно дойти до первого ожидающего
func TestQueueWaitThenPush(t *testing.T) {
	q := NewQueue()
	got := make(chan *QueueMessage, 1)
	go func() {
		got <- q.WaitForNext(time.Second)
	}()

	time.Sleep(10 * time.Millisecond) // даём получателю встать в очередь ожидания
	q.Push(&QueueMessage{Value: "hello"})

	select {
	case m := <-got:
		if m == nil || m.Value != "hello" {
			t.Fatalf("сообщение = %v, ожидалось hello", m)
		}
	case <-time.After(time.Second):
		t.Fatal("сообщение не было получено вовремя")
	}
}

func TestPutHandlerOK(t *testing.T) {
	resetQueues()
	req := httptest.NewRequest(http.MethodPut, "/pet?v=cat", nil)
	rec := httptest.NewRecorder()
	putHandler(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("PUT вернул %d, ожидалось 200", rec.Code)
	}
}

func TestPutHandlerBadRequestWithoutV(t *testing.T) {
	resetQueues()
	req := httptest.NewRequest(http.MethodPut, "/pet", nil)
	rec := httptest.NewRecorder()
	putHandler(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("PUT без v вернул %d, ожидалось 400", rec.Code)
	}
}

func TestGetHandlerReturnsMessage(t *testing.T) {
	resetQueues()

	putReq := httptest.NewRequest(http.MethodPut, "/pet?v=dog", nil)
	putHandler(httptest.NewRecorder(), putReq)

	getReq := httptest.NewRequest(http.MethodGet, "/pet", nil)
	rec := httptest.NewRecorder()
	getHandler(rec, getReq)

	if rec.Code != http.StatusOK {
		t.Fatalf("GET вернул %d, ожидалось 200", rec.Code)
	}
	if rec.Body.String() != "dog" {
		t.Fatalf("тело ответа = %q, ожидалось dog", rec.Body.String())
	}
}

func TestGetHandlerEmptyQueue(t *testing.T) {
	resetQueues()
	req := httptest.NewRequest(http.MethodGet, "/nonexistent", nil)
	rec := httptest.NewRecorder()
	getHandler(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("GET пустой очереди вернул %d, ожидалось 404", rec.Code)
	}
}
