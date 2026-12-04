package broker

import (
	"sync"
	"testing"
	"time"
)

func TestNewQueue(t *testing.T) {

	q, err := NewQueue(3)
	if err != nil {
		t.Errorf("expected queue creation to succeed, got error: %v", err)
	}
	want := 0
	got := q.Len()

	if got != want {
		t.Errorf("expected %d, got %d", want, got)
	}

	q, err = NewQueue(0)
	if err == nil {
		t.Fatalf("expected creation to fail, got a success")
	}
	if q != nil {
		t.Fatalf("expected nil queue for invalid capacity, got a non-nil queue")
	}

	q, err = NewQueue(-1)
	if err == nil {
		t.Fatalf("expected creation to fail, got a success")
	}
	if q != nil {
		t.Fatalf("expected nil queue for invalid capacity, got a non-nil queue")
	}

}

func TestQueueCapacity(t *testing.T) {
	q, err := NewQueue(2)
	if err != nil {
		t.Fatalf("expected queue creation to succeed, got error: %v", err)
	}

	got := q.Put(10)
	if !got {
		t.Error("expected first Put to succeed")
	}

	got = q.Put(20)
	if !got {
		t.Error("expected second Put to succeed")
	}

	if got := q.Len(); got != 2 {
		t.Errorf("expected queue length 2, got %d", got)
	}

	value, ok := q.Get()
	if !ok {
		t.Fatal("expected Get to succeed")
	}
	if value != 10 {
		t.Errorf("expected to get 10, got %d", value)
	}

	got = q.Put(30)
	if !got {
		t.Error("expected Put to succeed after Get freed capacity")
	}

	if got := q.Len(); got != 2 {
		t.Errorf("expected queue length 2 after reuse, got %d", got)
	}
}

func TestPut(t *testing.T) {

	q, err := NewQueue(3)
	if err != nil {
		t.Errorf("expected queue creation to succeed, got error: %v", err)
	}
	want := 0
	q.Put(10)

	got, ok := q.Get()
	want, wantOk := 10, true

	if got != want {
		t.Errorf("expected %d, got %d", want, got)
	}
	if ok != wantOk {
		t.Errorf("expected %t, got %t", wantOk, ok)
	}

	if got := q.Len(); got != 0 {
		t.Errorf("expected queue to be empty, got length %d", got)
	}

}

func TestGet(t *testing.T) {

	q, err := NewQueue(3)
	if err != nil {
		t.Errorf("expected queue creation to succeed, got error: %v", err)
	}
	want := 0
	//q.items = append(q.items, 10, 20, 30)
	q.Put(10)

	got, ok := q.Get()
	want, wantOk := 10, true

	if got != want {
		t.Errorf("expected %d, got %d", want, got)
	}

	if ok != wantOk {
		t.Errorf("expected %t, got %t", wantOk, ok)
	}

	if q.Len() != 0 {
		t.Error("expected to be empty")
	}

}

func TestFifo(t *testing.T) {

	q, err := NewQueue(3)
	if err != nil {
		t.Errorf("expected queue creation to succeed, got error: %v", err)
	}
	q.Put(10)
	q.Put(20)
	q.Put(30)
	expected := []int{10, 20, 30}

	for i := 0; i < len(expected); i++ {

		want, wantOk := expected[i], true
		got, ok := q.Get()

		if got != want {
			t.Errorf("expected %d, got %d", want, got)
		}
		if ok != wantOk {
			t.Errorf("expected %t, got %t", wantOk, ok)
		}

	}

	if got := q.Len(); got != 0 {
		t.Errorf("expected queue to be empty after draining, got length %d", got)
	}

}
func TestReuseQueue(t *testing.T) {

	q, err := NewQueue(3)
	if err != nil {
		t.Errorf("expected queue creation to succeed, got error: %v", err)
	}
	want := 0
	q.Put(10)
	got, ok := q.Get()
	want, wantOk := 10, true

	if got != want {
		t.Errorf("expected %d, got %d", want, got)
	}

	if ok != wantOk {
		t.Errorf("expected %t, got %t", wantOk, ok)
	}

	if q.Len() != 0 {
		t.Error("expected to be empty")
	}

	q.Put(20)
	if q.Len() != 1 {
		t.Error("expected to have one item")
	}
	got, ok = q.Get()
	want, wantOk = 20, true

	if got != want {
		t.Errorf("expected %d, got %d", want, got)
	}

	if ok != wantOk {
		t.Errorf("expected %t, got %t", wantOk, ok)
	}

}

func TestPutBlocksWhenFull(t *testing.T) {
	q, err := NewQueue(1)
	if err != nil {
		t.Fatalf("creating queue: %v", err)
	}

	if !q.Put(10) {
		t.Fatal("expected initial Put to succeed")
	}

	started := make(chan struct{})
	done := make(chan bool, 1)

	go func() {
		close(started)
		done <- q.Put(20)
	}()

	// Make sure the goroutine has started before checking whether it blocks.
	<-started

	select {
	case <-done:
		t.Fatal("Put completed while the queue was full")
	case <-time.After(50 * time.Millisecond):
		// Expected: Put is blocked.
	}

	value, ok := q.Get()
	if !ok || value != 10 {
		t.Fatalf("expected to get 10, got %d, ok=%t", value, ok)
	}

	select {
	case success := <-done:
		if !success {
			t.Error("expected blocked Put to succeed after space became available")
		}
	case <-time.After(1 * time.Second):
		t.Fatal("Put did not unblock after Get freed capacity")
	}
}

func TestGetBlocksWhenEmpty(t *testing.T) {
	q, err := NewQueue(1)
	if err != nil {
		t.Fatalf("creating queue: %v", err)
	}

	type result struct {
		value int
		ok    bool
	}

	started := make(chan struct{})
	done := make(chan result, 1)

	go func() {
		close(started)
		value, ok := q.Get()
		done <- result{value: value, ok: ok}
	}()

	<-started

	select {
	case <-done:
		t.Fatal("Get completed while the queue was empty")
	case <-time.After(50 * time.Millisecond):
		// Expected: Get is blocked.
	}

	if !q.Put(42) {
		t.Fatal("expected Put to succeed")
	}

	select {
	case got := <-done:
		if !got.ok {
			t.Fatal("expected blocked Get to succeed after Put")
		}
		if got.value != 42 {
			t.Errorf("expected to get 42, got %d", got.value)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("Get did not unblock after Put added an item")
	}
}

func TestConcurrentQueue(t *testing.T) {
	const (
		producerCount    = 4
		consumerCount    = 4
		itemsPerProducer = 50
	)

	totalItems := producerCount * itemsPerProducer
	itemsPerConsumer := totalItems / consumerCount

	q, err := NewQueue(10)
	if err != nil {
		t.Fatalf("creating queue: %v", err)
	}

	var wg sync.WaitGroup
	var resultsMu sync.Mutex
	results := make(map[int]int)

	for consumer := 0; consumer < consumerCount; consumer++ {
		wg.Add(1)
		go func() {
			defer wg.Done()

			for i := 0; i < itemsPerConsumer; i++ {
				value, ok := q.Get()
				if !ok {
					t.Errorf("expected Get to succeed")
					continue
				}

				resultsMu.Lock()
				results[value]++
				resultsMu.Unlock()
			}
		}()
	}

	for producer := 0; producer < producerCount; producer++ {
		wg.Add(1)
		go func(producer int) {
			defer wg.Done()

			for i := 0; i < itemsPerProducer; i++ {
				value := producer*itemsPerProducer + i
				if !q.Put(value) {
					t.Errorf("expected Put(%d) to succeed", value)
				}
			}
		}(producer)
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("concurrent producers and consumers did not finish")
	}

	if got := q.Len(); got != 0 {
		t.Errorf("expected queue to be empty, got length %d", got)
	}

	resultsMu.Lock()
	defer resultsMu.Unlock()

	if len(results) != totalItems {
		t.Errorf("expected %d distinct items, got %d", totalItems, len(results))
	}

	for value, count := range results {
		if count != 1 {
			t.Errorf("expected item %d exactly once, got %d occurrences", value, count)
		}
	}
}
