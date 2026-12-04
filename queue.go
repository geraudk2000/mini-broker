package broker

import (
	"errors"
	"sync"
)

type Queue struct {
	items    []int
	capacity int

	mu       sync.Mutex
	notEmpty *sync.Cond
	notFull  *sync.Cond
}

func NewQueue(capacity int) (*Queue, error) {

	if capacity <= 0 {
		return nil, errors.New("queue capacity must be greater than zero")
	}

	q := &Queue{
		items:    make([]int, 0, capacity),
		capacity: capacity,
	}

	q.notEmpty = sync.NewCond(&q.mu)
	q.notFull = sync.NewCond(&q.mu)

	return q, nil
}

func (q *Queue) Put(item int) bool {

	q.mu.Lock()
	defer q.mu.Unlock()

	for len(q.items) >= q.capacity {
		q.notFull.Wait()
	}
	q.items = append(q.items, item)
	q.notEmpty.Signal()

	return true
}

func (q *Queue) Get() (int, bool) {

	q.mu.Lock()
	defer q.mu.Unlock()

	for len(q.items) == 0 {
		q.notEmpty.Wait()
	}

	value := q.items[0]
	q.items = q.items[1:]
	q.notFull.Signal()
	return value, true

}

func (q *Queue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.items)
}
