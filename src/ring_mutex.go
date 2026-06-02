package src

import "sync"

type RingMutex struct {
	mu       sync.Mutex
	notEmpty *sync.Cond
	notFull  *sync.Cond

	buf  []any
	head int
	tail int
	len  int
	cap  int
}

func NewRingMutex(capacity int) *RingMutex {
	if capacity <= 0 {
		panic("RingMutex: capacity must be > 0")
	}

	r := &RingMutex{
		buf: make([]any, capacity),
		cap: capacity,
	}

	r.notEmpty = sync.NewCond(&r.mu)
	r.notFull = sync.NewCond(&r.mu)
	return r
}

func (r *RingMutex) Push(item any) {
	r.mu.Lock()
	defer r.mu.Unlock()

	for r.len == r.cap {
		r.notFull.Wait()
	}

	r.buf[r.tail] = item
	r.tail = (r.tail + 1) % r.cap
	r.len++

	r.notEmpty.Signal()
}

func (r *RingMutex) Pop() any {
	r.mu.Lock()
	defer r.mu.Unlock()

	for r.len == 0 {
		r.notEmpty.Wait()
	}

	item := r.buf[r.head]
	r.buf[r.head] = nil
	r.head = (r.head + 1) % r.cap
	r.len--

	r.notFull.Signal()
	return item
}

func (r *RingMutex) TryPush(item any) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.len == r.cap {
		return false
	}

	r.buf[r.tail] = item
	r.tail = (r.tail + 1) % r.cap
	r.len++
	r.notEmpty.Signal()
	return true
}

func (r *RingMutex) TryPop() (any, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.len == 0 {
		return nil, false
	}

	item := r.buf[r.head]
	r.buf[r.head] = nil
	r.head = (r.head + 1) % r.cap
	r.len--
	r.notFull.Signal()
	return item, true
}

func (r *RingMutex) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.len
}

func (r *RingMutex) Cap() int {
	return r.cap
}
