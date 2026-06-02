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
