# Stage 1 — Blocking Ring Buffer with a Mutex

A ring buffer (also called a circular buffer) is a fixed-size queue where the
write position wraps around to the beginning when it reaches the end of the
backing array. This stage builds the simplest correct version: one mutex, one
condition variable, full blocking on both push and pop. No atomics, no lock-free
tricks. Just correct. You cannot build the advanced versions without understanding
this one deeply.

---

## Sub-step A — New concepts

### What makes a ring buffer different from a slice-backed queue

A slice-backed queue (`append` on push, re-slice on pop) allocates new memory
on every push and leaves garbage behind on every pop. A ring buffer allocates
once and reuses the same memory forever by tracking two indices:

```
capacity = 8
buf = [_, _, _, _, _, _, _, _]
       0  1  2  3  4  5  6  7

After Push(A), Push(B), Push(C):
buf = [A, B, C, _, _, _, _, _]
       ^head=0      ^tail=3
len=3

After Pop() → A:
buf = [_, B, C, _, _, _, _, _]
          ^head=1 ^tail=3
len=2

After Push(D)..Push(H), Push(I) wraps:
buf = [I, B, C, D, E, F, G, H]
       ^tail=1
       ^head=1
len=8  (full)
```

`tail` is where the next item goes. `head` is where the next item comes from.
`len` (or `tail - head mod capacity`) tells you how many items are live.
When `tail` reaches `capacity`, it wraps to 0. When `head` reaches `capacity`,
it wraps to 0. The array never moves — only the indices move.

### Why this structure matters in production

Ring buffers are the data structure at the heart of:
- Disruptor (LMAX's ultra-low-latency messaging framework)
- io_uring's submission and completion queues
- vLLM's request queue
- Every audio/video streaming buffer you have ever used
- Linux kernel's `kfifo`

They matter because they allocate once, are cache-friendly (contiguous memory),
and with the right implementation, require zero locks between one producer and
one consumer (Stage 3-5).

### The blocking contract

This stage implements **blocking push and pop**:
- `Push(item)` blocks if the buffer is full, until space is available
- `Pop()` blocks if the buffer is empty, until an item is available

This is the standard producer-consumer pattern. The mechanism for blocking
without busy-waiting is a **condition variable**: a thread can sleep on a
condition variable and be woken up exactly when the condition it needs becomes
true.

### Condition variables — the mental model

```
// Producer side
mu.Lock()
for isFull() {          // always loop, not if — spurious wakeups exist
    notFull.Wait(&mu)   // atomically: unlock mu, sleep, re-lock mu on wake
}
doPush()
notEmpty.Signal()       // wake one sleeping consumer
mu.Unlock()

// Consumer side
mu.Lock()
for isEmpty() {
    notEmpty.Wait(&mu)
}
doPop()
notFull.Signal()        // wake one sleeping producer
mu.Unlock()
```

`Wait` must be called inside a loop because of **spurious wakeups** — the OS
can wake a goroutine even when the condition is still false. The loop re-checks
the condition and goes back to sleep if needed.

---

## Sub-step B — Project layout

```
myringbuffer/
  src/
    ring_mutex.go     # Stage 1: mutex + condvar implementation
  tests/
    ring_mutex_test.go
  stages/
    STAGE1.md … STAGE6.md
  go.mod
```

```bash
cd ~/personal/myringbuffer
go mod init myringbuffer
```

---

## Sub-step C — Implement `src/ring_mutex.go`

```go
package src

import "sync"

// RingMutex is a fixed-capacity blocking FIFO queue backed by a ring buffer.
// It is safe for concurrent use by multiple producers and consumers.
//
// Push blocks when full. Pop blocks when empty.
// Both operations are fair in that waiting goroutines are woken in FIFO order
// (sync.Cond does not guarantee strict FIFO, but it is fair in practice).
type RingMutex struct {
	mu       sync.Mutex
	notEmpty *sync.Cond // signalled when an item is pushed
	notFull  *sync.Cond // signalled when an item is popped

	buf  []any // backing array, allocated once, never resized
	head int   // index of the next item to pop
	tail int   // index of the next slot to push into
	len  int   // number of items currently in the buffer
	cap  int   // maximum number of items (len(buf))
}

// NewRingMutex allocates a ring buffer with the given capacity.
// capacity must be > 0.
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

// Push adds item to the buffer. Blocks until space is available.
func (r *RingMutex) Push(item any) {
	r.mu.Lock()
	defer r.mu.Unlock()

	// Wait until there is space. Loop because of spurious wakeups.
	for r.len == r.cap {
		r.notFull.Wait()
	}

	r.buf[r.tail] = item
	r.tail = (r.tail + 1) % r.cap // wrap around
	r.len++

	// Wake one sleeping consumer. Signal (not Broadcast) because only
	// one consumer can make progress — waking all would cause a thundering herd.
	r.notEmpty.Signal()
}

// Pop removes and returns the oldest item. Blocks until an item is available.
func (r *RingMutex) Pop() any {
	r.mu.Lock()
	defer r.mu.Unlock()

	for r.len == 0 {
		r.notEmpty.Wait()
	}

	item := r.buf[r.head]
	r.buf[r.head] = nil // clear the slot to avoid holding references (GC friendliness)
	r.head = (r.head + 1) % r.cap
	r.len--

	r.notFull.Signal()
	return item
}

// TryPush adds item without blocking. Returns true on success, false if full.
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

// TryPop removes an item without blocking. Returns (item, true) if available,
// (nil, false) if empty.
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

// Len returns the current number of items. Snapshot only — may change immediately.
func (r *RingMutex) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.len
}

// Cap returns the fixed capacity of the buffer.
func (r *RingMutex) Cap() int {
	return r.cap // immutable after construction — no lock needed
}
```

---

## Sub-step D — Line-by-line explanation of the tricky parts

**`r.tail = (r.tail + 1) % r.cap`**
The modulo wraps the index. When `tail` reaches `cap`, `cap % cap == 0`, so
it goes back to index 0. This is the ring.

**`r.buf[r.head] = nil`**
Clearing the slot prevents the ring buffer from holding a reference to an object
the caller considers "consumed". Without this, a large object pushed and then
popped would still be reachable from `buf` until overwritten by a future push,
preventing the GC from collecting it. This is a real production bug.

**`r.notEmpty.Signal()` not `Broadcast()`**
`Signal` wakes exactly one waiter. `Broadcast` wakes all waiters, each of which
then re-acquires the lock, checks the condition, and all but one go back to
sleep. This "thundering herd" wastes CPU. Use `Signal` when only one goroutine
can make progress. Use `Broadcast` when all waiters might be able to make
progress (rare — closing a channel is a good example).

**Why `for r.len == r.cap` not `if r.len == r.cap`**
A spurious wakeup is when the OS wakes a sleeping goroutine for no reason the
application asked for. POSIX `pthread_cond_wait` explicitly allows this. Go's
`sync.Cond.Wait` inherits this. If you use `if`, a spurious wakeup causes a
push into a full buffer — silent data corruption. The `for` loop re-checks and
goes back to sleep safely.

---

## Sub-step E — Tests (`tests/ring_mutex_test.go`)

```go
package tests

import (
	"sync"
	"testing"
	"time"

	"myringbuffer/src"
)

func TestPushPop_Sequential(t *testing.T) {
	r := src.NewRingMutex(4)
	r.Push(1)
	r.Push(2)
	r.Push(3)

	if got := r.Pop(); got != 1 {
		t.Fatalf("want 1, got %v", got)
	}
	if got := r.Pop(); got != 2 {
		t.Fatalf("want 2, got %v", got)
	}
	if r.Len() != 1 {
		t.Fatalf("want len=1, got %d", r.Len())
	}
}

func TestWrapAround(t *testing.T) {
	r := src.NewRingMutex(3)
	r.Push("a")
	r.Push("b")
	r.Push("c") // full

	r.Pop() // "a" — head moves to 1
	r.Push("d") // tail wraps to 0

	want := []any{"b", "c", "d"}
	for _, w := range want {
		if got := r.Pop(); got != w {
			t.Fatalf("want %v, got %v", w, got)
		}
	}
}

func TestTryPush_Full(t *testing.T) {
	r := src.NewRingMutex(2)
	if !r.TryPush("x") {
		t.Fatal("first push should succeed")
	}
	if !r.TryPush("y") {
		t.Fatal("second push should succeed")
	}
	if r.TryPush("z") {
		t.Fatal("third push into full buffer should fail")
	}
}

func TestTryPop_Empty(t *testing.T) {
	r := src.NewRingMutex(2)
	if _, ok := r.TryPop(); ok {
		t.Fatal("pop from empty buffer should return false")
	}
}

func TestConcurrentProducerConsumer(t *testing.T) {
	const N = 10_000
	r := src.NewRingMutex(64)
	var wg sync.WaitGroup

	// Producer
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < N; i++ {
			r.Push(i)
		}
	}()

	// Consumer — collect results
	results := make([]int, 0, N)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < N; i++ {
			results = append(results, r.Pop().(int))
		}
	}()

	wg.Wait()

	if len(results) != N {
		t.Fatalf("want %d results, got %d", N, len(results))
	}
	// Verify FIFO order
	for i, v := range results {
		if v != i {
			t.Fatalf("FIFO violated: position %d has value %d", i, v)
		}
	}
}

func TestPush_BlocksUntilSpace(t *testing.T) {
	r := src.NewRingMutex(1)
	r.Push("first") // fills the buffer

	done := make(chan struct{})
	go func() {
		r.Push("second") // must block until "first" is popped
		close(done)
	}()

	// Give the goroutine time to block
	time.Sleep(20 * time.Millisecond)

	select {
	case <-done:
		t.Fatal("Push returned before Pop was called — it did not block")
	default:
	}

	r.Pop() // unblocks the goroutine

	select {
	case <-done:
		// correct — Push unblocked after Pop
	case <-time.After(time.Second):
		t.Fatal("Push did not unblock within 1 second after Pop")
	}
}

func TestPop_BlocksUntilItem(t *testing.T) {
	r := src.NewRingMutex(4)

	done := make(chan any)
	go func() {
		item := r.Pop() // must block until Push is called
		done <- item
	}()

	time.Sleep(20 * time.Millisecond)

	r.Push("hello")

	select {
	case item := <-done:
		if item != "hello" {
			t.Fatalf("want hello, got %v", item)
		}
	case <-time.After(time.Second):
		t.Fatal("Pop did not unblock within 1 second after Push")
	}
}
```

Run:
```bash
go test ./tests/ -v -race
```

The `-race` flag is mandatory. Run it every time. If the race detector fires,
fix the race before moving on.

---

## What you learned in this stage

| Concept | Where used |
|---|---|
| Ring buffer index arithmetic | `(tail + 1) % cap` wraps the index |
| `sync.Cond` with a loop | `for r.len == r.cap { r.notFull.Wait() }` — spurious wakeup safety |
| `Signal` vs `Broadcast` | Signal wakes one; Broadcast wakes all. Use Signal here. |
| Thundering herd | What Broadcast causes when only one goroutine can proceed |
| Spurious wakeup | Why the condition check must be in a `for` loop, not `if` |
| GC-friendly nil-clearing | `r.buf[r.head] = nil` prevents reference retention after pop |
| `-race` flag | Mandatory for every concurrent test in this project |

---

## Checklist before Stage 2

- [ ] `go test ./tests/ -v -race` passes all 7 tests with no race conditions
- [ ] `TestWrapAround` passes — proves the modulo wrap is correct
- [ ] `TestPush_BlocksUntilSpace` passes — proves blocking is real, not polling
- [ ] `TestConcurrentProducerConsumer` with N=10,000 passes in order — proves FIFO
- [ ] You can explain spurious wakeups without looking at the code
- [ ] You can explain why `Signal` not `Broadcast` in one sentence
- [ ] You can explain why `r.buf[r.head] = nil` matters for the GC
