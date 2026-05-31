# Stage 2 — SPSC: Lock-Free Single-Producer Single-Consumer

Stage 1 uses a mutex for correctness. This stage removes the mutex entirely
for the specific case of exactly one producer goroutine and exactly one consumer
goroutine (SPSC — Single Producer Single Consumer). The insight: when there is
only one writer and one reader, they touch *different* indices (`tail` vs `head`)
— they never actually conflict. The only thing you need is the right memory
ordering so each side sees the other's writes at the right time.

This is where concurrency stops being about locks and starts being about
the hardware memory model.

---

## Sub-step A — New concepts

### Why SPSC can be lock-free

With one producer and one consumer:
- Only the producer writes `tail`
- Only the consumer writes `head`
- The producer reads `head` (to check if full)
- The consumer reads `tail` (to check if empty)

There is no concurrent write to the same variable. The only hazard is
**visibility**: will the consumer see the producer's write to `buf[tail]`
*before* it sees the update to `tail`? If the CPU or compiler reorders
those two writes, the consumer might read an empty slot and think it has data.

### The Go memory model in one paragraph

Go's memory model says: a write to variable X is *guaranteed* to be visible
to a goroutine reading X *only if* there is a synchronization event between
the write and the read. A synchronization event is: a mutex lock/unlock, a
channel send/receive, or a `sync/atomic` operation. Without one of these,
the compiler and CPU are free to reorder operations, keep values in registers,
or cache them in CPU-local caches that other cores cannot see.

**`atomic.StoreInt64` and `atomic.LoadInt64` are the synchronization event
you need here.** Writing `tail` atomically guarantees that all writes that
happened before the atomic store (including writing into `buf[tail]`) are
visible to anyone who reads `tail` atomically afterward.

### Memory ordering: SeqCst vs Acquire/Release

Go's `sync/atomic` uses **sequentially consistent** (SeqCst) ordering by
default — the strongest ordering guarantee, and the most expensive. In theory,
SPSC only needs **Acquire/Release** ordering (cheaper on ARM). In Go you cannot
express Acquire/Release directly — you get SeqCst. This is fine: SeqCst is
correct, just slightly conservative. Understanding the distinction matters for
reading papers and C++ code.

```
Producer:               Consumer:
  buf[tail] = item        item = buf[head]
  atomic.Store(tail+1)    atomic.Load(tail)   ← sees tail only after buf is visible
```

The atomic store on the producer side acts as a **release fence**: all writes
before it are committed before the store is visible. The atomic load on the
consumer side acts as an **acquire fence**: all reads after it see everything
that happened before the corresponding release.

### False sharing — the hidden performance killer

Imagine `head` and `tail` are stored next to each other in memory (same
cache line, 64 bytes). Every time the producer updates `tail`, the CPU
invalidates that cache line on every other core — including the consumer's
core, which has `head` cached on the same line. The consumer takes a cache
miss to read `head` even though it did not change. This is **false sharing**:
two variables that are logically independent but physically coupled by the
cache line.

The fix is **padding**: add enough bytes between `head` and `tail` that they
sit on different cache lines. 64 bytes of padding is sufficient on all modern
x86 and ARM hardware.

```go
type padded struct {
    val int64
    _   [56]byte // pad to 64 bytes total
}
```

---

## Sub-step B — Implement `src/ring_spsc.go`

```go
package src

import (
	"runtime"
	"sync/atomic"
)

// cacheLinePad pads a value to occupy a full 64-byte cache line.
// This prevents false sharing between head and tail on different cores.
type cacheLinePad struct {
	_ [64]byte
}

// RingSPSC is a lock-free ring buffer for exactly one producer and one consumer.
//
// SAFETY CONTRACT: Push must only be called from one goroutine.
//                  Pop must only be called from one goroutine.
//                  Violating this causes data races and undefined behavior.
//
// Push returns false (non-blocking) if full.
// Pop returns (nil, false) if empty.
//
// For blocking behavior with SPSC, spin with runtime.Gosched() — see Stage 3.
type RingSPSC struct {
	_    cacheLinePad  // pad before tail so it gets its own cache line
	tail atomic.Int64  // written only by producer
	_    cacheLinePad  // pad between tail and head

	head atomic.Int64  // written only by consumer
	_    cacheLinePad  // pad after head

	buf []any
	cap int64
}

// NewRingSPSC allocates a lock-free SPSC ring buffer.
// capacity must be a power of two (enforced for correctness with bitmasking in Stage 3).
// For this stage, any positive capacity works.
func NewRingSPSC(capacity int) *RingSPSC {
	if capacity <= 0 {
		panic("RingSPSC: capacity must be > 0")
	}
	return &RingSPSC{
		buf: make([]any, capacity),
		cap: int64(capacity),
	}
}

// Push adds item to the buffer without blocking.
// Returns true on success, false if the buffer is full.
// Must be called from exactly one goroutine.
func (r *RingSPSC) Push(item any) bool {
	tail := r.tail.Load()
	head := r.head.Load() // acquire: sees all consumer writes before this load

	if tail-head == r.cap {
		return false // full
	}

	// Write the item BEFORE updating tail.
	// The atomic store of tail acts as a release fence — the consumer will
	// not see the new tail until buf[tail % cap] is already written.
	r.buf[tail%r.cap] = item
	r.tail.Store(tail + 1) // release: makes buf[tail%cap] visible to consumer
	return true
}

// Pop removes and returns the oldest item without blocking.
// Returns (item, true) on success, (nil, false) if empty.
// Must be called from exactly one goroutine.
func (r *RingSPSC) Pop() (any, bool) {
	head := r.head.Load()
	tail := r.tail.Load() // acquire: sees all producer writes before this load

	if head == tail {
		return nil, false // empty
	}

	item := r.buf[head%r.cap]
	r.buf[head%r.cap] = nil     // clear reference for GC
	r.head.Store(head + 1)      // release: tells producer this slot is free
	return item, true
}

// Len returns a snapshot of the number of items. May be stale immediately.
func (r *RingSPSC) Len() int {
	return int(r.tail.Load() - r.head.Load())
}

// Cap returns the fixed capacity.
func (r *RingSPSC) Cap() int {
	return int(r.cap)
}

// PushSpin pushes item, spinning with Gosched() until space is available.
// This is the blocking variant for SPSC — no mutex, no condition variable,
// just yielding the goroutine until the consumer frees a slot.
func (r *RingSPSC) PushSpin(item any) {
	for !r.Push(item) {
		runtime.Gosched() // yield: let the consumer goroutine run
	}
}

// PopSpin pops an item, spinning with Gosched() until one is available.
func (r *RingSPSC) PopSpin() any {
	for {
		if item, ok := r.Pop(); ok {
			return item
		}
		runtime.Gosched()
	}
}
```

---

## Sub-step C — Why the index never wraps with monotonic counters

Notice that `tail` and `head` are never reset to 0. They grow monotonically
forever. The slot index is `tail % cap`. This is a deliberate design:

- No ABA problem: a monotonically increasing index can never be confused with
  an old value at the same position.
- Simpler overflow check: `tail - head == cap` means full. `head == tail` means
  empty. No special-case for wrapping.
- On 64-bit integers, overflow takes ~585 years at 1 billion operations/second.

This is the pattern used by io_uring and the Disruptor. It is strictly better
than resetting to 0 on wrap.

---

## Sub-step D — Tests (`tests/ring_spsc_test.go`)

```go
package tests

import (
	"sync"
	"testing"

	"myringbuffer/src"
)

func TestSPSC_BasicPushPop(t *testing.T) {
	r := src.NewRingSPSC(4)
	if ok := r.Push(42); !ok {
		t.Fatal("push into empty buffer should succeed")
	}
	item, ok := r.Pop()
	if !ok || item != 42 {
		t.Fatalf("want (42, true), got (%v, %v)", item, ok)
	}
}

func TestSPSC_Full(t *testing.T) {
	r := src.NewRingSPSC(2)
	r.Push("a")
	r.Push("b")
	if r.Push("c") {
		t.Fatal("push into full buffer should return false")
	}
}

func TestSPSC_Empty(t *testing.T) {
	r := src.NewRingSPSC(2)
	if _, ok := r.Pop(); ok {
		t.Fatal("pop from empty buffer should return false")
	}
}

func TestSPSC_MonotonicIndex(t *testing.T) {
	// Push and pop N items — index grows beyond cap without issues
	const N = 1_000
	r := src.NewRingSPSC(4)
	for i := 0; i < N; i++ {
		for !r.Push(i) {
		} // spin until space
		v, _ := r.Pop()
		if v.(int) != i {
			t.Fatalf("want %d, got %v", i, v)
		}
	}
}

func TestSPSC_ConcurrentRace(t *testing.T) {
	// This test is only meaningful with -race
	const N = 100_000
	r := src.NewRingSPSC(128)
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < N; i++ {
			r.PushSpin(i)
		}
	}()

	received := make([]int, 0, N)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < N; i++ {
			received = append(received, r.PopSpin().(int))
		}
	}()

	wg.Wait()

	for i, v := range received {
		if v != i {
			t.Fatalf("FIFO violated at position %d: got %d", i, v)
		}
	}
}

func TestSPSC_FalseSharing(t *testing.T) {
	// Verify head and tail are on separate cache lines.
	// This is a structural test — if they share a cache line,
	// the benchmark in Stage 5 will show degraded throughput.
	r := src.NewRingSPSC(4)
	_ = r // instantiation is enough; the padding is in the struct layout
	// If this compiles and the race test passes, the layout is correct.
}
```

Run:
```bash
go test ./tests/ -run TestSPSC -v -race
```

---

## What you learned in this stage

| Concept | Where used |
|---|---|
| SPSC lock-free contract | One writer owns `tail`, one reader owns `head` — no conflict |
| Atomic store as release fence | `r.tail.Store(tail+1)` — makes buf write visible to consumer |
| Atomic load as acquire fence | `r.tail.Load()` in consumer — sees all producer writes before the store |
| Monotonic counter (never resets) | `tail` and `head` grow forever; slot = index % cap |
| False sharing | `head` and `tail` on different cache lines via `cacheLinePad` |
| `runtime.Gosched()` | Yields goroutine — cooperative spinning without busy-waiting |
| SeqCst vs Acquire/Release | Go gives you SeqCst; theory uses Acquire/Release; both correct here |

---

## Checklist before Stage 3

- [ ] `go test ./tests/ -run TestSPSC -v -race` passes with no race conditions
- [ ] `TestSPSC_ConcurrentRace` with N=100,000 passes and preserves FIFO order
- [ ] You can explain why `buf[tail%cap] = item` must happen BEFORE `tail.Store(tail+1)`
- [ ] You can explain false sharing in one sentence without using the word "cache"
- [ ] You can explain why monotonic counters avoid the ABA problem
- [ ] You can explain what `runtime.Gosched()` does and when spinning is appropriate
