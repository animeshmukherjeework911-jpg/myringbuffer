# Stage 3 — MPMC: Multi-Producer Multi-Consumer with Sequence Numbers

Stage 2 handles one producer and one consumer. Real systems need many
producers and many consumers. The naive fix — add a mutex back — loses
everything Stage 2 gained. The right fix is **sequence numbers per slot**:
each slot in the ring has its own atomic counter that tracks which "lap"
of the ring it belongs to. Producers and consumers race to claim slots
using compare-and-swap. This is the Disruptor pattern, and it is the
basis of vLLM's scheduler queue, the Linux io_uring submission ring,
and every high-performance messaging library worth knowing.

---

## Sub-step A — New concepts

### Why SPSC atomics break with multiple producers

With two producers, both might load the same `tail` value, decide there is
space, and write to the same slot — corrupting each other's data. A mutex
fixes this but serializes all producers. The MPMC pattern fixes it without
a mutex by giving each slot its own sequence number and using
**compare-and-swap** to claim a slot atomically.

### The sequence number pattern

Each slot has a `seq` field (atomic int64). The invariant:

```
seq == index       → slot is empty, ready for producer lap 0, 2, 4...
seq == index + 1   → slot is full, ready for consumer
```

More precisely, for a capacity-N ring:

```
slot i is available for push when:  seq[i] == tail     (producer's current lap)
slot i is available for pop  when:  seq[i] == head + 1  (consumer's current lap)
```

After a producer writes to slot `i`, it sets `seq[i] = i + 1`. After a
consumer reads slot `i`, it sets `seq[i] = i + capacity`. This marks the
slot as ready for the *next* lap of the producer.

### Compare-And-Swap (CAS) — the primitive

```go
atomic.CompareAndSwapInt64(&x, old, new)
// Atomically: if x == old { x = new; return true }
//             else         { return false }
```

CAS is a single hardware instruction (`LOCK CMPXCHG` on x86). It is the
building block of all lock-free algorithms. The pattern:

```go
for {
    old := atomic.LoadInt64(&counter)
    new := old + 1
    if atomic.CompareAndSwapInt64(&counter, old, new) {
        break  // we won the race
    }
    // another goroutine changed counter — retry
}
```

This is called a **CAS loop**. The cost is proportional to contention.
Under low contention (few producers), CAS loops are much faster than mutexes.
Under very high contention (hundreds of producers), a mutex is often faster
because CAS loops spin and burn CPU.

### Power-of-two capacity and bitmask indexing

MPMC rings require capacity to be a power of two. The reason: bitmask
indexing (`index & (cap-1)`) is equivalent to `index % cap` when cap is
a power of two, but is a single AND instruction instead of a division.
Division is 20-40 cycles. AND is 1 cycle. At millions of operations per
second, this matters.

```go
// These are equivalent when cap is a power of two:
slot := index % cap         // slow (division)
slot := index & (cap - 1)  // fast (bitwise AND)
```

---

## Sub-step B — Implement `src/ring_mpmc.go`

```go
package src

import (
	"runtime"
	"sync/atomic"
)

type slot struct {
	seq  atomic.Int64
	item any
}

// RingMPMC is a lock-free ring buffer safe for multiple concurrent producers
// and consumers. It uses per-slot sequence numbers and CAS to claim slots.
//
// Capacity must be a power of two. Push and Pop spin until a slot is available.
type RingMPMC struct {
	_    cacheLinePad
	head atomic.Int64
	_    cacheLinePad
	tail atomic.Int64
	_    cacheLinePad

	buf  []slot
	cap  int64
	mask int64 // cap - 1, for fast modulo via bitwise AND
}

// NewRingMPMC allocates a lock-free MPMC ring buffer.
// capacity must be a power of two and > 0.
func NewRingMPMC(capacity int) *RingMPMC {
	if capacity <= 0 || (capacity&(capacity-1)) != 0 {
		panic("RingMPMC: capacity must be a power of two > 0")
	}
	r := &RingMPMC{
		buf:  make([]slot, capacity),
		cap:  int64(capacity),
		mask: int64(capacity - 1),
	}
	// Initialize each slot's sequence number to its index.
	// This marks all slots as "ready for the producer's first lap".
	for i := range r.buf {
		r.buf[i].seq.Store(int64(i))
	}
	return r
}

// Push adds item to the buffer. Spins until a slot is available.
// Safe to call from multiple goroutines concurrently.
func (r *RingMPMC) Push(item any) {
	for {
		// Step 1: reserve a tail position via CAS
		tail := r.tail.Load()
		slot := &r.buf[tail&r.mask]
		seq := slot.seq.Load()
		diff := seq - tail

		switch {
		case diff == 0:
			// Slot is ready for us. Try to claim it.
			if r.tail.CompareAndSwap(tail, tail+1) {
				// We own this slot. Write item and advance seq to signal consumer.
				slot.item = item
				slot.seq.Store(tail + 1)
				return
			}
			// Another producer claimed it first. Retry.

		case diff < 0:
			// Buffer is full. Yield and retry.
			runtime.Gosched()

		default:
			// Another producer is ahead of us — they moved tail but haven't
			// written seq yet. Retry with the freshly loaded tail.
		}
	}
}

// TryPush adds item without spinning. Returns false if full.
func (r *RingMPMC) TryPush(item any) bool {
	tail := r.tail.Load()
	slot := &r.buf[tail&r.mask]
	seq := slot.seq.Load()
	diff := seq - tail

	if diff != 0 {
		return false // full or contended
	}
	if !r.tail.CompareAndSwap(tail, tail+1) {
		return false // lost the race to another producer
	}
	slot.item = item
	slot.seq.Store(tail + 1)
	return true
}

// Pop removes and returns the oldest item. Spins until an item is available.
// Safe to call from multiple goroutines concurrently.
func (r *RingMPMC) Pop() any {
	for {
		head := r.head.Load()
		slot := &r.buf[head&r.mask]
		seq := slot.seq.Load()
		diff := seq - (head + 1)

		switch {
		case diff == 0:
			// Slot has data ready for us. Try to claim it.
			if r.head.CompareAndSwap(head, head+1) {
				item := slot.item
				slot.item = nil // clear GC reference
				// Advance seq by cap: marks slot as ready for next producer lap
				slot.seq.Store(head + r.cap)
				return item
			}

		case diff < 0:
			// Buffer is empty. Yield and retry.
			runtime.Gosched()

		default:
			// Another consumer is ahead. Retry.
		}
	}
}

// TryPop removes an item without spinning. Returns (nil, false) if empty.
func (r *RingMPMC) TryPop() (any, bool) {
	head := r.head.Load()
	slot := &r.buf[head&r.mask]
	seq := slot.seq.Load()
	diff := seq - (head + 1)

	if diff != 0 {
		return nil, false
	}
	if !r.head.CompareAndSwap(head, head+1) {
		return nil, false
	}
	item := slot.item
	slot.item = nil
	slot.seq.Store(head + r.cap)
	return item, true
}

// Len returns an approximate item count. Not precise under concurrency.
func (r *RingMPMC) Len() int {
	return int(r.tail.Load() - r.head.Load())
}
```

---

## Sub-step C — Walking through one full cycle

Capacity = 4. All seq values start at [0, 1, 2, 3].

**Producer A pushes "hello":**
1. `tail.Load()` → 0
2. `slot[0].seq.Load()` → 0. `diff = 0 - 0 = 0`. Slot is ready.
3. `tail.CAS(0, 1)` → succeeds. Producer A owns slot 0.
4. `slot[0].item = "hello"`
5. `slot[0].seq.Store(1)` → signals consumer: slot 0 has data.

**Consumer B pops:**
1. `head.Load()` → 0
2. `slot[0].seq.Load()` → 1. `diff = 1 - (0+1) = 0`. Data is ready.
3. `head.CAS(0, 1)` → succeeds. Consumer B owns slot 0.
4. `item = slot[0].item` → "hello"
5. `slot[0].seq.Store(0 + 4)` → seq = 4. Marks slot 0 ready for lap 2.

**State after one full cycle of all 4 slots:**
seq values = [4, 5, 6, 7]. These equal `index + capacity`, which equals
the next lap's `tail` value when it reaches those slots. The pattern
self-manages across infinite laps without any reset logic.

---

## Sub-step D — Tests (`tests/ring_mpmc_test.go`)

```go
package tests

import (
	"sync"
	"sync/atomic"
	"testing"

	"myringbuffer/src"
)

func TestMPMC_SingleProducerConsumer(t *testing.T) {
	r := src.NewRingMPMC(4)
	r.Push(1)
	r.Push(2)
	if v := r.Pop(); v != 1 {
		t.Fatalf("want 1, got %v", v)
	}
	if v := r.Pop(); v != 2 {
		t.Fatalf("want 2, got %v", v)
	}
}

func TestMPMC_PowerOfTwoPanic(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic for non-power-of-two capacity")
		}
	}()
	src.NewRingMPMC(3) // not a power of two
}

func TestMPMC_MultiProducerMultiConsumer(t *testing.T) {
	const (
		producers = 4
		consumers = 4
		perProd   = 10_000
		total     = producers * perProd
	)

	r := src.NewRingMPMC(256)

	var produced atomic.Int64
	var consumed atomic.Int64

	var wg sync.WaitGroup

	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perProd; i++ {
				r.Push(i)
				produced.Add(1)
			}
		}()
	}

	results := make(chan int, total)
	for c := 0; c < consumers; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Each consumer pops its share
			for i := 0; i < total/consumers; i++ {
				v := r.Pop()
				consumed.Add(1)
				results <- v.(int)
			}
		}()
	}

	wg.Wait()
	close(results)

	if int(consumed.Load()) != total {
		t.Fatalf("consumed %d, want %d", consumed.Load(), total)
	}
}

func TestMPMC_NoItemLost(t *testing.T) {
	// Every pushed integer must be popped exactly once
	const N = 50_000
	r := src.NewRingMPMC(128)

	var wg sync.WaitGroup
	seen := make([]atomic.Int64, N)

	// 2 producers
	for p := 0; p < 2; p++ {
		start := p * (N / 2)
		end := start + N/2
		wg.Add(1)
		go func(s, e int) {
			defer wg.Done()
			for i := s; i < e; i++ {
				r.Push(i)
			}
		}(start, end)
	}

	// 2 consumers
	var totalPopped atomic.Int64
	for c := 0; c < 2; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				if totalPopped.Load() >= N {
					return
				}
				if v, ok := r.TryPop(); ok {
					seen[v.(int)].Add(1)
					totalPopped.Add(1)
				} else {
					runtime.Gosched()
				}
			}
		}()
	}

	wg.Wait()

	// Every value must appear exactly once
	for i, s := range seen {
		if s.Load() != 1 {
			t.Fatalf("value %d seen %d times (want 1)", i, s.Load())
		}
	}
}
```

Run:
```bash
go test ./tests/ -run TestMPMC -v -race
```

`TestMPMC_NoItemLost` is the definitive correctness test: with 50,000
items across 2 producers and 2 consumers, every item must appear exactly
once. Any bug in the CAS loop or sequence numbers will cause duplicates
or losses, which this test catches.

---

## What you learned in this stage

| Concept | Where used |
|---|---|
| Per-slot sequence numbers | `slot.seq` — tracks which lap owns this slot |
| CAS loop | `tail.CompareAndSwap(tail, tail+1)` — atomic slot reservation |
| Power-of-two + bitmask | `tail & r.mask` replaces `tail % cap` — 1 cycle vs 40 |
| `seq - tail == 0` → ready | The sequence invariant that drives the entire algorithm |
| `seq.Store(head + cap)` | Advances slot to the next producer lap after consumer pops |
| Contention under CAS | High contention → many retries → mutex may outperform |

---

## Checklist before Stage 4

- [ ] `go test ./tests/ -run TestMPMC -v -race` passes all tests with no races
- [ ] `TestMPMC_NoItemLost` passes — no duplicates, no losses across 50,000 items
- [ ] You can trace one Push + one Pop cycle through the sequence numbers on paper
- [ ] You can explain why capacity must be a power of two for bitmask indexing
- [ ] You can explain what `diff < 0` means in the Push loop (buffer full)
- [ ] You can explain why `slot.seq.Store(head + cap)` not `slot.seq.Store(head + 1)`
