# Stage 4 — Backpressure, Closing, and the Producer-Consumer Pipeline

Stages 1-3 built the ring buffer as an isolated data structure. This stage
builds what you actually use it for: a **pipeline**. Multiple stages connected
by ring buffers, with a way to signal "no more items will come" (close), and
a way for a slow consumer to signal a fast producer to slow down (backpressure).
These are the two missing pieces that turn a data structure into an infrastructure
primitive.

---

## Sub-step A — New concepts

### Why ring buffers need a close mechanism

A channel in Go can be closed. A goroutine ranging over a closed channel drains
it and exits. A raw ring buffer has no such mechanism — a consumer `Pop()`-ing
spins forever if the producer stops pushing without telling anyone. This is a
goroutine leak.

The correct close mechanism for a ring buffer:
1. Producer marks the ring as "done" (an atomic bool)
2. Consumer checks the done flag when the buffer is empty
3. If empty AND done → return, the pipeline is finished

The ordering matters: check empty *before* checking done would cause a race
where the consumer exits before reading the last items the producer pushed.

### Backpressure — slowing the fast side down

A fast producer filling a slow consumer's ring buffer has two options:
1. **Drop**: discard the item (lossy — use for telemetry, never for work queues)
2. **Block**: wait for the consumer to catch up (backpressure)
3. **Spill**: write overflow to a slower store (disk, database)

A ring buffer that blocks the producer when full is **backpressure by design**.
The producer naturally slows to match the consumer's processing rate. This is
the correct behavior for work queues. The mutex ring (Stage 1) does this. The
lock-free rings (Stage 2-3) spin instead, which achieves the same result with
less latency but more CPU.

### Pipeline stages — connecting rings

```
 Source ──→ [Ring A, cap=64] ──→ Worker ──→ [Ring B, cap=64] ──→ Sink
```

Each arrow is a ring buffer. Each box is a goroutine. The pipeline is:
- Bounded: each ring limits how far ahead a fast stage can get
- Concurrent: all stages run simultaneously
- Backpressured: a slow sink stalls the worker which stalls the source
- Composable: add stages by inserting rings and goroutines

This is the architecture of every streaming data pipeline you have used —
Kafka, Flink, Go channels (channels are bounded ring buffers with a nicer API).

---

## Sub-step B — Implement `src/ring_pipeline.go`

```go
package src

import (
	"runtime"
	"sync/atomic"
)

// ClosableRing wraps RingMPMC with a close mechanism.
// Safe for multiple producers and consumers.
type ClosableRing struct {
	ring   *RingMPMC
	closed atomic.Bool
	// sentinel is a unique value pushed on close to wake blocked consumers.
	// We use a package-level pointer so it is distinct from any user value.
}

// sentinel is a unique value that signals "ring is closed".
// We use a pointer to a private zero-size struct — it is never equal to
// any value a user could push.
var sentinel = &struct{}{}

// NewClosableRing wraps a new MPMC ring with the given capacity.
// capacity must be a power of two.
func NewClosableRing(capacity int) *ClosableRing {
	return &ClosableRing{ring: NewRingMPMC(capacity)}
}

// Push adds item to the ring. Returns false if the ring is closed.
// Spins if full.
func (c *ClosableRing) Push(item any) bool {
	if c.closed.Load() {
		return false
	}
	c.ring.Push(item)
	return true
}

// Close signals that no more items will be pushed.
// It pushes one sentinel per expected consumer to unblock Pop() calls.
// consumers must match the number of goroutines calling Pop().
func (c *ClosableRing) Close(consumers int) {
	c.closed.Store(true)
	// Wake each consumer goroutine by pushing a sentinel.
	// Each consumer pops one sentinel and then sees the closed flag.
	for i := 0; i < consumers; i++ {
		c.ring.Push(sentinel)
	}
}

// Pop removes an item. Returns (item, true) for real items.
// Returns (nil, false) when the ring is closed and drained.
func (c *ClosableRing) Pop() (any, bool) {
	for {
		item := c.ring.Pop()
		if item == sentinel {
			// Closed signal received. Re-push for other consumers, then return.
			// (Each consumer pops one sentinel; we already accounted for this in Close.)
			return nil, false
		}
		return item, true
	}
}

// Pipeline connects a source function to a sink function through a ring buffer.
// source pushes items via a provided push function.
// sink receives items and returns false to stop.
// workers controls how many sink goroutines run concurrently.
type Pipeline struct {
	ring    *ClosableRing
	workers int
}

// NewPipeline creates a pipeline with the given ring capacity and worker count.
func NewPipeline(capacity, workers int) *Pipeline {
	return &Pipeline{
		ring:    NewClosableRing(capacity),
		workers: workers,
	}
}

// Run starts the pipeline. source runs in one goroutine, workers run concurrently.
// Blocks until source finishes and all items are consumed.
func (p *Pipeline) Run(
	source func(push func(item any)),
	sink func(item any),
) {
	// Start source goroutine
	sourceDone := make(chan struct{})
	go func() {
		source(func(item any) {
			p.ring.Push(item)
		})
		p.ring.Close(p.workers)
		close(sourceDone)
	}()

	// Start worker goroutines
	workerDone := make(chan struct{}, p.workers)
	for i := 0; i < p.workers; i++ {
		go func() {
			for {
				item, ok := p.ring.Pop()
				if !ok {
					workerDone <- struct{}{}
					return
				}
				sink(item)
			}
		}()
	}

	// Wait for all workers
	for i := 0; i < p.workers; i++ {
		<-workerDone
	}
	<-sourceDone
}

// BackpressureMetrics tracks how often the producer had to spin waiting for space.
type BackpressureMetrics struct {
	Pushes     atomic.Int64
	SpinCycles atomic.Int64
}

// PushWithMetrics wraps a ring push, counting spin cycles.
func PushWithMetrics(r *RingMPMC, item any, m *BackpressureMetrics) {
	m.Pushes.Add(1)
	for {
		if r.TryPush(item) {
			return
		}
		m.SpinCycles.Add(1)
		runtime.Gosched()
	}
}
```

---

## Sub-step C — Smoke test (a real pipeline)

Create `src/smoke_pipeline.go`:

```go
//go:build ignore

package main

import (
	"fmt"
	"strings"
	"sync/atomic"

	"myringbuffer/src"
)

func main() {
	p := src.NewPipeline(64, 4)

	var processed atomic.Int64

	p.Run(
		// Source: push 1000 strings
		func(push func(any)) {
			for i := 0; i < 1000; i++ {
				push(fmt.Sprintf("message-%04d", i))
			}
		},
		// Sink: count and validate each message
		func(item any) {
			msg := item.(string)
			if !strings.HasPrefix(msg, "message-") {
				panic("unexpected item: " + msg)
			}
			processed.Add(1)
		},
	)

	fmt.Printf("processed %d items across 4 workers\n", processed.Load())
}
```

Run:
```bash
go run src/smoke_pipeline.go
# processed 1000 items across 4 workers
```

---

## Sub-step D — Tests (`tests/ring_pipeline_test.go`)

```go
package tests

import (
	"sync/atomic"
	"testing"

	"myringbuffer/src"
)

func TestClosableRing_DrainsThenCloses(t *testing.T) {
	r := src.NewClosableRing(8)
	r.Push(1)
	r.Push(2)
	r.Push(3)
	r.Close(1)

	results := []any{}
	for {
		item, ok := r.Pop()
		if !ok {
			break
		}
		results = append(results, item)
	}

	if len(results) != 3 {
		t.Fatalf("want 3 items drained before close, got %d", len(results))
	}
}

func TestClosableRing_PushAfterCloseReturnsFalse(t *testing.T) {
	r := src.NewClosableRing(8)
	r.Close(0)
	if r.Push("late") {
		t.Fatal("push after close should return false")
	}
}

func TestPipeline_AllItemsProcessed(t *testing.T) {
	const N = 10_000
	p := src.NewPipeline(128, 4)

	var count atomic.Int64

	p.Run(
		func(push func(any)) {
			for i := 0; i < N; i++ {
				push(i)
			}
		},
		func(item any) {
			count.Add(1)
		},
	)

	if count.Load() != N {
		t.Fatalf("want %d processed, got %d", N, count.Load())
	}
}

func TestPipeline_SingleWorker_PreservesOrder(t *testing.T) {
	// With 1 worker, items must arrive in push order
	const N = 1_000
	p := src.NewPipeline(64, 1)

	results := make([]int, 0, N)

	p.Run(
		func(push func(any)) {
			for i := 0; i < N; i++ {
				push(i)
			}
		},
		func(item any) {
			results = append(results, item.(int))
		},
	)

	for i, v := range results {
		if v != i {
			t.Fatalf("order violated at position %d: got %d", i, v)
		}
	}
}

func TestBackpressureMetrics(t *testing.T) {
	r := src.NewRingMPMC(4)
	m := &src.BackpressureMetrics{}

	// Fill the ring
	for i := 0; i < 4; i++ {
		src.PushWithMetrics(r, i, m)
	}

	// Drain one slot so the next push can succeed after spinning
	r.Pop()
	src.PushWithMetrics(r, 99, m)

	if m.Pushes.Load() != 5 {
		t.Fatalf("want 5 pushes recorded, got %d", m.Pushes.Load())
	}
	// At least one spin cycle must have occurred (the 5th push had to wait)
	if m.SpinCycles.Load() == 0 {
		t.Fatal("expected at least one spin cycle for the 5th push into a full ring")
	}
}
```

---

## What you learned in this stage

| Concept | Where used |
|---|---|
| Sentinel value for close | Package-level `*struct{}` pointer — unique, never collides with user data |
| Close = drain then signal | Items first, sentinel last — no item lost |
| Backpressure by blocking | Producer spins on full ring — naturally matches consumer speed |
| Pipeline composition | Source → Ring → Workers — each ring is a bounded buffer between stages |
| `BackpressureMetrics` | Count spin cycles — observable pressure from producer to consumer |
| Worker fan-out | N workers pop from one ring — throughput scales with worker count |

---

## Checklist before Stage 5

- [ ] `go test ./tests/ -run TestClosable -v -race` passes
- [ ] `go test ./tests/ -run TestPipeline -v -race` passes
- [ ] `TestPipeline_AllItemsProcessed` with N=10,000 never loses an item
- [ ] `TestClosableRing_DrainsThenCloses` confirms items arrive before close signal
- [ ] You can explain the sentinel pattern without looking at the code
- [ ] You can explain what backpressure means for a pipeline with a slow sink
- [ ] You can explain why `Close(consumers int)` takes a count parameter
