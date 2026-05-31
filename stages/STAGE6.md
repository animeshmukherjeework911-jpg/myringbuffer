# Stage 6 — Apply It: Ring Buffer Inside mykvstore

Every stage so far has been a data structure in isolation. This stage
wires the ring buffer into `mykvstore` as a real connection queue — the
place where accepted TCP connections wait before a worker goroutine picks
them up. This is how production servers work: accept connections fast,
dispatch to a bounded worker pool. You will replace the unbounded
goroutine-per-connection model with a bounded pool backed by a ring buffer,
add metrics, and measure the difference under load.

---

## Sub-step A — The problem with goroutine-per-connection

`mykvstore` currently does:

```go
for {
    conn, _ := ln.Accept()
    go handleConn(conn, s)  // new goroutine for every connection
}
```

This works for development. Under production load it has two problems:

1. **Unbounded goroutine count.** 100,000 connections = 100,000 goroutines.
   Each goroutine has a minimum 8KB stack. At 100K connections that is 800MB
   of stack memory before any application data.

2. **No backpressure.** The server accepts connections faster than it can
   handle them. The goroutine scheduler becomes the bottleneck. Under extreme
   load, `Accept()` loops faster than handlers finish, building a queue
   of goroutines that never runs.

The fix: a **bounded worker pool** backed by a ring buffer.

```
Accept loop ──→ [RingMPMC, cap=N] ──→ [Worker 1]
                                   ──→ [Worker 2]
                                   ──→ [Worker 3]
                                   ──→ [Worker 4]
```

The ring buffer is the backpressure point: when all workers are busy and the
ring is full, `Accept()` either blocks (controlled pressure) or drops the
connection with a "server busy" response (explicit rejection). Both are better
than silently accepting work you cannot process.

### How many workers?

For CPU-bound work: `runtime.NumCPU()` workers.
For I/O-bound work (network, disk): `runtime.NumCPU() * 4` to `* 16`.
Redis connections are I/O-bound: most time is spent waiting for the client
to send a command, not executing it. Use `NumCPU * 4` as a starting point
and tune with benchmarks.

---

## Sub-step B — Add the worker pool to mykvstore

In `mykvstore/main.go`, replace the goroutine-per-connection loop with:

```go
package main

import (
	"bufio"
	"flag"
	"fmt"
	"log"
	"net"
	"runtime"
	"time"

	"mykvstore/internal/handler"
	"mykvstore/internal/resp"
	"mykvstore/internal/store"
	ring "myringbuffer/src" // import the ring buffer package
)

const (
	ringCapacity = 1024                     // max queued connections
	workerCount  = runtime.NumCPU * 4      // I/O-bound: more workers than cores
)

func main() {
	port := flag.String("port", "6379", "TCP port to listen on")
	workers := flag.Int("workers", runtime.NumCPU()*4, "number of worker goroutines")
	flag.Parse()

	s := store.NewStore()
	connRing := ring.NewRingMPMC(ringCapacity)

	// Start worker pool
	for i := 0; i < *workers; i++ {
		go func() {
			for {
				conn := connRing.Pop().(net.Conn)
				handleConn(conn, s)
			}
		}()
	}

	// Background expiry eviction
	go func() {
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for range ticker.C {
			s.EvictExpired()
		}
	}()

	addr := ":" + *port
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatalf("failed to bind: %v", err)
	}
	defer ln.Close()
	fmt.Printf("mykvstore listening on %s (%d workers, ring cap %d)\n",
		addr, *workers, ringCapacity)

	// Accept loop — push connections into the ring
	for {
		conn, err := ln.Accept()
		if err != nil {
			log.Printf("accept error: %v", err)
			continue
		}

		// Non-blocking push: if the ring is full, reject immediately
		// rather than blocking the Accept loop.
		if !connRing.TryPush(conn) {
			// Ring is full — server is overloaded. Send an error and close.
			conn.Write([]byte("-ERR server overloaded, try again\r\n"))
			conn.Close()
			log.Printf("connection rejected: ring full (%d/%d)",
				connRing.Len(), ringCapacity)
		}
	}
}

func handleConn(conn net.Conn, s *store.Store) {
	defer conn.Close()
	r := bufio.NewReader(conn)
	for {
		parts, err := resp.ReadCommand(r)
		if err != nil {
			return
		}
		if len(parts) == 0 {
			continue
		}
		conn.Write([]byte(handler.Dispatch(parts, s)))
	}
}
```

**Note on the import path:** `mykvstore` and `myringbuffer` are separate Go modules.
To use the ring buffer in mykvstore, either:

Option A — Go workspace (recommended):
```bash
cd ~/personal
go work init ./mykvstore ./myringbuffer
```

Then in `mykvstore/go.mod` add:
```
require myringbuffer v0.0.0
```
The workspace `replace` directive handles the local path automatically.

Option B — Copy the source:
```bash
cp ~/personal/myringbuffer/src/ring_mpmc.go ~/personal/mykvstore/internal/ringbuf/
```
Change the package name to `ringbuf` and use it directly.

---

## Sub-step C — Measure the difference

Install `redis-benchmark` (comes with Redis):
```bash
sudo apt-get install redis-tools
```

**Baseline (goroutine-per-connection, original main.go):**
```bash
go run . &
redis-benchmark -p 6379 -n 100000 -c 50 -q
```

Record the `SET` and `GET` requests/second.

**With worker pool:**
```bash
go run . -workers=16 &
redis-benchmark -p 6379 -n 100000 -c 50 -q
```

Record again. You should see:
- Similar or slightly better throughput under moderate load
- Much lower tail latency under high concurrency (`-c 200`)
- Rejected connections logged when `-c` exceeds the ring capacity rate

The difference becomes dramatic at extreme concurrency:
```bash
redis-benchmark -p 6379 -n 500000 -c 500 -q
```

With goroutine-per-connection: the server may become unresponsive as the
scheduler tries to manage 500 goroutines all blocked on network I/O.
With the worker pool: exactly 16 goroutines are active; the ring absorbs
the burst; rejections are explicit and logged.

---

## Sub-step D — Add ring buffer metrics to the server

Add a `/debug/ring` HTTP endpoint that reports ring occupancy:

```go
import (
    "encoding/json"
    "net/http"
)

// In main(), start a debug HTTP server on a separate port
go func() {
    http.HandleFunc("/debug/ring", func(w http.ResponseWriter, r *http.Request) {
        json.NewEncoder(w).Encode(map[string]int{
            "len": connRing.Len(),
            "cap": connRing.Cap(),
        })
    })
    log.Fatal(http.ListenAndServe(":6380", nil))
}()
```

While a benchmark is running:
```bash
watch -n 0.5 'curl -s http://localhost:6380/debug/ring'
```

You will see `len` fluctuate under load — this is the ring buffer absorbing
connection bursts. When `len` approaches `cap` consistently, the worker count
is too low or the handlers are too slow.

---

## What you learned in this stage

| Concept | Where used |
|---|---|
| Bounded worker pool | `connRing.Pop()` in fixed goroutines — bounded memory and CPU |
| Explicit rejection | `TryPush` returns false → send ERR and close — better than silently failing |
| Accept loop as the fast path | Accept → push is nanoseconds; handling is milliseconds |
| Ring occupancy as a metric | `Len()/Cap()` tells you how close to overload you are |
| Go workspace for multi-module | `go work init` connects mykvstore + myringbuffer |
| I/O-bound worker sizing | `NumCPU * 4` for network handlers — threads spend most time waiting |

---

## Full project checklist

- [ ] All 6 stages compile and pass tests with `go test -race`
- [ ] Stage 1 mutex ring: all 7 tests pass including blocking behavior tests
- [ ] Stage 2 SPSC ring: race detector passes at N=100,000
- [ ] Stage 3 MPMC ring: `TestMPMC_NoItemLost` passes at N=50,000
- [ ] Stage 4 pipeline: `TestPipeline_AllItemsProcessed` at N=10,000
- [ ] Stage 5 benchmarks: `allocs/op == 0` for all implementations
- [ ] Stage 6 integration: mykvstore runs with worker pool and logs rejections
- [ ] You have recorded your Stage 5 benchmark numbers
- [ ] You can explain the full progression: mutex → SPSC atomic → MPMC CAS → pipeline → integration
- [ ] You can explain, without notes, why `for isFull() { cond.Wait() }` not `if`
- [ ] You can explain false sharing and how padding fixes it
- [ ] You can explain the monotonic counter pattern and why it avoids ABA
- [ ] You can explain why lock-free is not always faster than mutex
- [ ] You can explain the connection pool rejection strategy and when to use it

---

## What this project teaches about concurrency

Working through all 6 stages gives you the following mental models, in order:

1. **Mutex + condvar** is the foundation. Correct, debuggable, composable.
   Learn this first. Use this by default.

2. **Memory ordering** is the cost of removing the mutex. You must reason
   about when writes become visible to other cores. Atomics enforce ordering
   at the hardware level.

3. **False sharing** is the hidden cost of "fast" lock-free code. Two unrelated
   variables on the same cache line fight for ownership across cores.

4. **CAS loops** are the building block of lock-free algorithms. They are
   faster than mutexes under low contention, slower under high contention.

5. **Backpressure** is what makes a concurrent system stable. Without it,
   a fast producer overwhelms a slow consumer silently.

6. **Measurement** is the only way to know which approach is correct for your
   workload. The benchmarks in Stage 5 are the point — not the numbers
   themselves, but the habit of measuring before claiming "this is faster."

These six lessons transfer directly to every concurrent system you will ever
build: `mykvstore`'s store mutex, `mymq`'s log append lock, `mycache`'s
eviction lock, Go channels (which are ring buffers), io_uring's submission
queue. The data structure changes. The tradeoffs do not.
