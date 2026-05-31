# myringbuffer

A ring buffer built three ways — mutex, lock-free SPSC, lock-free MPMC —
with benchmarks that prove which is faster and when, and a final stage
that wires it into mykvstore as a real bounded connection pool.

## What this teaches

The progression from Stage 1 to Stage 6 is the progression from
"concurrency works" to "concurrency is understood":

| Stage | Implementation | Key concept |
|-------|---------------|-------------|
| 1 | Mutex + condvar | Spurious wakeups, Signal vs Broadcast |
| 2 | SPSC atomic | Memory ordering, false sharing, monotonic counters |
| 3 | MPMC CAS | Compare-and-swap, sequence numbers, power-of-two indexing |
| 4 | Pipeline + close | Backpressure, sentinel pattern, bounded worker fan-out |
| 5 | Benchmarks | `allocs/op`, contention curves, lock-free ≠ faster |
| 6 | mykvstore integration | Bounded connection pool, explicit rejection, debug metrics |

## Production equivalent

| This project | Real system |
|-------------|-------------|
| `RingMutex` | Any mutex-protected queue (Go channels are similar) |
| `RingSPSC` | io_uring SQPOLL, audio device ring buffers |
| `RingMPMC` | LMAX Disruptor, vLLM request queue, Linux `kfifo` |
| Stage 6 | Nginx worker pool, Redis connection handling |

## Build and test

```bash
# All stages, with race detector
go test ./tests/ -v -race

# Benchmarks
go test -bench=. -benchmem -benchtime=3s ./tests/

# Save benchmark results for comparison
go test -bench=. -count=10 ./tests/ > bench.txt
benchstat bench.txt
```

## Stages

```
stages/
  STAGE1.md  — Blocking mutex ring: condvar, spurious wakeups, Signal vs Broadcast
  STAGE2.md  — SPSC lock-free: atomics, memory ordering, false sharing
  STAGE3.md  — MPMC lock-free: CAS loops, sequence numbers, bitmask indexing
  STAGE4.md  — Pipeline: close/drain, backpressure, bounded worker fan-out
  STAGE5.md  — Benchmarks: measure everything, ns/op, allocs/op, contention curves
  STAGE6.md  — Integration: wire into mykvstore as a bounded connection pool
```

## Layout

```
myringbuffer/
  src/
    ring_mutex.go       # Stage 1
    ring_spsc.go        # Stage 2
    ring_mpmc.go        # Stage 3
    ring_pipeline.go    # Stage 4
  tests/
    ring_mutex_test.go
    ring_spsc_test.go
    ring_mpmc_test.go
    ring_pipeline_test.go
    bench_test.go       # Stage 5
  stages/
    STAGE1.md … STAGE6.md
  go.mod
```
