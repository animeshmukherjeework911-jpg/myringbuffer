# Stage 5 — Benchmarks: Measure Everything, Assume Nothing

Every concurrency decision in this project has been justified by reasoning.
This stage adds numbers. You will benchmark Stage 1 (mutex), Stage 2 (SPSC
atomic), and Stage 3 (MPMC CAS) against each other under controlled conditions,
and discover where each implementation wins and loses. The punchline is always
surprising: the "fast" lock-free version is not always faster.

---

## Sub-step A — New concepts

### How Go benchmarks work

```go
func BenchmarkFoo(b *testing.B) {
    // Setup outside the loop — not counted
    r := src.NewRingMutex(1024)

    b.ResetTimer() // start timing here
    for i := 0; i < b.N; i++ {
        r.Push(i)
        r.Pop()
    }
}
```

`b.N` is determined by the testing framework — it increases until the benchmark
runs for at least 1 second. The result is `ns/op` (nanoseconds per operation).

Key flags:
```bash
go test -bench=. -benchmem -benchtime=5s -count=3 ./tests/
```

- `-bench=.` — run all benchmarks
- `-benchmem` — report allocations per op
- `-benchtime=5s` — run for 5 seconds (more stable numbers)
- `-count=3` — run each benchmark 3 times (check variance)

### What to measure

For a ring buffer, the relevant metrics are:

| Metric | Meaning |
|--------|---------|
| `ns/op` | Latency per operation (push+pop round trip) |
| `allocs/op` | Heap allocations per operation (should be 0) |
| Throughput (items/sec) | Computed as `1e9 / ns_per_op` |

### What affects the numbers

- **Goroutine count**: mutex wins at high contention (many goroutines), atomics
  win at low contention (1-4 goroutines)
- **Ring capacity**: a full ring causes spinning/blocking — use a capacity
  that matches your throughput ratio
- **Item type**: `any` (interface) boxing adds allocations for value types.
  A typed ring buffer (generics) eliminates this.
- **GOMAXPROCS**: controls how many goroutines run in parallel.
  Run benchmarks at GOMAXPROCS=1, 2, and runtime.NumCPU().

### `benchstat` — statistical comparison

```bash
go install golang.org/x/perf/cmd/benchstat@latest
```

```bash
# Run twice, save to files
go test -bench=. -count=10 ./tests/ > before.txt
# (make a change)
go test -bench=. -count=10 ./tests/ > after.txt
benchstat before.txt after.txt
```

`benchstat` computes means, standard deviations, and p-values. It tells you
whether a difference is statistically significant or noise.

---

## Sub-step B — Implement `tests/bench_test.go`

```go
package tests

import (
	"fmt"
	"runtime"
	"sync"
	"testing"

	"myringbuffer/src"
)

const benchCap = 1024

// ── Stage 1: Mutex ──────────────────────────────────────────────────────────

func BenchmarkMutex_Sequential(b *testing.B) {
	r := src.NewRingMutex(benchCap)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r.TryPush(i)
		r.TryPop()
	}
}

func BenchmarkMutex_1P1C(b *testing.B) {
	benchPushPop(b, func() pusher { return src.NewRingMutex(benchCap) },
		func() popper { return src.NewRingMutex(benchCap) })
}

func BenchmarkMutex_4P4C(b *testing.B) {
	r := src.NewRingMutex(benchCap)
	benchMPMCMutex(b, r, 4, 4)
}

// ── Stage 2: SPSC ───────────────────────────────────────────────────────────

func BenchmarkSPSC_Sequential(b *testing.B) {
	r := src.NewRingSPSC(benchCap)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r.Push(i)
		r.Pop()
	}
}

func BenchmarkSPSC_1P1C(b *testing.B) {
	r := src.NewRingSPSC(benchCap)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		// Note: RunParallel runs GOMAXPROCS goroutines — not valid for SPSC.
		// This benchmark uses manual goroutine control below.
		_ = pb
	})
	// Manual 1P1C benchmark
	b.ResetTimer()
	var wg sync.WaitGroup
	items := b.N
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < items; i++ {
			r.PushSpin(i)
		}
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < items; i++ {
			r.PopSpin()
		}
	}()
	wg.Wait()
}

// ── Stage 3: MPMC ───────────────────────────────────────────────────────────

func BenchmarkMPMC_Sequential(b *testing.B) {
	r := src.NewRingMPMC(benchCap)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r.TryPush(i)
		r.TryPop()
	}
}

func BenchmarkMPMC_1P1C(b *testing.B) {
	r := src.NewRingMPMC(benchCap)
	benchMPMC(b, r, 1, 1)
}

func BenchmarkMPMC_2P2C(b *testing.B) {
	r := src.NewRingMPMC(benchCap)
	benchMPMC(b, r, 2, 2)
}

func BenchmarkMPMC_4P4C(b *testing.B) {
	r := src.NewRingMPMC(benchCap)
	benchMPMC(b, r, 4, 4)
}

func BenchmarkMPMC_NPN C(b *testing.B) {
	n := runtime.NumCPU() / 2
	if n < 1 {
		n = 1
	}
	r := src.NewRingMPMC(benchCap)
	b.Logf("GOMAXPROCS=%d, producers=%d, consumers=%d", runtime.GOMAXPROCS(0), n, n)
	benchMPMC(b, r, n, n)
}

// ── Helpers ──────────────────────────────────────────────────────────────────

type pusher interface{ TryPush(any) bool }
type popper interface{ TryPop() (any, bool) }

func benchPushPop(b *testing.B, newP func() pusher, newC func() popper) {
	b.Helper()
}

func benchMPMC(b *testing.B, r *src.RingMPMC, producers, consumers int) {
	b.Helper()
	b.ResetTimer()

	perProd := b.N / producers
	if perProd == 0 {
		perProd = 1
	}
	perCons := b.N / consumers
	if perCons == 0 {
		perCons = 1
	}

	var wg sync.WaitGroup
	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perProd; i++ {
				r.Push(i)
			}
		}()
	}
	for c := 0; c < consumers; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perCons; i++ {
				r.Pop()
			}
		}()
	}
	wg.Wait()
}

func benchMPMCMutex(b *testing.B, r *src.RingMutex, producers, consumers int) {
	b.Helper()
	b.ResetTimer()

	perProd := b.N / producers
	perCons := b.N / consumers
	var wg sync.WaitGroup
	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perProd; i++ {
				r.Push(i)
			}
		}()
	}
	for c := 0; c < consumers; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perCons; i++ {
				r.Pop()
			}
		}()
	}
	wg.Wait()
}

// BenchmarkComparison prints a formatted comparison to the test log.
func BenchmarkComparison(b *testing.B) {
	const items = 100_000
	implementations := []struct {
		name string
		run  func()
	}{
		{
			"Mutex-1P1C", func() {
				r := src.NewRingMutex(benchCap)
				var wg sync.WaitGroup
				wg.Add(2)
				go func() { defer wg.Done()
					for i := 0; i < items; i++ { r.Push(i) } }()
				go func() { defer wg.Done()
					for i := 0; i < items; i++ { r.Pop() } }()
				wg.Wait()
			},
		},
		{
			"SPSC-1P1C", func() {
				r := src.NewRingSPSC(benchCap)
				var wg sync.WaitGroup
				wg.Add(2)
				go func() { defer wg.Done()
					for i := 0; i < items; i++ { r.PushSpin(i) } }()
				go func() { defer wg.Done()
					for i := 0; i < items; i++ { r.PopSpin() } }()
				wg.Wait()
			},
		},
		{
			"MPMC-1P1C", func() {
				r := src.NewRingMPMC(benchCap)
				var wg sync.WaitGroup
				wg.Add(2)
				go func() { defer wg.Done()
					for i := 0; i < items; i++ { r.Push(i) } }()
				go func() { defer wg.Done()
					for i := 0; i < items; i++ { r.Pop() } }()
				wg.Wait()
			},
		},
	}

	for _, impl := range implementations {
		result := testing.Benchmark(func(b *testing.B) {
			b.N = 1
			impl.run()
		})
		b.Logf("%-20s  %6.0f ns/item",
			impl.name,
			float64(result.T.Nanoseconds())/float64(items))
	}
	fmt.Println() // space before next benchmark output
}
```

---

## Sub-step C — How to read the results

Run:
```bash
go test -bench=. -benchmem -benchtime=3s -count=3 ./tests/ 2>&1 | tee bench.txt
```

Expected pattern (numbers will vary by machine):

```
BenchmarkMutex_Sequential-8         ~50 ns/op   0 allocs/op
BenchmarkSPSC_Sequential-8          ~15 ns/op   0 allocs/op
BenchmarkMPMC_Sequential-8          ~20 ns/op   0 allocs/op

BenchmarkMutex_1P1C-8               ~120 ns/op  0 allocs/op
BenchmarkSPSC_1P1C-8                ~40 ns/op   0 allocs/op
BenchmarkMPMC_1P1C-8                ~60 ns/op   0 allocs/op

BenchmarkMPMC_4P4C-8                ~200 ns/op  0 allocs/op
BenchmarkMutex_4P4C-8               ~350 ns/op  0 allocs/op
```

**What to look for:**

1. `allocs/op` should be 0 for all implementations. If it is not, you have
   an unintentional heap allocation in the hot path — find and fix it.

2. Sequential (no goroutines): SPSC wins. No goroutine switching overhead,
   just cache-hot atomic operations.

3. 1P1C: SPSC wins again. One writer, one reader — the optimal case.

4. 4P4C: MPMC wins over Mutex as core count increases. The Mutex serializes
   all 8 goroutines; MPMC lets them proceed concurrently where CAS succeeds
   without collision.

5. On a single-core machine (GOMAXPROCS=1): Mutex often wins because there
   is no true parallelism — spinning in SPSC/MPMC just wastes time that the
   mutex would spend sleeping.

---

## Sub-step D — The insight the numbers teach

Run `BenchmarkMPMC_NPNC` on your machine and record the `ns/op` for
1P1C, 2P2C, 4P4C, and NPNC. Plot them (or list them). You will find that
throughput scales sublinearly with core count — adding a second producer
does not double throughput. The reason is cache coherence overhead: each
CAS that changes `tail` forces every other core's cache line containing
`tail` to be invalidated. This is the fundamental cost of shared-memory
concurrency that no algorithm fully eliminates.

This is the real lesson: lock-free does not mean "faster." It means
"scales better under specific contention patterns." Knowing which pattern
applies to your use case is the engineering judgment.

---

## Checklist before Stage 6

- [ ] `go test -bench=. -benchmem ./tests/` runs all benchmarks without panic
- [ ] `allocs/op` is 0 for all three implementations
- [ ] SPSC is faster than Mutex at 1P1C on your machine — confirm the number
- [ ] MPMC is faster than Mutex at 4P4C on your machine — confirm the number
- [ ] You can explain why `allocs/op > 0` would be a problem in a hot path
- [ ] You can explain why lock-free is not always faster than mutex
- [ ] You have recorded your benchmark numbers in a comment or README
