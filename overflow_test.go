// Copyright (c) 2026, go-filesystems
// SPDX-License-Identifier: BSD-3-Clause

package inflight

import (
	"context"
	"testing"
)

const topInt64 = int64(^uint64(0) >> 1)

func costOf(n int64) int64 { return n }

// A cost near the top of int64 must not wrap the bound: the sum is never
// formed, room is measured by subtraction (the pattern of Budget, #18).
func TestCacheCostNearMaxInt(t *testing.T) {
	t.Run("admission", func(t *testing.T) {
		c := NewCache[int, int64](topInt64, topInt64, costOf)
		c.Put(1, topInt64-1)
		c.Put(2, 5) // used+cost wraps negative if added first
		if c.used < 0 || c.used > c.cap {
			t.Fatalf("used %d outside [0,%d]", c.used, c.cap)
		}
		if _, ok := c.Get(1); ok {
			t.Error("entry 1 kept beside entry 2: the pair exceeds the bound")
		}
		if _, ok := c.Get(2); !ok {
			t.Error("entry 2 refused")
		}
	})
	t.Run("growth", func(t *testing.T) {
		c := NewCache[int, int64](10, topInt64, costOf)
		c.Put(1, 8)
		c.Put(2, 8) // evicts 1, which is remembered
		c.Put(1, topInt64-5)
		if c.cap < c.start || c.cap > c.capMax {
			t.Fatalf("cap %d outside [%d,%d]", c.cap, c.start, c.capMax)
		}
		if c.used < 0 || c.used > c.cap {
			t.Fatalf("used %d outside [0,%d]", c.used, c.cap)
		}
	})
}

// FuzzCacheCost drives Put with arbitrary int64 costs and bounds.
func FuzzCacheCost(f *testing.F) {
	f.Add(int64(10), topInt64, int64(8), int64(8), topInt64-5)
	f.Add(topInt64, topInt64, topInt64-1, int64(5), topInt64)
	f.Add(int64(1), int64(1), int64(-3), int64(0), int64(2))
	f.Fuzz(func(t *testing.T, start, max, a, b, d int64) {
		c := NewCache[int, int64](start, max, costOf)
		for i, cost := range []int64{a, b, d, a, d, b, topInt64, a} {
			c.Put(i%2, cost) // two keys: a put evicts the other, so its key is remembered and comes back as a growth
			if c.used < 0 || c.used > c.cap {
				t.Fatalf("step %d cost %d: used %d outside [0,%d]", i, cost, c.used, c.cap)
			}
			if c.cap < c.start || c.cap > c.capMax {
				t.Fatalf("step %d cost %d: cap %d outside [%d,%d]", i, cost, c.cap, c.start, c.capMax)
			}
		}
	})
}

// FuzzBudget drives Acquire/TryAcquire/TryExtend/Release with arbitrary sizes
// and checks 0 <= used <= total after every step. Acquire runs with a
// cancelled context, so a request that does not fit returns instead of waiting.
func FuzzBudget(f *testing.F) {
	f.Add(int64(100), int64(10), int64(90), int64(1), int64(5))
	f.Add(topInt64, topInt64-1, int64(2), topInt64, int64(-1))
	f.Add(int64(0), int64(0), int64(0), int64(0), int64(0))
	f.Fuzz(func(t *testing.T, total, a, b, c, d int64) {
		bud := NewBudget(total)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		var held int64
		check := func(step string) {
			if in := bud.InUse(); in < 0 || in > bud.Total() || in != held {
				t.Fatalf("%s: in use %d, held %d, total %d", step, in, held, bud.Total())
			}
		}
		for _, n := range []int64{a, b, c, d, a, c} {
			if bud.Acquire(ctx, n) == nil {
				held += n
			}
			check("Acquire")
			if bud.TryAcquire(n) {
				held += n
			}
			check("TryAcquire")
			if bud.TryExtend(n) {
				held += n
			}
			check("TryExtend")
			if held > 0 {
				r := n % held
				if r < 0 {
					r = -r
				}
				bud.Release(r)
				held -= r
				check("Release")
			}
		}
	})
}
