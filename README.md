# inflight

Bounded, optionally ordered concurrent request dispatch shared by the
go-filesystems NFS, SMB and SFTP servers. It carries no protocol knowledge.

```go
pool, _ := inflight.NewPool(256)                       // server-wide cap
conn, _ := pool.NewConn(w, inflight.InOrder, 64)       // per connection
for {
    br.Peek(1)                                          // idle holds nothing
    sl, err := conn.Begin()                             // bounds taken BEFORE the read
    // read the request into sl.In
    conn.Go(sl, inflight.ReadRange(key, off, n), run)   // runs beside others
    // or conn.Barrier(sl, run)                         // runs alone
}
conn.Wait()
```

- **Bounds** (`Pool`, `Conn.Begin`): a per-connection slot and a server-wide
  token are taken before a request is read; a peer that does not read replies
  keeps them, as with OpenSSH sftp-server, knfsd and Samba.
- **Reply order**: `InOrder` (SFTP, whose OpenSSH client refuses to resume on
  reordered replies) or `AnyOrder` (ONC RPC xid, SMB2 MessageId).
- **Batching** (`Conn.SetBatch`, `InOrder` only, off by default): replies ready
  together at the head of the queue leave in one `Write` of at most the given
  bytes (`DefaultBatch` = 256 KiB). Slots are released only after the write, so
  the pool's budget is unchanged; the one extra buffer is at most the bound.
- **Ordering**: two requests on one key with overlapping ranges, a write among
  them, run in arrival order, across every connection of the pool.
- **Barriers**: wait for everything in flight, run alone.
- **Ordered** (`inflight.Ordered(ctx, n, workers, work, emit)`): the batch
  counterpart for n independent items known up front (blocks, slides, files):
  `work` runs on at most `workers` goroutines, `emit` receives the results in
  index order from the caller's goroutine, at most `workers` results exist at
  once whatever n is, the first error in index order stops the run, and no
  goroutine outlives the call. Memory is bounded by the workers, not by n.
  `workers` goroutines are started once and nothing is allocated per item.
- **Each** (`inflight.Each(ctx, n, workers, work)`): Ordered without the
  hand-off, for items that write their own output. No result is emitted, so no
  worker waits for the caller or for an earlier item: one atomic increment per
  item. Measured on go-compressions/edonr's SumNParallel (16 cores), Ordered's
  per-item wake-ups cost 14 % of throughput; Each is at parity with a private
  pool. The lowest-index error stops the run.
- **Cache** (`inflight.NewCache[K, V](start, max, size)`): the bounded block
  cache that goes with Ordered when blocks are decoded ahead of the reader.
  FIFO, bounded in bytes, and it grows (by a sixteenth, up to `max`) only when
  a key it evicted is asked for again: a sequential pass never grows it, a
  random read of a file larger than the cache does at once. An entry larger
  than the bound is not stored. Extracted from go-filesystems/squashfs v0.9.0
  (#61); zfs uses it for decoded records. `Cache.Seen(key)` is admission on
  second touch: false the first time a key is passed (only the key is
  remembered, at most 16384 of them), true the second time, so a caller that
  `Put`s only when it is true caches what is read twice and spends nothing on
  a stream read once.
- **Server limits** (`limits.go`), for the part of a network server that runs
  before any request is bounded:
  - `Budget` (`NewBudget(total)`, `Acquire(ctx, n)`, `TryAcquire(n)`,
    `Release(n)`): a byte budget, a weighted semaphore served in arrival order.
    `n > total` returns `ErrExceedsBudget` instead of waiting forever; a
    cancelled wait holds nothing; releasing more than held panics.
    `TryExtend(n)` lets a caller that already holds bytes take free room past
    the queue, without ever waiting: a holder that grows is not dropped
    because somebody else is queued.
  - `Gate` (`NewGate(max)`, `TryEnter`, `Leave`; `NewKeyGate(max, perKey)`,
    `TryEnterKey(key)`, `LeaveKey(key)`): a cap on slots held at once, for
    example connections not yet authenticated, optionally per source address.
    Never blocks: the caller refuses the connection.
  - `WithDeadline(conn, d, f)`: sets the connection's deadline, runs `f` (an
    SSH `NewServerConn`, a TLS handshake), and clears the deadline after.
- **FSLock**: the go-filesystems/interface concurrency contract as a lock.

Extracted from go-filesystems/sftp v0.9.0. 100% statement coverage, race
detector on, every public entry point fuzzed with its corpus committed.
