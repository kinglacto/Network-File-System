# Lock-free MPSC Queue — Implementation Details and Race Analysis

Scope: Internal inbound queue for each NS worker (`ns_worker_t.inbound`). Single consumer (the worker thread), multiple producers (acceptor + other workers). Bounded, ring-buffer based, using per-slot sequence numbers (Vyukov MPMC pattern specialized to MPSC).

## Data layout

```c
/* One ring slot */
typedef struct mpsc_slot {
  _Atomic uint64_t seq;        // per-slot ticket / sequence
  worker_msg_t     msg;        // payload (POD; copy/memcpy only)
} mpsc_slot_t;

/* The queue */
typedef struct mpscq {
  _Atomic uint64_t head;       // producer reservation cursor (tickets)
  uint64_t         tail;       // consumer cursor (only consumer writes)
  uint32_t         cap;        // power-of-two capacity
  uint32_t         mask;       // cap - 1
  mpsc_slot_t     *ring;       // array[cap]
  int              eventfd;    // wake-up for the single consumer
} mpscq_t;
```

Initialization:
- cap = power of two (e.g., 4096), mask = cap-1.
- head = tail = 0.
- For i in [0..cap-1]: ring[i].seq = i (release store is fine at init).

Cache alignment (optional but recommended):
- Align `mpsc_slot_t` and `head/tail` to cache lines (64 bytes) to reduce false sharing under contention.

## Memory ordering

- Producer publish: write `msg` (normal stores), then `atomic_store_explicit(slot->seq, pos+1, memory_order_release)`.
- Consumer observe: `seq = atomic_load_explicit(slot->seq, memory_order_acquire)`; only if `seq == pos+1` the `msg` write is guaranteed visible.
- Freeing slot: after consuming `msg`, consumer stores `atomic_store_explicit(slot->seq, pos + cap, memory_order_release)`; this marks the slot as reusable in the next lap.

## Enqueue (blocking variant)

```c
bool mpscq_enqueue(mpscq_t *q, const worker_msg_t *m) {
  for (;;) {
    uint64_t pos = atomic_fetch_add_explicit(&q->head, 1, memory_order_acq_rel);
    mpsc_slot_t *s = &q->ring[pos & q->mask];

    // Wait for slot to become free for this pos
    for (;;) {
      uint64_t seq = atomic_load_explicit(&s->seq, memory_order_acquire);
      int64_t  dif = (int64_t)seq - (int64_t)pos;
      if (dif == 0) break;              // slot is free for us
      if (dif < 0) {                    // queue full; consumer not yet advanced
        // brief backoff; producers may yield/sleep or spin
        cpu_relax();                    // e.g., asm pause
        continue;
      }
      // dif > 0: another producer is still publishing into this slot; spin
      cpu_relax();
    }

    // Slot is ours; publish message then flip seq to pos+1
    s->msg = *m;                        // POD copy or memcpy
    atomic_store_explicit(&s->seq, pos + 1, memory_order_release);

    // Wake consumer (eventfd accumulates counts; can be batched if desired)
    eventfd_write(q->eventfd, 1);
    return true;
  }
}
```

Notes:
- `head` tickets strictly increase per enqueue (wrap-around after 2^64, practically unreachable).
- When the ring is full, producers spin on the target slot’s `seq` until the consumer frees it (sets `seq` to pos).
- This is lock-free for producers (they make progress unless the queue is full and the consumer is stalled). It is wait-free if we allow spin and the consumer runs.

## Enqueue (non-blocking try variant)

If the caller prefers a “fail fast if full” behavior (e.g., `ns_bridge_submit`), you can add a try path:

```c
bool mpscq_try_enqueue(mpscq_t *q, const worker_msg_t *m) {
  uint64_t pos = atomic_load_explicit(&q->head, memory_order_relaxed);
  mpsc_slot_t *s = &q->ring[pos & q->mask];
  uint64_t seq = atomic_load_explicit(&s->seq, memory_order_acquire);
  int64_t  dif = (int64_t)seq - (int64_t)pos;
  if (dif != 0) return false; // likely full or race; fail fast
  // Attempt to reserve the slot by advancing head with CAS
  if (!atomic_compare_exchange_strong_explicit(&q->head, &pos, pos+1,
        memory_order_acq_rel, memory_order_relaxed)) return false;
  // Publish
  s->msg = *m;
  atomic_store_explicit(&s->seq, pos + 1, memory_order_release);
  eventfd_write(q->eventfd, 1);
  return true;
}
```

Trade-off: This may return false spuriously due to races; acceptable for backpressure.

## Dequeue (single consumer)

```c
bool mpscq_dequeue(mpscq_t *q, worker_msg_t *out) {
  uint64_t pos = q->tail;                 // only consumer updates
  mpsc_slot_t *s = &q->ring[pos & q->mask];

  uint64_t seq = atomic_load_explicit(&s->seq, memory_order_acquire);
  int64_t  dif = (int64_t)seq - (int64_t)(pos + 1);
  if (dif != 0) return false;            // queue appears empty

  // Consume
  *out = s->msg;
  q->tail = pos + 1;                      // advance consumer cursor
  atomic_store_explicit(&s->seq, pos + q->cap, memory_order_release); // free slot
  return true;
}
```

The worker event loop drains the queue by calling `mpscq_dequeue` until it returns false after each eventfd wakeup.

## Wake-ups (eventfd)

- Every enqueue does `eventfd_write(q->eventfd, 1)`; eventfd is edge-triggered and accumulative, so concurrent writes coalesce into a single wakeup in epoll.
- The worker’s epoll watches `eventfd` with `EPOLLIN`; upon wake, read and discard the 8-byte counter, then drain the queue.
- Optimization: batch writes by only writing eventfd when you transition from “empty” to “non-empty” using an atomic flag; not required for correctness.

## Races — why they’re safe

- Producer/producer:
  - Producers reserve unique positions via `fetch_add` or CAS; they never write the same slot concurrently.
  - A producer only publishes by flipping `slot->seq` from `pos` to `pos+1` with release semantics; another producer seeing `seq > pos` won’t publish into that slot.
- Producer/consumer:
  - Consumer only reads `msg` after seeing `slot->seq == pos+1` (acquire), guaranteeing the message write is visible.
  - Consumer frees the slot by setting `slot->seq = pos+cap` (release), which is the expected “free” value for the next lap’s producer waiting for `seq == pos+cap`.
- No overwrite:
  - A producer waits for `seq == pos` before writing; this can only happen after the previous consumer cycle advanced `seq` to that value.
- ABA/wrap-around:
  - Sequence numbers monotonically increase by 1 per use; the expected values are `pos` (free) and `pos+1` (ready) for each lap. With 64-bit counters, wrap-around is practically impossible.
- False sharing:
  - Can be mitigated by cache-line aligning slots; not required for correctness but improves performance.

## Backpressure and fairness

- When full, producers spin/backoff and may return false in the try variant. Acceptable for control-plane workloads.
- The single consumer drains in FIFO ticket order (`tail` increments sequentially), preserving message order.

## Integration contract

- Only the worker thread reads `dequeue` on its own `inbound` queue; all other threads use `enqueue/try_enqueue`.
- Lifetime: queues are created before threads start and destroyed after all threads stop; do not free while producers may still publish.
- Message type: `worker_msg_t` must be POD or otherwise copied safely; do not embed pointers with thread-owned lifetimes unless you transfer ownership semantics explicitly.

## Minimal tests (suggested)

- Single producer bursts: enqueue N >> cap, expect consumer receives all in order.
- Multiple producers: spawn P producers each sending M messages; verify order per-producer ticket monotonicity (global order is not guaranteed, only FIFO due to reservation sequence).
- Full ring: set cap small, force producer spin/try‑fail, validate no deadlock and no overwrite.
- Eventfd wakeups: verify that multiple enqueues before the worker epolls still wake exactly once and the consumer drains all messages.

---

This queue matches the LLD’s contract: single consumer per worker, multiple producers across acceptor and peer workers, with eventfd wakeups and bounded memory. Memory ordering ensures no data races or message tearing.
