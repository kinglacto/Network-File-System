# NS Epoll + Threading — Q&A and Rationale

This doc answers the questions about the Name Server’s epoll/threading LLD, aligned with HLD.md and LLD_pointers.md.

## 1) Why `_Atomic uint32_t inflight` in `ns_conn`?

- The NS control channel is persistent and supports request pipelining: multiple requests can be outstanding concurrently on the same TCP connection, each with a distinct `CorrId`. HLD states: “One request ⇒ one terminal response with the same CorrId”; it does not forbid concurrency.
- `inflight` tracks the number of outstanding `CorrId`s per fd so we can:
  - enforce STOP/session expiry semantics: do not accept new requests; close only after `inflight == 0` and outbox drains;
  - apply backpressure or per-conn limits (e.g., cap to N outstanding ops);
  - log accurate per-conn activity.
- If you choose to serialize per client (at most one in-flight), keep `inflight` anyway; it remains correct (0/1) and keeps STOP logic simple.

## 2) Naming conventions (`rx_frame_t`, `tx_item_t`, etc.)

- `rx_*` = receive‑side state (input processing):
  - `rx_frame_t` holds header/payload incremental parse state for a single connection.
- `tx_*` = transmit‑side state (output buffering):
  - `tx_item_t` is one queued frame (header+payload) to be written to the socket.
- `ns_conn_t` = per‑connection state owned by exactly one worker.
- `ns_worker_t` = a worker thread’s resources (epoll, eventfd, inbound queue, bookkeeping).
- `worker_msg_t` = messages passed across threads (acceptor→worker, Client‑NS↔NS‑SS bridging, timer tick).
- `bridge_entry_t` = correlates an NS→SS call (on SS control fd + `corr_id_ss`) back to the original client request.

Names encode direction (rx/tx), scope (ns_conn/ns_worker), and purpose (frame/item/msg/entry).

## 3) Why keep `rx`, `outq`, `outq_head/tail` in `ns_conn`?

- `rx` (type `rx_frame_t`): per‑fd incremental parser for incoming frames. Edge‑triggered epoll requires draining the socket until `EAGAIN`; the parser needs to persist across partial reads.
- `outq[64]` + `outq_head/tail` (type `tx_item_t*` ring): per‑fd transmit queue. The worker enqueues responses and enables `EPOLLOUT`; the flush loop writes until `EAGAIN` and dequeues items. Keeping it in the connection:
  - localizes all socket state to the owning worker;
  - avoids cross‑thread writes to the socket (only owner touches it);
  - implements backpressure when the peer is slow (bounded ring, `EPOLLOUT` gating).

## 4) How is `last_seen_unix` updated?

- For Client fds:
  - On every successfully parsed request frame and on every write completion (when outbox drains), set `last_seen_unix = now()`.
  - Timer tick checks use `last_seen_unix` for idle/expiry bookkeeping and logs.
- For SS fds:
  - On `OP_SS_REGISTER` and each `OP_SS_HEARTBEAT`, set `last_seen_unix = now()`.
  - Liveness logic in NS‑SS workers compares `now() - last_seen_unix` against `NS_HEARTBEAT_TIMEOUT_SECS` to mark SS unavailable.

## 5) Should `ns_status_t` include a required error string?

- Wire payload `Status` has `error_code` and an optional human message. Internally, making `ns_status_t` carry a non‑NULL `const char* error_message` is beneficial:
  - clearer logs and diagnostics; consistent error reporting across threads;
  - zero ambiguity (no “missing” messages).
- Trade‑offs: small extra allocations/copies. That’s acceptable on the control plane.
- Conclusion: it’s reasonable to make `error_message` required for internal `ns_status_t`. The wire can still omit it to save bytes; the NS can synthesize a message from the code when missing.

## 6) Why `msg_type_t` and what does each type mean?

- One unified inter‑thread message queue simplifies communication. `msg_type_t` discriminates the variant carried in `worker_msg_t`:
  - `MSG_HANDOFF_FD`: acceptor → a worker, to transfer ownership of a newly accepted fd (`fd`, `kind`).
  - `MSG_SS_CALL_BEGIN`: Client‑NS worker → NS‑SS worker, to ask it to send an NS→SS control op and track the bridge (`call_id`, `server_id`, `opcode`, payload, and origin client routing info).
  - `MSG_SS_CALL_RESULT`: NS‑SS worker → Client‑NS worker, to deliver the SS response back to the originating client (`call_id`, `status`, payload, and original client routing info).
  - `MSG_TIMER_TICK`: periodic tick posted to the worker (or produced by `timerfd`) to run housekeeping (expiry/liveness/timeouts).

## 7) Why is `handoff` in the `worker_msg_t` union? What’s the size?

- We use a single inbox type (`worker_msg_t`) per worker for all cross‑thread notifications. New fds are delivered via the same mechanism: the acceptor enqueues a `handoff` message and pokes the worker’s `eventfd`.
- Union rationale: at any given time, a message is exactly one variant; a union makes it compact.
- Size: approximately the size of the largest variant (plus alignment). Rough estimate on 64‑bit:
  - `handoff`: ~8–12 bytes.
  - `ss_call_begin`: largest: about 8 (call_id) + 4 + 8 + 2 (opcode) + padding + 16 (corr) + 8 (payload ptr) + 4 (len) + 4 (origin worker) + 4 (origin fd) + 16 (origin corr) ≈ 72–88 bytes after padding.
  - `ss_call_result`: ~8 + 8 (status fields if code+ptr) + 8 (ptr) + 4 + 4 + 16 ≈ 48–64 bytes.
  - With `msg_type_t` discriminator, total likely < 128 bytes per message. A ring of 4096 entries uses < 512 KiB.

## 8) What is `call_id` and why required?

- `call_id` uniquely tags an NS → SS control invocation from the NS perspective. It serves to:
  - correlate `MSG_SS_CALL_BEGIN` with its eventual `MSG_SS_CALL_RESULT` across threads and timeouts;
  - cancel or time out a pending call independent of the SS `corr_id_ss` (which is valid only on that SS fd);
  - simplify debugging and logging (stable id visible in both workers’ logs).
- Even though NS‑SS workers map `(ss_fd, corr_id_ss) → origin`, `call_id` is still useful for client worker bookkeeping (retries, timeout, or if SS connection is replaced).

## 9) EXEC end‑to‑end (thread‑level, using struct members)

- Client sends `OP_EXECUTE{filename}` to NS on its client fd.
- Client‑NS worker (owner of `origin_fd`):
  - increments `ns_conn.inflight` for `origin_fd`;
  - resolves `filename → file_id, server_id` via metadata;
  - builds `SsFetchFileReq` protobuf, allocates a `call_id`, and posts `MSG_SS_CALL_BEGIN` with:
    - `server_id`, `opcode=OP_SS_FETCH_FILE`, `payload`, `origin_client_worker = this->id`, `origin_fd = origin_fd`, `origin_corr_id = header.corr_id`;
- NS‑SS worker (owner of SS control fd):
  - receives `MSG_SS_CALL_BEGIN`, generates `corr_id_ss` for the SS request, stores bridge map entry `(ss_fd, corr_id_ss) → {call_id, origin_client_worker, origin_fd, origin_corr_id}`;
  - enqueues the NS→SS frame into the SS `ns_conn.outq` and enables `EPOLLOUT`;
  - reads SS responses: accumulates `SsFetchChunk` bytes in a buffer (or temp file) until `SsFetchDone` with `Status`.
  - posts `MSG_SS_CALL_RESULT{call_id, status, payload=<file bytes>, payload_len}` to `origin_client_worker`.
- Client‑NS worker receives `MSG_SS_CALL_RESULT`:
  - executes the fetched bytes (subprocess) with limits; captures stdout/stderr/exit code;
  - serializes `ExecResp` and enqueues to the client connection `ns_conn.outq` via `ns_queue_tx`, using `origin_corr_id` and setting `F_RESP` (and `F_ERROR` if needed);
  - decrements `ns_conn.inflight` for `origin_fd` and, if `stop_requested` and `inflight==0` and outbox empty, closes the fd.

All socket writes happen on the owning worker only; cross‑thread communication uses `mpscq` + `eventfd`.

## 10) How does the lock‑free MPSC queue work?

- It’s a single‑consumer, multi‑producer ring with power‑of‑two capacity `cap` and `mask=cap-1`.
- Producers reserve a slot by atomically incrementing `head` (fetch_add). Let `i = ticket & mask`.
- To avoid overwriting unread entries, a producer must ensure `head - tail < cap` (read `tail` atomically) before publishing; otherwise back off/spin until space.
- Publishing is two‑phase for correctness:
  1) write the message to `buf[i]`;
  2) use a release fence, then store a per‑slot “ready” flag or sequence number.
- Consumer reads `tail`, checks slot `i = tail & mask` readiness (by sequence number), then:
  1) loads `buf[i]` with acquire semantics;
  2) processes the message;
  3) increments `tail` and advances the slot’s sequence so producers can reuse it.
- Notes:
  - The struct shown elides the per‑slot sequence/ready flags for brevity. In implementation, each slot carries a `uint32_t seq` alongside the `worker_msg_t` to implement the well‑known Dmitry Vyukov MPSC bounded ring algorithm.
  - `eventfd` is used by producers to wake the consumer after enqueuing (batched to reduce syscalls).

## 11) Purpose of `ns_worker_t`

- One instance per worker thread. It bundles the thread’s operating state:
  - `epfd`: epoll instance the worker blocks on.
  - `eventfd`: wakeup mechanism to notify the worker of new `inbound` messages.
  - `inbound`: the worker’s single‑consumer queue (others are producers).
  - `kind`: pool class (`CONN_CLIENT` vs `CONN_SS`) for routing/handoff.
  - `fd_count`: current count of fds owned (for the threshold‑doubling load balancer).
- This encapsulation makes ownership explicit and eliminates cross‑thread socket access.

## 12) Why bridge maps for NS‑SS but not for Client‑NS?

- NS‑SS workers need `(ss_fd, corr_id_ss) → origin` because they issue requests to SS and must route asynchronous responses back to the correct Client‑NS worker/fd/corr_id.
- Client‑NS workers already know the `origin_fd` and `origin_corr_id` (they created them). When an SS result arrives, the message carries these fields, so the client worker can immediately build the final response and send it.
- Optional: a client‑side pending map `(fd, corr_id) → timeout state` could be added for fine‑grained timeouts; not required for routing, so omitted from the LLD for simplicity.

## 13) Thread types overview

- Acceptor thread (1): accepts on the two listeners (7000 client, 7001 SS), classifies, and hands off fds.
- Client‑NS worker pool (N1): epoll for client control sockets; parses client frames; handles pure‑NS ops; initiates bridged NS→SS ops; sends client responses.
- NS‑SS worker pool (N2): epoll for SS control sockets; handles SS REGISTER/HEARTBEAT/UPDATE; executes bridged NS→SS calls; returns results to client workers.
- No separate “epoll thread”: each worker owns its own `epfd` and event loop.
- Periodic tasks: implemented via `timerfd` registered in each worker’s epoll set (no extra threads).

## 14) Races and how they’re addressed

- Socket ownership races:
  - Only the owning worker touches a socket (read/write/close/epoll_ctl). Handoffs are serialized via `MSG_HANDOFF_FD` and the worker’s event loop.
- Close vs. in‑flight work:
  - `ns_conn.inflight` ensures we don’t close until all outstanding requests complete and outbox drains. STOP/expiry set `stop_requested`; new requests are rejected with `SESSION_EXPIRED`.
- Bridged call lifetime:
  - NS‑SS worker stores a bridge entry on send, removes on receive or timeout; results are delivered by message to the originating client worker. If the client fd closed in the interim, the client worker drops the result after checking fd validity/ownership.
- Queue correctness (MPSC):
  - Uses atomic head/tail, per‑slot sequence numbers, and release/acquire fences. Producers never overwrite unread slots; consumer is the only thread advancing `tail`.
- Outbox concurrency:
  - `ns_conn.outq` is worker‑private; cross‑thread results are delivered to the worker inbox, not directly to the socket.
- Metadata races:
  - Shared metadata service uses its own locks/atomics (outside this doc). Workers call thread‑safe APIs.
- Heartbeat/liveness vs data:
  - Both handled on the NS‑SS worker’s event loop; timer and I/O events serialize naturally through epoll dispatch.
- Reassigning SS connections:
  - If an SS reconnects and is owned by a different worker, outstanding bridges on the old fd time out; new bridges use the new fd after re‑registration.

---

If you want, I can extend this with a small diagram of message flow for bridged calls, or add timeout/cancellation specifics (e.g., per‑call timers) for EXEC and CREATE/DELETE.
