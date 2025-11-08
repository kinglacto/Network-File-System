# LLD Implementation Pointers (for **Name Server** & **Storage Server**)
---

## 1) Name Server (NS) — LLD Pointers

### 1.1 Process model & directories

* **Single process**, single **system directory** (e.g., `/var/nfsys`), containing:

* **Files’ bytes live on SS only.** NS stores **metadata** and caches.

### 1.2 Threads & load balancing

* **Acceptor thread**: `accept()` on Client port (7000) and SS-Control port (7001).
* **Two worker classes**, both using `epoll`:

  1. **Client-NS workers** (handle Client control ops).
  2. **NS-SS workers** (handle persistent SS-Control connections).
* **Global mapping** `fd → worker_id`
* **Threshold-doubling load balancer** (exactly as requested):

  * Maintain `assigned_fds[worker]`. Start threshold `T=2`.
  * Round-robin assign to workers with `<T` fds until all reach `T`; then `T ← 2T`, repeat.
* **Per-thread queues** (lock-free MPSC if available):

  * Every worker has **InboundQ** and **OutboundQ**.
  * **Client-NS workers** use OutboundQ to send messages to an **NS-SS worker** that owns a specific SS `fd`.
  * **NS-SS workers** push responses to the originating **Client-NS worker**’s InboundQ by `corr_id`.
  * (Optimization allowed later: compile-time disable unused direction if you really want to save memory, but the contract assumes both queues exist.)

### 1.3 Per-FD and per-request state machines

* **Per-FD**: `CONNECTING → LOGGED_IN (user_id bound) → READY → CLOSING`.
* **Per-request**: map `(fd, CorrId) → {opcode, decode_state, payload_buf, deadline, route}`.
* **STOP logic**: If a Client sends `F_STOP` **or** 30-min since LOGIN elapse:

  * no new requests are accepted (respond `SESSION_EXPIRED`),
  * NS **remains open** until all tracked `(fd, CorrId)` complete, then closes the connection.
---

## 2) Storage Server (SS) — LLD Pointers

### 2.1 Process model & directories

* **Single process**, **two listeners**:

  * **SS-Client** (default 7200) for Client data ops and **SS→SS sync pulls**.
  * **SS-Control** (default 7201) for NS control.

### 2.2 Threads & queues

* **Acceptor thread** for both listeners.
* **N worker threads** with `epoll` (one pool can service both listeners).
* **Per-thread InboundQ/OutboundQ** as in NS; but SS typically uses them for internal work handoff and backpressure (e.g., WAL fsync).
* **Busy metric**:

  * Maintain atomic `busy` count of active client operations on SS-Client listener.
  * Increment on first valid data opcode (after JWT validation) and decrement on terminal response/close.
  * Report in every `OP_SS_HEARTBEAT`.

### 2.3 Connection & state

* **Client/Replica data sockets are ephemeral**: exactly **one** operation per TCP; close after terminal frame.
* **Control socket to NS is persistent**.
* **Per-FD** states: `CONNECTED → AUTHZ_PENDING → SERVING_OP → CLOSING`.
* **Write session** keyed as `(fd, CorrId)`; server must validate that all `APPLY`/`COMMIT` for that FD reuse the Begin CorrId.
---
