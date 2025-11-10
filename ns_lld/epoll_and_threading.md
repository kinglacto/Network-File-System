# Name Server LLD — Epoll and Threading

Scope: Exact thread model, epoll usage, per-connection/request state, inter-thread queues, and worker interactions for the Name Server (NS) only. Aligned with HLD (client control on 7000, SS control on 7001; fixed 34-byte header; CorrId semantics; op partitioning) and LLD pointers (acceptor + two worker classes; threshold-doubling load balancer; per-thread MPSC queues; per-FD and per-request state machines).

## 1) Threads and Responsibilities

- Acceptor thread (single):
  - Listens on `NS_CLIENT_LSN` (default `0.0.0.0:7000`) and `NS_SS_LSN` (default `0.0.0.0:7001`).
  - Accepts connections non-blocking via `accept4(..., SOCK_NONBLOCK|SOCK_CLOEXEC)`.
  - Classifies the connection by the listener fd: `CONN_CLIENT` or `CONN_SS`.
  - Assigns the new fd to a worker using the threshold‑doubling load balancer (Section 2.3) and hands it off via the target worker’s MPSC queue + eventfd wakeup.

- Client-NS worker pool (N1 threads):
  - Owns and epolls client control sockets.
  - Decodes frames and handles all Client⇄NS opcodes (HLD §2.1):
    - Handles entirely within NS: `REGISTER`, `LOGIN`, `DISCONNECT`, `VIEW`, `INFO`, `LIST_USERS`, `ADD_ACCESS`, `REM_ACCESS`, `READ_TICKET`, `WRITE_TICKET`, `STREAM_TICKET`, `UNDO_TICKET`.
    - Orchestrates SS control calls by bridging to an NS-SS worker: `CREATE`, `DELETE`, `LIST_FILES`, `FETCH_FILE`, `METADATA_REQUEST`, `SYNC_REQUEST`.
    - `EXECUTE` is a mixed flow: NS fetches the file bytes from SS via `OP_SS_FETCH_FILE` (bridged), then executes on NS and returns the outputs (see §10.6).
  - Maintains per-FD states (`CONNECTED → LOGGED_IN → READY → CLOSING`) and STOP/session-expiry behavior.

- NS-SS worker pool (N2 threads):
  - Owns and epolls persistent SS-Control sockets.
  - Handles NS⇄SS opcodes (HLD §2.1): `SS_REGISTER`, `SS_HEARTBEAT`, `SS_CREATE`, `SS_DELETE`, `SS_LIST_FILES`, `SS_FETCH_FILE`, `SS_FILE_UPDATE_NOTIFY`, `SS_FILE_METADATA_REQUEST/RESP`, `SS_SYNC_REQUEST/RESULT`.
  - Processes bridge requests from Client-NS workers (send a control request to a specific SS, then route the SS response back).
  - Maintains per-SS liveness (timestamps from heartbeats) and updates global metadata via metadata service APIs (outside this doc).

Notes:
- Exactly one worker thread owns an fd for its entire lifetime. Only the owning worker calls `epoll_ctl`, `read`, `write`, and `close` on that fd.
- Epoll used in edge-triggered mode with `EPOLLONESHOT` to avoid re-entrancy; workers rearm after handling events.

## 2) Core Data Structures (C-style)

### 2.1 Constants and enums

```c
#define NS_HDR_LEN            34u
#define NS_VERSION            0x01
#define NS_MAGIC_LE           0x3153464Eu /* 'NFS1' little-endian */

#define NS_MAX_CLIENT_WORKERS 8
#define NS_MAX_SS_WORKERS     8
#define NS_Q_CAP              4096  /* per-thread MPSC queue capacity */
#define NS_EP_MAX_EVENTS      512

typedef enum { CONN_CLIENT = 1, CONN_SS = 2 } conn_kind_t;
typedef enum { ST_CONNECTED=1, ST_LOGGED_IN=2, ST_READY=3, ST_CLOSING=4 } ns_fd_state_e;

typedef enum {
  MSG_HANDOFF_FD = 1,
  MSG_SS_CALL_BEGIN = 2,
  MSG_SS_CALL_RESULT = 3,
  MSG_TIMER_TICK = 4
} msg_type_t;
```

### 2.2 Frame parsing state

```c
typedef struct {
  uint8_t  hdr[NS_HDR_LEN];
  uint32_t hdr_bytes;         /* bytes read so far */
  uint32_t payload_len;       /* from header */
  uint8_t *payload;           /* malloc(payload_len) when known */
  uint32_t payload_bytes;     /* bytes read so far */
  uint16_t opcode;            /* from header */
  uint16_t flags;             /* from header */
  uint8_t  corr_id[16];       /* from header */
  uint32_t crc32c;            /* from header */
  uint8_t  version;           /* from header */
  int      header_done;       /* 0 or 1 */
} rx_frame_t;

typedef struct {
  uint8_t *buf;               /* contiguous header + payload for write */
  uint32_t len;               /* total length */
  uint32_t pos;               /* bytes already sent */
} tx_item_t;
```

### 2.3 Per-connection state

```c
typedef struct ns_conn {
  int           fd;
  conn_kind_t   kind;         /* CONN_CLIENT or CONN_SS */
  ns_fd_state_e state;        /* CONNECTED..CLOSING */
  uint64_t      user_id;      /* >0 after LOGIN; 0 otherwise */
  int64_t       login_expires_unix; /* epoch seconds; 0 if not logged in */
  int           stop_requested;     /* set on F_STOP */
  _Atomic uint32_t inflight;  /* count of active CorrIds */

  rx_frame_t    rx;
  /* simple ring outbox; single owner (worker), multi-producer via queue messages not allowed */
  tx_item_t    *outq[64];     /* small bounded; backpressure via MSG handling */
  uint8_t       outq_head, outq_tail;

  /* scratch: last heartbeat ts for SS; for clients used for idle/expiry checks */
  int64_t       last_seen_unix;
} ns_conn_t;
```

### 2.4 Inter-thread messages and queues

```c
typedef struct {
  uint32_t error_code;       /* 0 = OK; see error_codes.md */
  /* optional error string can be part of payload when needed */
} ns_status_t;

typedef struct {
  msg_type_t type;
  union {
    struct { int fd; conn_kind_t kind; } handoff; /* acceptor → worker */

    /* Client-NS worker → NS-SS worker: ask to send a control op to SS */
    struct {
      uint64_t call_id;              /* NS-unique */
      uint32_t ss_worker_id;         /* target SS worker */
      uint64_t server_id;            /* which SS */
      uint16_t opcode;               /* NS→SS opcode */
      uint8_t  corr_id_ss[16];       /* generated by SS worker */
      uint8_t *payload;              /* serialized protobuf */
      uint32_t payload_len;
      uint32_t origin_client_worker; /* to route result back */
      int      origin_fd;            /* client fd */
      uint8_t  origin_corr_id[16];   /* client corr id */
    } ss_call_begin;

    /* NS-SS worker → Client-NS worker: deliver SS response */
    struct {
      uint64_t call_id;
      ns_status_t status;    
      uint8_t *payload;      /* SS response protobuf */
      uint32_t payload_len;
      int      origin_fd;    /* echo for convenience */
      uint8_t  origin_corr_id[16];
    } ss_call_result;
  } u;
} worker_msg_t;

/* Single-consumer, multi-producer lock-free ring (power-of-two cap). */
typedef struct mpscq {
  _Atomic uint32_t head; /* producer writes */
  _Atomic uint32_t tail; /* consumer reads */
  uint32_t         mask; /* cap-1 */
  worker_msg_t    *buf;  /* cap entries */
} mpscq_t;

typedef struct ns_worker {
  uint32_t      id;
  int           epfd;
  int           eventfd;        /* wake-up for new messages */
  mpscq_t       inbound;        /* other threads → this thread */
  conn_kind_t   kind;           /* pool class this worker belongs to */
  /* bookkeeping */
  _Atomic uint32_t fd_count;    /* for LB */
  /* maps and storage are worker-private; shared global maps guarded separately */
} ns_worker_t;
```

### 2.5 Global maps (ownership & routing)

```c
/* fd → worker_id (client or SS pool). Size up to RLIMIT_NOFILE. */
_Atomic uint16_t g_fd_owner[1<<20]; /* initialize to 0xFFFF as INVALID */

/* For NS-SS worker: map (ss_fd, corr_id_ss) → bridge info to return result. */
typedef struct {
  uint64_t call_id;
  uint32_t origin_client_worker;
  int      origin_fd;
  uint8_t  origin_corr_id[16];
} bridge_entry_t;

/* Hash map keyed by (fd, corr_id) → bridge_entry_t, protected by per-bucket spinlocks */
/* Implementation detail omitted; any lock-protected open addressing is acceptable. */
```

### 2.6 Load balancer state (threshold-doubling)

```c
typedef struct {
  uint32_t  T;                 /* current threshold */
  uint32_t  nworkers;
  ns_worker_t **workers;       /* array of worker ptrs */
  _Atomic uint32_t rr;         /* round-robin counter */
} lb_state_t;

static inline uint32_t lb_pick(lb_state_t *s) {
  for (uint32_t i = 0; i < s->nworkers; ++i) {
    uint32_t w = __atomic_fetch_add(&s->rr, 1, __ATOMIC_RELAXED) % s->nworkers;
    if (__atomic_load_n(&s->workers[w]->fd_count, __ATOMIC_RELAXED) < s->T) return w;
  }
  s->T <<= 1; /* double threshold */
  /* try again immediately */
  uint32_t w = __atomic_fetch_add(&s->rr, 1, __ATOMIC_RELAXED) % s->nworkers;
  return w;
}
```

## 3) Socket Lifecycle and Epoll

### 3.1 Acceptor thread

- Creates listening sockets `lsn_cli` (7000) and `lsn_ss` (7001), sets `SO_REUSEADDR|SO_REUSEPORT`, non-blocking, `TCP_NODELAY` optional.
- Uses an accept loop (either simple blocking `accept4` in turn with backoff, or `epoll` on both lsn fds). Implementation choice: epoll with `EPOLLIN | EPOLLEXCLUSIVE` on both listeners.
- On accept:
  1) Determine `conn_kind_t` by which listener fired.
  2) Select target pool (`Client-NS` or `NS-SS`) and call `lb_pick(&pool_lb)`.
  3) Enqueue `MSG_HANDOFF_FD{fd, kind}` to target worker’s `inbound` and write `uint64_t 1` to its `eventfd`.

### 3.2 Worker epoll configuration

- Each worker creates an `epoll` instance and registers its `eventfd` with `EPOLLIN`.
- For every handoff fd:
  - Initialize `ns_conn_t`: set `state=ST_CONNECTED`; zero `rx` state; `stop_requested=0`.
  - Add to epoll with `EPOLLIN | EPOLLRDHUP | EPOLLERR | EPOLLET | EPOLLONESHOT`.
  - Increment `fd_count` and set `g_fd_owner[fd]=worker->id`.

- Event loop per worker:
  - `epoll_wait` on up to `NS_EP_MAX_EVENTS` events.
  - For `eventfd`: drain queue and process `worker_msg_t` in FIFO order.
  - For socket events: call `handle_io(worker, conn, ev)`:
    - If `ev` has `EPOLLERR|EPOLLHUP|EPOLLRDHUP`: schedule close if output drained.
    - Else, if `EPOLLIN`: `read()` in a loop until `EAGAIN` using `rx` state machine (Section 4.1). For every complete frame, dispatch (Section 5).
    - If `EPOLLOUT`: attempt to flush `outq`; when empty, stop `EPOLLOUT` interest.
  - Rearm with `EPOLL_CTL_MOD` and the same mask including `EPOLLONESHOT` if still open.

### 3.3 Close semantics

- A connection transitions to `ST_CLOSING` when:
  - client sent `F_STOP` or session expired (clients only), or
  - protocol violation/parse error, or
  - peer closed (RDHUP) and outbox is empty.
- While `ST_CLOSING`, if `inflight==0` and outbox empty, `close(fd)`, clear `g_fd_owner[fd]`, decrement `fd_count`.

## 4) Framing and Dispatch

### 4.1 Receive state machine (per fd)

1) Read header until `hdr_bytes == NS_HDR_LEN`:
   - Validate `Magic`, `Version` (else respond `VERSION_UNSUPPORTED`), `HeaderLen==34`.
   - Parse little-endian fields; set `rx.payload_len`.
   - If `payload_len` exceeds configured maximum for this opcode class, respond `BAD_REQUEST` and move to closing.
2) Malloc payload buffer of `payload_len` (if > 0) and read until complete.
3) Verify `CRC32C` of payload (optional early-out if disabled); on mismatch, respond `BAD_REQUEST`.
4) Produce a complete frame `{opcode, flags, corr_id, payload}` for dispatch.
5) Reset `rx` to accept the next frame.

Error handling:
- Unknown/unsupported opcode → respond `NOT_IMPLEMENTED`.
- Any decode error → `BAD_REQUEST`.
- If not logged in on Client fd and opcode requires auth → `UNAUTHORIZED`.

### 4.2 Transmit path

- `make_response_frame(opcode, flags|F_RESP[, F_ERROR], corr_id, payload)` creates a contiguous buffer (header+payload) as one `tx_item_t` and enqueues to `outq`.
- If outbox was empty, enable `EPOLLOUT` by `epoll_ctl(…, EPOLL_CTL_MOD, … | EPOLLOUT)` to trigger flush.
- Flush loop writes until `EAGAIN` or queue empty.

## 5) Worker Responsibilities and Interaction

### 5.1 Client-NS worker — request classes

- Pure NS control (handled locally; reply to client):
  - `REGISTER`, `LOGIN`, `DISCONNECT`, `VIEW`, `INFO`, `LIST_USERS`, `ADD_ACCESS`, `REM_ACCESS`, ticket issuers (`READ_TICKET`, `WRITE_TICKET`, `STREAM_TICKET`, `UNDO_TICKET`).

- NS→SS bridged control (requires SS action):
  - `CREATE` → build `SsCreateReq` protobuf; send `MSG_SS_CALL_BEGIN` to the target NS-SS worker that owns `server_id` connection; on `MSG_SS_CALL_RESULT`, send terminal response to client.
  - `DELETE` similar; also used for periodic reconciliation ops (`SS_LIST_FILES`, `SS_FETCH_FILE`) when invoked by NS logic.
  - `EXECUTE` (mixed): resolve `file_id`, bridge `OP_SS_FETCH_FILE` to the owning SS to fetch file bytes, then run on NS and reply with stdout/stderr/exit_code.

Policy:
- Decide target SS (`server_id`) via placement policy (outside this doc). The worker computes it and chooses the NS-SS worker owning that SS fd.
- Maintain per-fd `inflight` counter: increment on accepting a new request (valid frame with `F_REQ`), decrement when final response is enqueued.

### 5.2 NS-SS worker — control and heartbeats

- On `MSG_HANDOFF_FD` for `CONN_SS`, wait for `OP_SS_REGISTER`:
  - Register `server_id`, control endpoints, and current catalog with metadata service.
  - Update `last_seen_unix`; respond OK.

- On `OP_SS_HEARTBEAT`:
  - Update liveness and utilization metrics; respond OK.
  - Periodic timer checks (via `MSG_TIMER_TICK`) mark SS as unavailable if heartbeat missed beyond threshold; metadata changes are persisted.

- Bridged calls:
  - On `MSG_SS_CALL_BEGIN` from a Client-NS worker:
    1) Serialize NS→SS frame with a fresh `corr_id_ss` (random/UUIDv4).
    2) Store bridge entry `(ss_fd, corr_id_ss) → {call_id, origin_client_worker, origin_fd, origin_corr_id}`.
    3) Enqueue frame to ss_fd outbox.
  - On receiving SS response matching `corr_id_ss`:
    1) Look up bridge entry; remove it.
    2) Create `MSG_SS_CALL_RESULT{call_id, status, payload, origin_*}` and push to the origin client worker’s queue.
    3) The client worker builds the final client response reusing the original `origin_corr_id`.
  - Special handling for `OP_SS_FETCH_FILE` (Exec): SS streams zero or more `SsFetchChunk` frames followed by `SsFetchDone`.
    - The NS-SS worker buffers chunks in memory (or to a temp file) up to a configurable cap (see §13). On `SsFetchDone`, it emits a single `MSG_SS_CALL_RESULT` to the Client-NS worker with the full file bytes as payload and `status` from `Done`.

## 6) Session, STOP, and Expiry

- For Client fds:
  - After `LOGIN`, bind `user_id` and set `login_expires_unix = now + 30*60`.
  - On receiving a new request when `now > login_expires_unix` or `stop_requested`:
    - If no in-flight: respond `SESSION_EXPIRED` (HLD code 1102) and set `ST_CLOSING`.
    - Otherwise: respond `SESSION_EXPIRED` to the new request and reject future frames by not enqueuing more work; connection closes automatically after `inflight` hits 0 and outbox drains.
  - On header with `F_STOP`, set `stop_requested=1` and follow the same rule (no new requests; finish in-flight).

## 7) Timers and Maintenance

- Each worker owns a `timerfd` set to 1s or 2s periodic interval, registered in its epoll set. On tick:
  - Client-NS worker: scan owned client fds for session expiry; enforce STOP logic; log idle/closed connections.
  - NS-SS worker: scan SS liveness (heartbeat age); mark `SS_UNAVAILABLE` in metadata if threshold exceeded; optionally send `OP_SS_HEARTBEAT` pings if needed (HLD allows heartbeats from SS; NS may not need to ping).

## 8) Error Mapping (status codes)

- BAD_REQUEST (1001): framing/CRC/protobuf decode errors; invalid arguments.
- VERSION_UNSUPPORTED (1002): header `Version != 0x01`.
- UNAUTHORIZED (1101): client op requires login but fd not authenticated.
- SESSION_EXPIRED (1102 per HLD.md): session timeout or post-STOP requests.
- FORBIDDEN (1103): ACL failures (checked in control plane).
- NOT_FOUND (1204): file or user not found.
- NAME_EXISTS (1205): create name collision.
- FILE_LOCKED (1210): surfaced from SS when issuing tickets if a lock check is part of control plane; otherwise SS will surface on data plane.
- CONFLICT (1211): placement or metadata race; duplicate register.
- SS_UNAVAILABLE (1301): target SS down/unreachable for bridged ops.
- STREAM_INTERRUPTED (1302): not used on NS control plane; included for completeness.
- EXECUTION_FAILED (1401): when `EXEC` fails on NS shell execution.
- INTERNAL_ERROR (1500): unexpected exceptions.
- NOT_IMPLEMENTED (1900): unassigned opcode.

All terminal responses must set header `F_RESP`, and set `F_ERROR` if `error_code != 0`. Payloads always include `Status{error_code, error_message?}` as the first field.

## 9) Public APIs (internal modules)

Initialization and lifecycle:
```c
int  ns_init(void);                        /* sockets, workers, epoll, queues */
void ns_run(void);                         /* start acceptor & join */
void ns_shutdown(void);                    /* graceful shutdown */
```

Acceptor → Worker handoff:
```c
void ns_handoff_fd(ns_worker_t *w, int fd, conn_kind_t kind);
```

Worker event loop and IO:
```c
void *ns_client_worker_main(void *arg);    /* arg = ns_worker_t* */
void *ns_ss_worker_main(void *arg);        /* arg = ns_worker_t* */

void  ns_worker_add_fd(ns_worker_t *w, int fd, conn_kind_t kind);
void  ns_handle_io(ns_worker_t *w, ns_conn_t *c, uint32_t evmask);
int   ns_queue_tx(ns_conn_t *c, const uint8_t *frame, uint32_t len); /* enables EPOLLOUT if needed */
```

Framing helpers:
```c
/* Build a header into dst (34 bytes). Returns total frame length when payload appended. */
uint32_t ns_make_header(uint8_t *dst,
                        uint16_t opcode,
                        uint16_t flags,
                        const uint8_t corr_id[16],
                        uint32_t payload_len,
                        uint32_t crc32c);

/* Validate and advance rx state; returns 1 when a full frame is ready. */
int ns_rx_feed(ns_conn_t *c, uint8_t *buf, uint32_t nbytes);
```

Bridging (Client-NS ↔ NS-SS):
```c
/* Submit an SS control call; returns call_id or 0 on failure (e.g., queue full). */
uint64_t ns_bridge_submit(uint64_t server_id,
                          uint16_t opcode,
                          const uint8_t *payload, uint32_t payload_len,
                          uint32_t origin_client_worker, int origin_fd,
                          const uint8_t origin_corr_id[16]);

/* NS-SS worker internal: on SS response, emit result back to client worker. */
int ns_bridge_complete(int ss_fd,
                       const uint8_t corr_id_ss[16],
                       const ns_status_t *status,
                       const uint8_t *payload, uint32_t payload_len);
```

Metadata hooks (thread-safe; implementation separate):
```c
/* Used by Client-NS workers */
int meta_lookup_file(const char *filename, uint64_t *out_file_id, uint64_t *out_server_id);
int meta_list_files(uint32_t view_flags, /*…*/);
int meta_user_login(const char *username, uint64_t *out_user_id);

/* Used by NS-SS workers */
int meta_ss_register(uint64_t server_id, const char *client_addr, uint32_t client_port,
                     const char *control_addr, uint32_t control_port /*, files…*/);
int meta_ss_heartbeat(uint64_t server_id, /*utilization*/);
int meta_apply_file_update(uint64_t server_id, /* FileSummary */);
```

## 10) Detailed Processing Flows

### 10.1 Client REGISTER/LOGIN

1) Client-NS worker receives frame; validates header/version; parses protobuf.
2) `REGISTER`: create user; respond OK with `user_id`. No session state changes.
3) `LOGIN`: bind `user_id` to `ns_conn_t`; set `state=ST_LOGGED_IN`, `login_expires_unix = now+1800` and respond OK.

### 10.2 VIEW/INFO/LIST_USERS/ACCESS

1) Client-NS worker checks `state>=ST_LOGGED_IN`; else `UNAUTHORIZED`.
2) Calls metadata APIs; builds response payload and sends.

### 10.3 CREATE/DELETE (bridged)

1) Client-NS worker resolves placement (`server_id`) using metadata.
2) Builds protobuf `SsCreateReq`/`SsDeleteReq` and calls `ns_bridge_submit`.
3) On `MSG_SS_CALL_RESULT`, constructs final client response using the original client `corr_id`.
4) Error surfaces as `SS_UNAVAILABLE` if SS fd is down or call times out (timer tick can enforce timeout and synthesize an error result back to client worker).

### 10.4 Ticket issuance (READ/WRITE/STREAM/UNDO)

1) Validate ACLs; pick placement and server endpoint; mint JWT; reply with `Ticket{jwt, server_addr, server_port, file_id, version}`.
2) No SS traffic is needed here (by HLD). Any SS-side failure is surfaced later on the data plane.

### 10.5 SS REGISTER/HEARTBEAT/UPDATE

1) NS-SS worker receives `OP_SS_REGISTER`; updates metadata and responds.
2) On each `OP_SS_HEARTBEAT`, update liveness; mark `last_seen_unix`.
3) On `OP_SS_FILE_UPDATE_NOTIFY`, call `meta_apply_file_update`.

### 10.6 EXEC (bridged fetch + local execution)

Goal: `EXEC <filename>` runs the file content as shell commands on the NS and returns stdout, stderr, and exit code to the client. Per HLD, the NS must fetch the file bytes from the owning SS first.

Flow:
1) Client-NS worker receives `OP_EXECUTE{filename}` on an authenticated client fd.
2) Resolve `filename → file_id, server_id` via metadata. If not found → `NOT_FOUND`.
3) Build `SsFetchFileReq{server_id, file_id}` and call `ns_bridge_submit(server_id, OP_SS_FETCH_FILE, ...)` to the NS-SS worker that owns the SS control fd.
4) The NS-SS worker sends the request with a fresh `corr_id_ss`, receives zero or more `SsFetchChunk{bytes}` frames and a terminal `SsFetchDone{Status, version}`. It buffers the chunks in memory (or to a temp file) up to `NS_EXEC_FETCH_MAX_BYTES`.
5) On `SsFetchDone` with `Status.error_code==0`, the NS-SS worker emits `MSG_SS_CALL_RESULT` back to the origin Client-NS worker with the concatenated bytes as `payload`. On error, it returns the status without payload.
6) The Client-NS worker executes the fetched content in a subprocess on the NS (sandboxing policy/config outside this doc):
   - Example: spawn `/bin/sh -c <file_bytes>` with resource limits (CPU time, memory, wall clock timeout, and an allowlist for environment variables). Capture stdout/stderr and process exit code.
7) Build `ExecResp{Status, stdout, stderr, exit_code}` and send to the client using the original CorrId. Map local execution failures to `EXECUTION_FAILED` with an explanatory message.

Timeouts and limits:
- `NS_EXEC_FETCH_MAX_BYTES` caps the maximum file size fetched for EXEC (default e.g., 1 MiB). Larger files return `BAD_REQUEST` or `EXECUTION_FAILED` with a clear message.
- Execution wall clock limit (e.g., `NS_EXEC_TIMEOUT_MS`, default 5s). On timeout, kill the subprocess and return `EXECUTION_FAILED`.

Security notes:
- EXEC runs on the NS; ensure it happens in a constrained environment: drop privileges, chroot/namespace (if available), sanitized PATH, and no inherited fds.
- Logging must not leak sensitive outputs; record sizes and exit_code, but redact payload content unless debug enabled.

## 11) Concurrency and Safety Invariants

- Single-owner fd model: Only the owning worker touches a connection fd.
- Epoll with `EPOLLONESHOT`: every handler must `epoll_ctl(..., EPOLL_CTL_MOD, …|EPOLLONESHOT)` to rearm.
- Per-fd `inflight` tracks request lifecycle; connection close waits for `inflight==0` and outbox drain.
- All inter-worker communication is via MPSC queues + eventfd. No blocking cross-calls.
- Global maps (ownership, bridge maps, metadata) use appropriate synchronization (atomics or locks) and never accessed from signal handlers.

## 12) Backpressure and Failure Modes

- If a worker’s `inbound` queue is full, `ns_bridge_submit` returns failure; the client worker must defer the request (attach to a local retry list) or fail with `SS_UNAVAILABLE` after a short timeout.
- If a socket’s `outq` is full, the worker continues reading but marks the connection for `EPOLLOUT` and temporarily stops accepting more requests (respond `CONFLICT` or `INTERNAL_ERROR` if limits persist).
- Parser errors or oversized payloads produce `BAD_REQUEST` and connection close after flushing error.
- SS liveness: if `OP_SS_HEARTBEAT` not seen for threshold (e.g., 10s), mark SS down; bridged calls to it fail with `SS_UNAVAILABLE` until it re-registers.

## 13) Configuration Knobs

- Environment variables or config file:
  - `NS_CLIENT_WORKERS` (default `min(cores, 8)`)
  - `NS_SS_WORKERS` (default `max(1, min(cores/2, 8))`)
  - `NS_QUEUE_CAP` (default 4096)
  - `NS_EPOLL_MAX_EVENTS` (default 512)
  - `NS_SESSION_SECS` (default 1800)
  - `NS_HEARTBEAT_TIMEOUT_SECS` (default 10)
  - `NS_EXEC_FETCH_MAX_BYTES` (default 1048576)
  - `NS_EXEC_TIMEOUT_MS` (default 5000)

## 14) Logging (minimal contract)

Every terminal response logs one line: timestamp, side=NS, worker_id, corr_id, opcode, fd, user_id/server_id, src/dst ip:port, latency_ms, `error_code`.

## 15) Compliance Notes

- Header and CorrId rules follow HLD (single terminal response per request, same CorrId, flags `F_REQ`/`F_RESP`/`F_ERROR` semantics).
- Opcode partitioning matches HLD §2; Client data-plane operations are ticketed from NS; SS data plane is out of scope for NS workers.
- LLD pointers’ threshold-doubling LB, per-thread MPSC InboundQ/OutboundQ, per-FD/per-request state machines, and STOP logic are implemented as specified.
