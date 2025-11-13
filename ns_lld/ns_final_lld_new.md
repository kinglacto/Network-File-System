# Name Server (NS) — Final Low‑Level Design (unified, code‑rich)

Scope: A single, end‑to‑end LLD for the Name Server that merges and orders all prior docs: HLD.md, ns_lld/epoll_and_threading.md, ns_lld/features_and_flows.md, ns_lld/ns_core_datastructures_and_apis.md, ns_lld/ns_core_api_logical_flows.md, ns_lld/epoll_et_vs_lt.md, ns_lld/mpsc_queue.md. This document includes concrete C‑style code skeletons, clear control flow, explicit data structures, threading/epoll design, and race‑condition handling so a junior developer can implement an NS without extra context.

Contents
- Ports, framing and opcodes (from HLD)
- Threads, queues, epoll model (with code)
- Core data structures and concurrency (with code)
- Orchestration: init, main loops, shutdown (with code)
- Key APIs and control flows (with code) for Client⇄NS and NS⇄SS
- Tickets/JWT, placement policy, replication and reconcile
- Races and how we prevent them
- Config, logging, error codes

How to read this LLD (for a first‑timer)
- Start with Section 2 “Threads, Queues, Epoll” to build an intuition for the moving parts and how they interact.
- Skim Section 3 “Core Data Structures” to see the state the NS maintains and why.
- Use Section 4 “Orchestration” to understand how the process boots and which loops run.
- Refer to Section 5 for concrete request handlers; each shows the exact data structures used and the reasoning for each step.
- Sections 6–8 cover NS⇄SS control, bridging, and tickets — read when you implement flows that involve SS.

--------------------------------------------------------------------------------

## 1) Ports, Framing, Opcodes (HLD‑compliant)

- Listeners
  - NS for Clients: `0.0.0.0:7000`
  - NS for SS‑Control: `0.0.0.0:7001`
- Transport
  - Raw TCP, fixed header 34 bytes: `Magic(4) Version(1) HeaderLen(1=34) Opcode(2) Flags(2) CorrId(16) PayloadLen(4) CRC32C(4)`
  - Payloads are Protobuf v3. Strings UTF‑8.
- Flags: `F_REQ(0x1)`, `F_RESP(0x2)`, `F_ERROR(0x4)`, `F_MORE(0x8)`, `F_STOP(0x10)`, `F_HEARTBEAT(0x20)`
- CorrId rule: One request ⇒ one terminal response with the same CorrId.
- Opcode partitions
  - Client⇄NS: `0x0001–0x00FF` (REGISTER, LOGIN, DISCONNECT, VIEW, INFO, LIST_USERS, ADD/REM_ACCESS, CREATE, DELETE, EXECUTE, READ/WRITE/STREAM/UNDO/CHECKPOINT* tickets)
  - NS⇄SS: `0x0101–0x0121` (REGISTER, HEARTBEAT, CREATE/DELETE/LIST/FETCH, METADATA_*, SYNC_*)

--------------------------------------------------------------------------------

## 2) Threads, Queues, Epoll

Architecture overview (big picture for a new dev)
- Roles
  - Acceptor thread: the only thread that calls `accept4()` on the two listening sockets. It does not read or write client/server sockets. It classifies the accepted socket (Client vs SS‑Control) and hands the fd off to a worker.
  - Client‑NS workers (pool): long‑lived threads that own client control connections. They parse frames, run NS‑local APIs (users, catalog, ACLs, tickets), and orchestrate cross‑component flows by asking NS‑SS workers to contact Storage Servers (SS) on control sockets.
  - NS‑SS workers (pool): long‑lived threads that own SS‑Control connections. They receive SS REGISTER/HEARTBEAT and execute bridged calls from Client‑NS workers (e.g., CREATE/DELETE/FETCH). They return SS responses back to the originating Client‑NS worker.
- Ownership
  - “One fd → one worker”: after the acceptor hands off, exactly one worker is the exclusive owner of the fd for its entire lifetime. Only that worker calls `epoll_ctl`, `read`, `write`, or `close` on the fd.
  - Socket ownership never moves between workers. Cross‑thread communication happens by messages, not by sharing the fd.
- Queues and wakeups
  - Each worker has one inbound lock‑free MPSC queue. Any thread can enqueue a message into a worker’s queue.
  - Each worker also has an `eventfd` registered in its epoll set. Producers write `eventfd` to wake the worker after enqueueing a message.
- Event loop model
  - All sockets are non‑blocking and registered with epoll in Edge‑Triggered mode plus `EPOLLONESHOT`. A worker must drain reads/writes until `EAGAIN` and then explicitly rearm the fd for new events.

How requests flow end‑to‑end
- Client control flow (example: CREATE)
  1) Client connects to NS port 7000. Acceptor hands off the fd to a Client‑NS worker chosen by the load balancer.
  2) Client sends `OP_CREATE`. The worker validates session/auth and inserts the new file into the catalog.
  3) The worker computes a placement plan and sends a “bridge” message to the NS‑SS worker that owns the chosen SS‑Control fd (primary), asking it to send `OP_SS_CREATE` to the SS. Replicas are also requested (fire‑and‑forget).
  4) The NS‑SS worker writes the request to the SS‑Control connection and remembers how to route the SS response back to the originating Client‑NS worker and fd/CorrId.
  5) When SS replies, the NS‑SS worker posts a result message to the Client‑NS worker’s queue. The client worker builds the final client response with the original CorrId and writes it to the client socket.

- Data flow (example: READ)
  1) Client requests a READ ticket from NS; Client‑NS worker checks ACLs and selects a healthy SS.
  2) NS returns a short‑lived JWT and the SS‑Client address. The client then opens a new TCP to the SS‑Client port (data plane) and completes the read with SS directly.

Why this architecture
- Separation of concerns: Client‑NS workers focus on client protocol and NS state; NS‑SS workers focus on talking to Storage Servers.
- Safety under concurrency: “one fd → one worker” eliminates races on sockets. Message passing avoids shared‑fd complexity.
- Scalable epoll usage: ET+ONESHOT reduces epoll churn and encourages batched I/O.

Key constants and enums
What this block is and why
- Protocol and loop constants used everywhere: header size/version, max epoll events per wake, queue capacity, and max worker counts.
- `conn_kind_t` tells us if an fd belongs to a Client or to SS‑Control.
- `ns_fd_state_e` is the per‑connection high‑level state on the Client side (helps with auth and STOP/expiry).
- `msg_type_t` defines the message kinds exchanged over worker queues (handoff, SS bridge begin/result, and internal timer ticks).
```c
#define NS_HDR_LEN 34u
#define NS_VERSION 0x01
#define NS_EP_MAX_EVENTS 512
#define NS_Q_CAP 4096
#define NS_MAX_CLIENT_WORKERS 8
#define NS_MAX_SS_WORKERS 8

typedef enum { CONN_CLIENT = 1, CONN_SS = 2 } conn_kind_t;
typedef enum { ST_CONNECTED = 1, ST_LOGGED_IN = 2, ST_READY = 3, ST_CLOSING = 4 } ns_fd_state_e;

typedef enum {
    MSG_HANDOFF_FD = 1,
    MSG_SS_CALL_BEGIN = 2,
    MSG_SS_CALL_RESULT = 3,
    MSG_TIMER_TICK = 4
} msg_type_t;
```

Per‑connection and I/O state
What these structs represent and where they are used
- `rx_frame_t`: incremental receive parser state for exactly one socket. It accumulates the fixed‑size header, then the payload, verifies CRC, and exposes a ready frame to dispatch. This lives inside `ns_conn_t` because each connection may have partially read data.
- `tx_item_t`: one contiguous response buffer queued for writing on a socket. A connection holds a small ring of `tx_item_t*` as its outbox; the worker flushes it on EPOLLOUT.
- `ns_conn_t`: authoritative per‑fd state owned by a worker. It stores the connection kind, auth/session info, the RX parser, the TX outbox, and counters like `inflight` that gate graceful shutdown logic.
```c
typedef struct {
    uint8_t hdr[NS_HDR_LEN];
    uint32_t hdr_bytes;
    uint32_t payload_len;
    uint8_t *payload; // malloc(payload_len)
    uint32_t payload_bytes;
    uint16_t opcode;
    uint16_t flags;
    uint8_t corr_id[16];
    uint32_t crc32c;
    uint8_t version;
    int header_done; // 0/1
} rx_frame_t;

typedef struct {
    uint8_t *buf; // header+payload contiguous buffer
    uint32_t len;
    uint32_t pos; // bytes already sent
} tx_item_t;

typedef struct ns_conn {
    int fd;
    conn_kind_t kind; // CLIENT or SS
    ns_fd_state_e state; // CONNECTED..CLOSING
    uint64_t user_id; // bound after LOGIN
    int64_t login_expires_unix;
    int stop_requested; // set on F_STOP
    _Atomic uint32_t inflight; // active CorrIds
    rx_frame_t rx;
    tx_item_t *outq[64];
    uint8_t outq_head;
    uint8_t outq_tail;
    int64_t last_seen_unix; // heartbeat/idle
} ns_conn_t;
```

Worker, queue and routing tables
What these are and how they interact
- `worker_msg_t`: the cross‑thread envelope used to hand off accepted fds, to request that an NS‑SS worker send a control op to a specific SS, and to deliver SS results back to a Client‑NS worker. Think of it as our in‑process control plane.
- `mpscq_t`: a bounded, lock‑free multi‑producer single‑consumer ring. Each worker has exactly one inbound `mpscq_t`. Producers post `worker_msg_t` and then poke the worker’s `eventfd`.
- `ns_worker_t`: the runnable actor that owns an epoll instance and the inbound queue. It also tracks how many fds it owns to help the load balancer.
- `g_fd_owner`: a fast array mapping `fd → worker_id` for quick routing and for safe dropping of late results if the client disconnected.
```c
typedef struct worker_msg {
    msg_type_t type;
    union {
        struct {
            int fd;
            conn_kind_t kind;
        } handoff; // acceptor → worker
        struct { // Client‑NS → NS‑SS (bridge request)
            uint64_t call_id;
            uint32_t ss_worker_id;
            uint64_t server_id;
            uint16_t opcode; // NS→SS opcode
            uint8_t corr_id_ss[16]; // generated by NS‑SS worker
            uint8_t *payload; // protobuf
            uint32_t payload_len;
            uint32_t origin_client_worker;
            int origin_fd;
            uint8_t origin_corr_id[16];
        } ss_call_begin;
        struct { // NS‑SS → Client‑NS (bridge result)
            uint64_t call_id;
            uint32_t error_code; // 0=OK else SS_* or INTERNAL_ERROR
            uint8_t *payload;
            uint32_t payload_len;
            int origin_fd;
            uint8_t origin_corr_id[16];
        } ss_call_result;
    } u;
} worker_msg_t;

// Lock‑free single‑consumer MPSC ring with eventfd (see mpsc_queue.md)
typedef struct mpscq {
    _Atomic uint64_t head; // producers
    uint64_t tail; // consumer only
    uint32_t cap;
    uint32_t mask;
    int eventfd;
    // ring slots hold worker_msg_t + seq; omitted here for brevity
} mpscq_t;

typedef struct ns_worker {
    uint32_t id;
    conn_kind_t kind; // pool class this worker belongs to
    int epfd;
    int eventfd; // wakeups from mpscq
    mpscq_t inbound; // other threads → this worker
    _Atomic uint32_t fd_count; // for load balancer
} ns_worker_t;

// Routing (owner of fd)
_Atomic uint16_t g_fd_owner[1 << 20]; // init to 0xFFFF
```

Eventfd doorbell — what and why (FAQ)
- eventfd is a tiny kernel counter exposed as a file descriptor that we add to the worker’s epoll set.
- Producers write `1` to the worker’s eventfd after enqueueing a `worker_msg_t`, which increments the counter and makes the fd readable.
- The worker wakes from `epoll_wait`, drains the eventfd (reads until EAGAIN), then drains its inbound MPSC queue and processes messages.
- Benefits:
  - No lost wakeups: the counter accumulates even if the worker isn’t currently waiting.
  - Coalescing: many producer writes collapse into one wakeup; the worker batches queue work.
  - Epoll‑friendly: treated like any other fd in the same event loop.
- ET discipline: we must drain the eventfd completely (read until EAGAIN) so future increments generate a new edge.

Load balancer (threshold‑doubling)
What it is and why
- The acceptor chooses a worker for each new connection using a simple but effective rule: fill each worker up to threshold T (initially 2 fds) in round‑robin, then double T (4, 8, 16, …) and repeat. This avoids hot‑spotting on early workers and spreads load predictably without scanning all workers for the absolutely smallest.
```c
typedef struct {
    uint32_t T; // threshold
    uint32_t nworkers;
    ns_worker_t **ws; // array of worker pointers
    _Atomic uint32_t rr; // round‑robin cursor
} lb_state_t;

static inline uint32_t lb_pick(lb_state_t *s) {
    for (uint32_t i = 0; i < s->nworkers; ++i) {
        uint32_t w = __atomic_fetch_add(&s->rr, 1, __ATOMIC_RELAXED) % s->nworkers;
        if (__atomic_load_n(&s->ws[w]->fd_count, __ATOMIC_RELAXED) < s->T) {
            return w;
        }
    }
    s->T <<= 1;
    return __atomic_fetch_add(&s->rr, 1, __ATOMIC_RELAXED) % s->nworkers;
}
```

Acceptor thread
What it does
- Owns the two listen sockets for Clients and SS‑Control.
- Classifies accepted sockets and posts a `MSG_HANDOFF_FD` to the chosen worker’s inbound queue.
- Never reads or writes application data — once a socket is handed off, the worker owns it for life.
```c
void *acceptor_main(void *arg) {
    int ep = epoll_create1(0);
    struct epoll_event ev = (struct epoll_event){ 0 };
    ev.events = EPOLLIN | EPOLLEXCLUSIVE;
    ev.data.fd = g_lsn_client;
    epoll_ctl(ep, EPOLL_CTL_ADD, g_lsn_client, &ev);
    ev.events = EPOLLIN | EPOLLEXCLUSIVE;
    ev.data.fd = g_lsn_ss;
    epoll_ctl(ep, EPOLL_CTL_ADD, g_lsn_ss, &ev);
    for (;;) {
        struct epoll_event evs[NS_EP_MAX_EVENTS];
        int n = epoll_wait(ep, evs, NS_EP_MAX_EVENTS, -1);
        for (int i = 0; i < n; ++i) {
            int lsn = evs[i].data.fd;
            for (;;) {
                int fd = accept4(lsn, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
                if (fd < 0) {
                    break;
                }
                if (lsn == g_lsn_client) {
                    uint32_t w = lb_pick(&g_lb_clients);
                    ns_handoff_fd(&g_client_workers[w], fd, CONN_CLIENT);
                } else {
                    uint32_t w = lb_pick(&g_lb_ss);
                    ns_handoff_fd(&g_ss_workers[w], fd, CONN_SS);
                }
            }
        }
    }
}
```

Worker epoll loops (shared structure; ET + ONESHOT)
How the worker runs
- Each worker blocks in `epoll_wait()`, wakes on either activity on owned sockets or on its `eventfd`.
- On an `eventfd` wake, the worker drains and processes all queued `worker_msg_t` messages (handoffs, bridge results, timers).
- On a socket wake, the worker calls `handle_io()` which drains reads/writes to `EAGAIN` and then rearms the fd for more events.
- There is no periodic housekeeping sweep. Liveness, promotions, and timeouts are evaluated reactively during request handling (e.g., on ticket issuance or bridged calls). Any minimal cleanup is performed inline where needed.

Why this check exists
```c
if (evs[i].data.fd == w->eventfd) {
    drain_inbound_queue(w);
    continue; // do not treat eventfd as a socket; process queue work now
}
```
- We store the eventfd’s literal fd in `ev.data.fd` when registering it with epoll, while sockets use `ev.data.ptr = (ns_conn_t*)`.
- This branch distinguishes the “doorbell” (queue wake‑up) from socket events. We drain the eventfd and process inbound messages immediately to minimize latency for handoffs and bridge results.
```c
static void handle_io(ns_worker_t *w, ns_conn_t *c, uint32_t ev);

static inline void rearm(ns_worker_t *w, ns_conn_t *c, uint32_t events) {
    struct epoll_event e = { .events = events | EPOLLONESHOT | EPOLLRDHUP | EPOLLERR, .data.ptr = c };
    epoll_ctl(w->epfd, EPOLL_CTL_MOD, c->fd, &e);
}

void *ns_client_worker_main(void *arg) {
    ns_worker_t *w = arg;
    for (;;) {
        struct epoll_event evs[NS_EP_MAX_EVENTS];
        int n = epoll_wait(w->epfd, evs, NS_EP_MAX_EVENTS, -1);
        for (int i = 0; i < n; ++i) {
            if (evs[i].data.fd == w->eventfd) {
                drain_inbound_queue(w);
                continue;
            }
            ns_conn_t *c = evs[i].data.ptr;
            handle_io(w, c, evs[i].events);
        }
        /* no sweeper: we keep the loop hot and rely on reactive checks */
    }
}

void *ns_ss_worker_main(void *arg) {
    /* identical structure; SS opcodes in dispatch */
}
```

I/O handlers (receive, transmit)
How frame RX/TX works
- Receive path: read the fixed 34‑byte header first; validate version/length; then allocate a payload buffer and read until complete; verify CRC32C; dispatch by opcode. The `rx_frame_t` holds partial progress across non‑blocking reads.
- Transmit path: build a single contiguous buffer for header+payload; enqueue it as a `tx_item_t` into the connection outbox; enable EPOLLOUT to flush; remove the item when fully written.
- Rearm: because we use `EPOLLONESHOT`, the worker must re‑enable events after each handling step once state is coherent.
```c
static int rx_drain(ns_worker_t *w, ns_conn_t *c) {
    for (;;) {
        ssize_t n = read(c->fd, c->rx.hdr + c->rx.hdr_bytes, NS_HDR_LEN - c->rx.hdr_bytes);
        if (n < 0 && errno == EAGAIN) {
            break;
        }
        if (n <= 0) {
            schedule_close(c);
            return -1;
        }
        c->rx.hdr_bytes += (uint32_t)n;
        if (c->rx.hdr_bytes < NS_HDR_LEN) {
            continue;
        }
        if (!c->rx.header_done) {
            if (!parse_and_validate_header(&c->rx)) {
                return bad_request_close(c);
            }
            c->rx.header_done = 1;
        }
        if (!c->rx.payload) {
            c->rx.payload = malloc(c->rx.payload_len);
        }
        uint8_t *dst = c->rx.payload + c->rx.payload_bytes;
        uint32_t want = c->rx.payload_len - c->rx.payload_bytes;
        ssize_t m = read(c->fd, dst, want);
        if (m < 0 && errno == EAGAIN) {
            break;
        }
        if (m <= 0) {
            schedule_close(c);
            return -1;
        }
        c->rx.payload_bytes += (uint32_t)m;
        if (c->rx.payload_bytes == c->rx.payload_len) {
            if (!crc_ok(&c->rx)) {
                return bad_request_close(c);
            }
            dispatch_frame(w, c, &c->rx);
            reset_rx(&c->rx);
        }
    }
    return 0;
}

static void tx_flush(ns_conn_t *c) {
    while (c->outq_head != c->outq_tail) {
        tx_item_t *it = c->outq[c->outq_head % 64];
        ssize_t n = write(c->fd, it->buf + it->pos, it->len - it->pos);
        if (n < 0 && errno == EAGAIN) {
            break;
        }
        if (n <= 0) {
            schedule_close(c);
            return;
        }
        it->pos += (uint32_t)n;
        if (it->pos == it->len) {
            free(it->buf);
            free(it);
            c->outq_head++;
        }
    }
}

static void handle_io(ns_worker_t *w, ns_conn_t *c, uint32_t ev) {
    if (ev & (EPOLLERR | EPOLLRDHUP | EPOLLHUP)) {
        schedule_close(c);
    } else {
        if (ev & EPOLLIN) {
            rx_drain(w, c);
        }
        if (ev & EPOLLOUT) {
            tx_flush(c);
        }
    }
    uint32_t mask = EPOLLIN;
    if (c->outq_head != c->outq_tail) {
        mask |= EPOLLOUT;
    }
    rearm(w, c, mask);
}
```

handle_io(w, c, ev) — purpose, parameters, and shape (FAQ)
- Purpose: respond to epoll notifications for one owned connection by advancing receive/transmit state machines, handling errors/peer‑close, and rearming the fd (EPOLLONESHOT).
- Parameters:
  - `w`: worker context (needed for `epoll_ctl` rearm and worker‑scoped helpers/metrics).
  - `c`: per‑connection state (fd, RX parser, TX outbox, auth/session flags, inflight counter).
  - `ev`: the epoll event mask that tells us whether to read, write, or close.
- Shape: error first, then drain read and write paths to EAGAIN, compute the next interest mask (EPOLLIN plus EPOLLOUT if outbox non‑empty), then `rearm()` exactly once.

Notes: Why ET? See ns_lld/epoll_et_vs_lt.md. We adopt ET + ONESHOT for fewer epoll wakeups and simpler ownership.

--------------------------------------------------------------------------------

## 3) Core Data Structures and Concurrency

What this section gives you (for implementers)
- A clear mental model of the in‑memory state: what we store, how it is indexed, and why.
- Concrete C‑style skeletons for the base primitives (maps/sets), the sharded wrappers, and each module’s tables (users, catalog/ACLs, placement, SS registry, pending, caches).
- Concurrency rules and invariants so you know which lock to acquire and when.

Concurrency model (at a glance)
- Sharding: each map is split into NS_SHARDS independent shards with a `pthread_rwlock_t` per shard.
  - Reads take RD lock (shared); writes take WR lock (exclusive).
- Data structures: open‑addressed hash tables (double hashing) for maps/sets with power‑of‑two capacities.
- Memory ownership: all strings are heap‑owned (dup’d once) and freed when records are deleted.
- Caches: simple sharded maps, updated synchronously on writes; no eviction required for this scope.

Base primitives — maps and sets (reusable building blocks)
Explanation
- We use three flavors of hash maps and one hash set:
  - `map_str_u64`: key is `char*` (string), value is `uint64_t`.
  - `map_u64_ptr`: key is `uint64_t`, value is `void*` (pointer to a record).
  - `map_u64_obj`: key is `uint64_t`, value is a fixed‑size struct stored by value.
  - `u64set`: hash set of `uint64_t` values.
- Each “map” is an array of `keys[]` and `vals[]` with capacity `cap` and logical size `len`. Double hashing probes until a free slot or a match is found.

```c
#define NS_SHARDS 1024u
typedef pthread_rwlock_t rwlock_t;

/* ---- Hash set of u64 ---- */
typedef struct u64set {
    uint64_t *keys;
    size_t cap;
    size_t len;
} u64set_t;

/* ---- Map<string,u64> ---- */
typedef struct map_str_u64 {
    char   **keys;    /* interned strings or strdup’d */
    uint64_t *vals;
    size_t cap;
    size_t len;
} map_str_u64_t;

/* ---- Map<u64,void*> ---- */
typedef struct map_u64_ptr {
    uint64_t *keys;
    void    **vals;
    size_t cap;
    size_t len;
} map_u64_ptr_t;

/* ---- Map<u64,ObjectByValue> ---- */
/* Use a parallel keys[] and values[] buffer where values[] stores objects by value. */
typedef struct map_u64_obj {
    uint64_t *keys;
    void     *vals;   /* byte buffer of N * obj_size */
    size_t obj_size;
    size_t cap;
    size_t len;
} map_u64_obj_t;

/* Common helpers (sketch signatures; see full impl in ns_core_datastructures_and_apis.md) */
bool map_get_str_u64(const map_str_u64_t *m, const char *k, uint64_t *out);
void map_put_str_u64(map_str_u64_t *m, char *k_owned, uint64_t v);
void map_del_str(map_str_u64_t *m, const char *k);

bool map_get_u64_ptr(const map_u64_ptr_t *m, uint64_t k, void **out);
void map_put_u64_ptr(map_u64_ptr_t *m, uint64_t k, void *v);
void map_del_u64_ptr(map_u64_ptr_t *m, uint64_t k);

bool map_get_u64_obj(const map_u64_obj_t *m, uint64_t k, void *out_obj);
void map_put_u64_obj(map_u64_obj_t *m, uint64_t k, const void *obj);
void map_del_u64_obj(map_u64_obj_t *m, uint64_t k);

bool set_has_u64(const u64set_t *s, uint64_t v);
void set_add_u64(u64set_t *s, uint64_t v);
void set_del_u64(u64set_t *s, uint64_t v);
```

Sharded wrappers — add a lock per shard for thread‑safety
Explanation
- A “sharded map” of type K→V is an array of shards; the shard index is derived by hashing the key. Each shard holds one of the base maps plus its `rwlock_t`.

```c
/* Name → id (users, files, cache) */
typedef struct sh_map_str_u64_shard {
    rwlock_t lock;
    map_str_u64_t m;
} sh_map_str_u64_shard_t;

typedef struct sh_map_str_u64 {
    sh_map_str_u64_shard_t shard[NS_SHARDS];
} sh_map_str_u64_t;

/* Id → ptr (users_by_id, files_by_id, ss_by_id, reverse indices map) */
typedef struct sh_map_u64_ptr_shard {
    rwlock_t lock;
    map_u64_ptr_t m;
} sh_map_u64_ptr_shard_t;

typedef struct sh_map_u64_ptr {
    sh_map_u64_ptr_shard_t shard[NS_SHARDS];
} sh_map_u64_ptr_t;

/* Id → object by value (placement_by_file, pending_calls, placement_cache) */
typedef struct sh_map_u64_obj_shard {
    rwlock_t lock;
    map_u64_obj_t m;
} sh_map_u64_obj_shard_t;

typedef struct sh_map_u64_obj {
    sh_map_u64_obj_shard_t shard[NS_SHARDS];
} sh_map_u64_obj_t;
```

Modules and their data — with explanations

Users (accounts)
- What we store: mapping username → user_id (unique), and user_id → username.
- Why: fast auth (LOGIN), list users, resolve names in ACLs.
```c
typedef struct user_table {
    _Atomic uint64_t next_user_id;
    sh_map_str_u64_t name_to_id;  /* username → user_id */
    sh_map_u64_ptr_t id_to_name;  /* user_id → char* username */
} user_table_t;
```

Catalog and ACLs (file metadata)
- What we store: filename uniqueness, metadata by file_id, and ACL sets per file (owner/readers/writers).
- Why: resolve names, serve Info/View, enforce access control.
```c
typedef struct acl_sets {
    uint64_t owner_uid;
    u64set_t readers;
    u64set_t writers;
} acl_sets_t;

typedef struct file_meta {
    uint64_t file_id;
    char *filename;
    FileSummary summary;   /* owner username, version, size/counts, timestamps */
    acl_sets_t acl;
} file_meta_t;

typedef struct catalog_table {
    _Atomic uint64_t next_file_id;
    sh_map_str_u64_t name_to_id;  /* filename → file_id */
    sh_map_u64_ptr_t id_to_meta;  /* file_id → file_meta* */
} catalog_table_t;
```

Placement (primary + replicas, plus reverse indices)
- What we store: per‑file placement (primary and replicas) and reverse indices to answer “which files does this server host as primary/replica?” Each replica is a `replica_desc_t { server_id, need_sync }` so we can track resync requirements per replica explicitly.
- Why: ticket issuance and orchestration need fast reads both ways; reverse indices enable promotions/healing. `need_sync` marks a replica as requiring a full resync from primary after outages or primary changes.
```c
#ifndef NS_MAX_REPLICAS
#define NS_MAX_REPLICAS 2u
#endif

/* One replica slot describing a server that holds a replica copy. */
typedef struct replica_desc {
    uint64_t server_id;      /* which SS hosts this replica */
    uint8_t  need_sync;      /* 0/1: this replica must be resynced from primary */
} replica_desc_t;

typedef struct placement_entry {
    uint64_t primary;                        /* primary SS for this file */
    replica_desc_t replicas[NS_MAX_REPLICAS];/* replica slots */
    uint32_t n_replicas;                    /* number of valid entries in replicas[] */
} placement_entry_t;

typedef struct placement_plan {
    uint64_t primary;
    uint64_t replicas[NS_MAX_REPLICAS];
    uint32_t n_replicas;
} PlacementPlan;

typedef struct placement_table {
    sh_map_u64_obj_t file_id_to_placement;          /* file_id → placement_entry */
    sh_map_u64_ptr_t server_id_to_primary_file_ids; /* server_id → u64set* of file_id */
    sh_map_u64_ptr_t server_id_to_replica_file_ids; /* server_id → u64set* of file_id */
} placement_table_t;
```

SS registry and liveness
- What we store: SS identity, endpoints, capacity/telemetry, and last heartbeat time.
- Why: selection policy (RR/P2C), lazy liveness via heartbeat timeout.
```c
typedef struct ss_info {
    uint64_t server_id;
    char *ss_client_addr;
    uint32_t ss_client_port;
    char *ss_control_addr;
    uint32_t ss_control_port;
    uint64_t free_bytes;
    uint64_t files;
    uint64_t busy;
    int64_t last_seen_unix;
} ss_info_t;

typedef struct ss_registry {
    sh_map_u64_ptr_t server_id_to_info; /* server_id → ss_info* */
    _Atomic int64_t heartbeat_timeout_secs;
} ss_registry_t;
```

SS ring (unique list of all known SS) — used for fast RR selection
- What we store: a dynamic array of unique `server_id` values in registration order, plus a global RR cursor.
- Why: O(1) access and O(k) selection for k targets (primary + replicas) without building a new snapshot array for every placement plan.
```c
typedef struct ss_ring {
    rwlock_t lock;          /* guards ids/len/cap while updating */
    uint64_t *ids;          /* unique server_id array */
    size_t len;             /* current number of SS */
    size_t cap;             /* capacity of ids[] */
    _Atomic uint32_t rr;    /* round‑robin cursor */
} ss_ring_t;

static ss_ring_t g_ss_ring;

/* Add if unique: called on REGISTER. */
static void ss_ring_add_if_absent(uint64_t server_id) {
    pthread_rwlock_wrlock(&g_ss_ring.lock);
    for (size_t i = 0; i < g_ss_ring.len; ++i) {
        if (g_ss_ring.ids[i] == server_id) {
            pthread_rwlock_unlock(&g_ss_ring.lock);
            return;
        }
    }
    if (g_ss_ring.len == g_ss_ring.cap) {
        size_t ncap = g_ss_ring.cap ? g_ss_ring.cap * 2 : 64;
        g_ss_ring.ids = (uint64_t *)realloc(g_ss_ring.ids, ncap * sizeof(uint64_t));
        g_ss_ring.cap = ncap;
    }
    g_ss_ring.ids[g_ss_ring.len++] = server_id;
    pthread_rwlock_unlock(&g_ss_ring.lock);
}
```

Pending bridged calls (NS→SS)
- What we store: in‑flight requests that will complete asynchronously when SS replies; keyed by call_id.
- Why: to route SS responses back to the origin client fd/CorrId and to time out stuck calls.
```c
typedef enum { CREATE_PRIMARY = 1, DELETE_PRIMARY = 2, EXEC_FETCH = 3 } op_tag_e;

typedef struct pending_call {
    uint64_t call_id;
    int origin_fd;
    uint8_t origin_corr_id[16];
    uint64_t deadline_ms;
    op_tag_e op_tag;
    uint64_t file_id;
} pending_call_t;

typedef struct pending_table {
    sh_map_u64_obj_t call_id_to_pending; /* call_id → pending_call */
} pending_table_t;
```

About call_id — what it is and why it matters
- Definition: a 64‑bit NS‑local unique identifier assigned when we submit a bridged call to an SS (see `ns_bridge_submit`).
- Why we need it:
  - Cross‑thread routing: NS‑SS workers and Client‑NS workers exchange `worker_msg_t` carrying only a compact handle (the `call_id`) rather than the full pending record.
  - Correlation: The NS‑SS worker generates a fresh SS CorrId (`corr_id_ss`) per SS connection. `call_id` is the stable key on the NS side that links the SS response to the original client CorrId and `origin_fd` stored in `pending_call_t`.
  - Timeouts/cancellation: `call_id` lets us expire or cancel an in‑flight bridged op and free its resources independent of socket‑level CorrIds.
  - Idempotence: late/duplicate SS results can be detected by looking up and erasing the `call_id` once handled.
- Without `call_id`: the application would have no simple, NS‑wide way to match an SS response (or a timeout) back to the correct client request/connection across worker pools. You would risk orphaned messages, memory leaks, or sending responses to the wrong client CorrId.
- Typical generation: a process‑wide monotonic 64‑bit counter suffices (wraparound is theoretical). Store `origin_fd`, `origin_corr_id`, `deadline_ms`, and `op_tag` under that key.

Caches (read‑mostly accelerators)
- Name cache: filename → file_id to avoid hitting the catalog on every lookup.
- Server cache: file_id → PlacementPlan to avoid recomputing placement reads.
```c
typedef struct name_cache {
    sh_map_str_u64_t filename_to_file_id; /* filename → file_id */
} name_cache_t;

typedef struct srv_cache {
    sh_map_u64_obj_t file_id_to_placement_plan; /* file_id → PlacementPlan */
} srv_cache_t;
```

Global singletons (wired up at init)
```c
static user_table_t      g_users;
static catalog_table_t   g_catalog;
static placement_table_t g_place;
static ss_registry_t     g_ss;
static pending_table_t   g_pending;
static name_cache_t      g_namecache;
static srv_cache_t       g_srvcache;
```

Thread‑safety and access patterns for these modules are fully coded in ns_lld/ns_core_datastructures_and_apis.md (C‑style). This document references those functions by name in control flows below.

--------------------------------------------------------------------------------

## 4) Orchestration: Init, Main, Shutdown

Process globals (example)
```c
int g_lsn_client=-1, g_lsn_ss=-1;
uint32_t g_num_client_workers=4, g_num_ss_workers=2;
ns_worker_t g_client_workers[NS_MAX_CLIENT_WORKERS];
ns_worker_t g_ss_workers[NS_MAX_SS_WORKERS];
pthread_t g_thr_acceptor, g_thr_clients[NS_MAX_CLIENT_WORKERS], g_thr_ss[NS_MAX_SS_WORKERS];
lb_state_t g_lb_clients, g_lb_ss;
```

Listener setup
Why this utility exists
- Creates non‑blocking, reusable listening sockets for the two well‑known NS ports. Keeps the setup code out of the worker logic for clarity.
```c
static int make_listener(const char *addr, uint16_t port) {
    int fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    int yes = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));
    setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &yes, sizeof(yes));
    struct sockaddr_in sa = { .sin_family = AF_INET, .sin_port = htons(port) };
    sa.sin_addr.s_addr = inet_addr(addr);
    bind(fd, (struct sockaddr *)&sa, sizeof(sa));
    listen(fd, 1024);
    return fd;
}
```

Worker setup
What this does
- Initializes one worker structure: epoll instance, `eventfd`, and its inbound MPSC queue. The acceptor uses `ns_handoff_fd()` to post accepted fds to the chosen worker.
```c
static void worker_init(ns_worker_t *w, uint32_t id, conn_kind_t kind) {
    w->id = id;
    w->kind = kind;
    w->epfd = epoll_create1(0);
    w->eventfd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    struct epoll_event e = { .events = EPOLLIN, .data.fd = w->eventfd };
    epoll_ctl(w->epfd, EPOLL_CTL_ADD, w->eventfd, &e);
    mpscq_init(&w->inbound, NS_Q_CAP, w->eventfd);
}

static void ns_handoff_fd(ns_worker_t *w, int fd, conn_kind_t kind) {
    worker_msg_t m = { .type = MSG_HANDOFF_FD, .u.handoff = { .fd = fd, .kind = kind } };
    mpscq_enqueue(&w->inbound, &m);
}
```

Main
How NS boots and runs
- `ns_init()` initializes data structures, creates listeners, instantiates workers, and seeds the load balancers.
- `ns_run()` spawns the worker threads and the acceptor, then joins on the acceptor; in a full service, this would also wire graceful shutdown.
```c
int ns_init(void) {
    ds_init_all();
    g_lsn_client = make_listener("0.0.0.0", 7000);
    g_lsn_ss = make_listener("0.0.0.0", 7001);
    for (uint32_t i = 0; i < g_num_client_workers; i++) {
        worker_init(&g_client_workers[i], i, CONN_CLIENT);
    }
    for (uint32_t i = 0; i < g_num_ss_workers; i++) {
        worker_init(&g_ss_workers[i], i, CONN_SS);
    }
    g_lb_clients = (lb_state_t){ .T = 2, .nworkers = g_num_client_workers, .ws = (ns_worker_t **)&g_client_workers };
    g_lb_ss = (lb_state_t){ .T = 2, .nworkers = g_num_ss_workers, .ws = (ns_worker_t **)&g_ss_workers };
    for (size_t i = 0; i < sizeof(g_fd_owner) / sizeof(g_fd_owner[0]); ++i) {
        g_fd_owner[i] = 0xFFFF;
    }
    return 0;
}

void ns_run(void) {
    for (uint32_t i = 0; i < g_num_client_workers; i++) {
        pthread_create(&g_thr_clients[i], NULL, ns_client_worker_main, &g_client_workers[i]);
    }
    for (uint32_t i = 0; i < g_num_ss_workers; i++) {
        pthread_create(&g_thr_ss[i], NULL, ns_ss_worker_main, &g_ss_workers[i]);
    }
    pthread_create(&g_thr_acceptor, NULL, acceptor_main, NULL);
    pthread_join(g_thr_acceptor, NULL);
}
```

--------------------------------------------------------------------------------

## 5) Key APIs and Control Flows (Client⇄NS)

All handlers run on Client‑NS workers. Each handler cites the DS it uses and shows code.

Helper send/err
What these helpers do
- `send_resp()` and `send_err()` are small utilities that build a correct wire frame (header + protobuf payload) and enqueue it for transmission. They ensure the CorrId and flags are set properly and keep the write path consistent across handlers.
```c
static int send_resp(ns_conn_t *c, const Header *hreq, uint16_t opcode, const void *pb_msg);
static int send_err (ns_conn_t *c, const Header *hreq, uint16_t opcode, uint32_t err_code, const char *msg);

/* Clean error mapping helper: map errno-style rc to wire Status.error_code. */
static inline uint32_t map_errno_to_status(int rc) {
    if (rc == 0) { return OK; }
    switch (rc) {
        case EEXIST: return NAME_EXISTS;
        case ENOENT: return NOT_FOUND;
        case EACCES: return FORBIDDEN;
        case EPERM:  return FORBIDDEN;
        case ETIMEDOUT: return SS_TIMEOUT;
        case EBUSY: return BUSY;
        default: return INTERNAL_ERROR;
    }
}
```

5.1 REGISTER (OP_REGISTER)
What/Where/Why
- What: create a new unique username and return its numeric `user_id`.
- Where used: first‑time user onboarding on the client control channel.
- Why these steps: uniqueness is enforced by name→id map; we return `NAME_EXISTS` cleanly if taken.
- DS: `user_register`
```c
int on_register(ns_worker_t *w, ns_conn_t *c, const Header *h, const RegisterReq *req) {
    uint64_t uid = 0;
    int rc = user_register(req->username, &uid);
    uint32_t ec = map_errno_to_status(rc);
    RegisterResp r = { .status = { .error_code = ec }, .user_id = (ec == OK ? uid : 0) };
    return send_resp(c, h, OP_REGISTER, &r);
}
```

5.2 LOGIN (OP_LOGIN)
What/Where/Why
- What: bind the connection to a user and start a 30‑minute logical session.
- Where used: start of every client control session.
- Why these steps: we only store `user_id` on the connection; no separate session id is needed; expiry gates new requests.
- DS: `user_login`
```c
int on_login(ns_worker_t *w, ns_conn_t *c, const Header *h, const LoginReq *req) {
    uint64_t uid = 0;
    int rc = user_login(req->username, &uid);
    uint32_t ec = map_errno_to_status(rc);
    if (ec != OK) {
        return send_err(c, h, OP_LOGIN, ec, "login fail");
    }
    c->user_id = uid;
    c->state = ST_LOGGED_IN;
    c->login_expires_unix = now() + 1800;
    LoginResp r = { .status = { 0 }, .user_id = uid, .expires_unix = c->login_expires_unix };
    return send_resp(c, h, OP_LOGIN, &r);
}
```

5.3 DISCONNECT or F_STOP
What/Where/Why
- What: user‑requested graceful stop. We continue serving in‑flight CorrIds and then close.
- Where used: client sends `OP_DISCONNECT` or any request with `F_STOP`.
- Why these steps: this guarantees no request is dropped mid‑flight.
```c
int on_disconnect(ns_worker_t *w, ns_conn_t *c, const Header *h) {
    c->stop_requested = 1;
    StatusResp r = { .status = { .error_code = OK } };
    return send_resp(c, h, OP_DISCONNECT, &r);
}
```

5.4 VIEW (OP_VIEW)
What/Where/Why
- What: list visible files (all or long mode) according to flags.
- Where used: discovery UX for clients.
- Why these steps: fetch summaries once and return; auth is connection‑bound.
- DS: `catalog_view` (reads catalog summaries based on flags), optional caches
```c
int on_view(ns_worker_t *w, ns_conn_t *c, const Header *h, const ViewReq *req) {
    if (c->state < ST_LOGGED_IN) {
        return send_err(c, h, OP_VIEW, UNAUTHORIZED, "login required");
    }
    FileSummary *arr = NULL;
    size_t n = 0;
    int rc = catalog_view(c->user_id, req->view_flags, &arr, &n);
    uint32_t ec = map_errno_to_status(rc);
    ViewResp r = { .status = { .error_code = ec }, .files = arr, .files_count = (uint32_t)n };
    int s = send_resp(c, h, OP_VIEW, &r);
    free(arr);
    return s;
}
```

5.5 INFO (OP_INFO)
What/Where/Why
- What: show metadata for one file and its ACLs.
- Where used: per‑file inspection.
- Why these steps: name→id resolve (with cache), then summary + ACL lists.
- DS: name cache → `file_catalog_by_name` → `file_catalog_summary`, `acl_lists`
```c
int on_info(ns_worker_t *w, ns_conn_t *c, const Header *h, const InfoReq *req) {
    if (c->state < ST_LOGGED_IN) {
        return send_err(c, h, OP_INFO, UNAUTHORIZED, "login required");
    }
    uint64_t fid = 0;
    if (!cache_lookup_file_id(req->filename, &fid) && file_catalog_by_name(req->filename, &fid) != 0) {
        return send_err(c, h, OP_INFO, NOT_FOUND, "not found");
    }
    FileSummary sum = (FileSummary){ 0 };
    if (file_catalog_summary(fid, &sum) != 0) {
        return send_err(c, h, OP_INFO, INTERNAL_ERROR, "summary fail");
    }
    char **rr = NULL;
    char **ww = NULL;
    size_t nr = 0;
    size_t nw = 0;
    if (acl_lists(fid, &rr, &nr, &ww, &nw) != 0) {
        return send_err(c, h, OP_INFO, INTERNAL_ERROR, "acl fail");
    }
    InfoResp r = { .status = { 0 }, .info = sum, .readers = rr, .readers_count = (uint32_t)nr, .writers = ww, .writers_count = (uint32_t)nw };
    int s = send_resp(c, h, OP_INFO, &r);
    free_lists(rr, nr);
    free_lists(ww, nw);
    return s;
}
```

5.6 LIST_USERS (OP_LIST_USERS)
What/Where/Why
- What: enumerate all registered users.
- Where used: admin UX, testing convenience.
- Why these steps: gather from all shards under read locks and materialize an array.
```c
int on_list_users(ns_worker_t *w, ns_conn_t *c, const Header *h) {
    UserSummary *arr = NULL;
    size_t n = 0;
    int rc = user_list(&arr, &n);
    uint32_t ec = map_errno_to_status(rc);
    ListUsersResp r = { .status = { .error_code = ec }, .users = arr, .users_count = (uint32_t)n };
    int s = send_resp(c, h, OP_LIST_USERS, &r);
    free(arr);
    return s;
}
```

5.7 ADDACCESS / REMACCESS
What/Where/Why
- What: owner grants or revokes R/W permissions to another user.
- Where used: collaborative workflows.
- Why these steps: enforce ownership, then update sets; no partial state.
- DS: `file_catalog_by_name`, `acl_is_owner`, `user_lookup_id`, `acl_grant/acl_revoke`
```c
int on_add_access(ns_worker_t *w, ns_conn_t *c, const Header *h, const AddAccessReq *req) {
    if (c->state < ST_LOGGED_IN) {
        return send_err(c, h, OP_ADD_ACCESS, UNAUTHORIZED, "login required");
    }
    uint64_t fid = 0;
    if (!cache_lookup_file_id(req->filename, &fid) && file_catalog_by_name(req->filename, &fid) != 0) {
        return send_err(c, h, OP_ADD_ACCESS, NOT_FOUND, "file not found");
    }
    bool owner = false;
    if (acl_is_owner(fid, c->user_id, &owner) != 0 || !owner) {
        return send_err(c, h, OP_ADD_ACCESS, FORBIDDEN, "owner only");
    }
    uint64_t tu = 0;
    if (user_lookup_id(req->target_user, &tu) != 0) {
        return send_err(c, h, OP_ADD_ACCESS, NOT_FOUND, "user not found");
    }
    int rc = acl_grant(fid, tu, (req->mode == WRITE));
    uint32_t ec = map_errno_to_status(rc);
    MutateAccessResp r = { .status = { .error_code = ec } };
    return send_resp(c, h, OP_ADD_ACCESS, &r);
}

int on_rem_access(ns_worker_t *w, ns_conn_t *c, const Header *h, const RemAccessReq *req) {
    if (c->state < ST_LOGGED_IN) {
        return send_err(c, h, OP_REM_ACCESS, UNAUTHORIZED, "login required");
    }
    uint64_t fid = 0;
    if (!cache_lookup_file_id(req->filename, &fid) && file_catalog_by_name(req->filename, &fid) != 0) {
        return send_err(c, h, OP_REM_ACCESS, NOT_FOUND, "file not found");
    }
    bool owner = false;
    if (acl_is_owner(fid, c->user_id, &owner) != 0 || !owner) {
        return send_err(c, h, OP_REM_ACCESS, FORBIDDEN, "owner only");
    }
    uint64_t tu = 0;
    if (user_lookup_id(req->target_user, &tu) != 0) {
        return send_err(c, h, OP_REM_ACCESS, NOT_FOUND, "user not found");
    }
    int rc = acl_revoke(fid, tu);
    uint32_t ec = map_errno_to_status(rc);
    MutateAccessResp r = { .status = { .error_code = ec } };
    return send_resp(c, h, OP_REM_ACCESS, &r);
}
```

5.8 CREATE (OP_CREATE) — bridged, replica‑aware
What/Where/Why
- What: create metadata, choose placement, provision primary+replicas on SS.
- Where used: file lifecycle start.
- Why these steps: separate metadata from bytes; client receives final status when primary ACKs.
- DS: `file_catalog_create`, `placement_select_plan`, `placement_bind_plan`, caches; bridging to NS‑SS workers
```c
int on_create(ns_worker_t *w, ns_conn_t *c, const Header *h, const CreateReq *req) {
    if (c->state < ST_LOGGED_IN) {
        return send_err(c, h, OP_CREATE, UNAUTHORIZED, "login required");
    }
    uint64_t fid = 0;
    int rc = file_catalog_create(req->filename, c->user_id, &fid);
    if (rc != 0) {
        uint32_t ec = map_errno_to_status(rc);
        CreateResp r = (CreateResp){ .status = { .error_code = ec } };
        return send_resp(c, h, OP_CREATE, &r);
    }
    PlacementPlan plan = (PlacementPlan){ 0 };
    if (placement_select_plan(fid, NS_MAX_REPLICAS, &plan) != 0 || !plan.primary) {
        file_catalog_delete(fid);
        return send_err(c, h, OP_CREATE, SS_UNAVAILABLE, "no servers");
    }
    placement_bind_plan(fid, &plan);
    cache_put_servers(fid, &plan);
    char *owner = NULL;
    user_get_name(c->user_id, &owner);
    uint8_t *pb = NULL;
    uint32_t pblen = 0;
    build_ss_create_req(fid, req->filename, owner, &pb, &pblen);
    uint64_t call = ns_bridge_submit(plan.primary, OP_SS_CREATE, pb, pblen, w->id, c->fd, h->corr_id);
    pending_calls_insert(call, (pending_call_t){ .origin_fd = c->fd, .deadline_ms = now_ms() + 3000, .op_tag = CREATE_PRIMARY, .file_id = fid });
    for (uint32_t i = 0; i < plan.n_replicas; i++) {
        ns_bridge_submit(plan.replicas[i], OP_SS_CREATE, pb, pblen, w->id, c->fd, h->corr_id);
    }
    free(owner);
    free(pb);
    return 0;
}
```

5.9 DELETE (OP_DELETE) — bridged
What/Where/Why
- What: delete metadata and orchestrate delete on primary+replicas.
- Where used: file lifecycle end.
- Why these steps: do local cleanup early for responsiveness; reconcile covers stragglers.
- DS: `file_catalog_by_name`, `acl_is_owner`, `placement_get_plan`, bridging
```c
int on_delete(ns_worker_t *w, ns_conn_t *c, const Header *h, const DeleteReq *req) {
    if (c->state < ST_LOGGED_IN) {
        return send_err(c, h, OP_DELETE, UNAUTHORIZED, "login required");
    }
    uint64_t fid = 0;
    if (!cache_lookup_file_id(req->filename, &fid) && file_catalog_by_name(req->filename, &fid) != 0) {
        return send_err(c, h, OP_DELETE, NOT_FOUND, "file not found");
    }
    bool owner = false;
    if (acl_is_owner(fid, c->user_id, &owner) != 0 || !owner) {
        return send_err(c, h, OP_DELETE, FORBIDDEN, "owner only");
    }
    PlacementPlan plan = (PlacementPlan){ 0 };
    placement_get_plan(fid, &plan);
    bool healthy = false;
    if (ss_registry_is_healthy(plan.primary, &healthy) != 0 || !healthy) {
        ns_promote_primary_if_needed(fid);
    }
    placement_get_plan(fid, &plan);
    uint8_t *pb = NULL;
    uint32_t pblen = 0;
    build_ss_delete_req(fid, &pb, &pblen);
    uint64_t call = ns_bridge_submit(plan.primary, OP_SS_DELETE, pb, pblen, w->id, c->fd, h->corr_id);
    pending_calls_insert(call, (pending_call_t){ .origin_fd = c->fd, .deadline_ms = now_ms() + 3000, .op_tag = DELETE_PRIMARY, .file_id = fid });
    for (uint32_t i = 0; i < plan.n_replicas; i++) {
        ns_bridge_submit(plan.replicas[i], OP_SS_DELETE, pb, pblen, w->id, c->fd, h->corr_id);
    }
    cache_invalidate_file(req->filename);
    placement_bind_plan(fid, &(PlacementPlan){ 0 });
    file_catalog_delete(fid);
    free(pb);
    return 0;
}
```

5.10 EXECUTE (OP_EXECUTE) — mixed
What/Where/Why
- What: fetch file bytes from SS and execute them on NS; return stdout/stderr/exit code.
- Where used: convenience tooling as per HLD.
- Why these steps: NS does not store bytes; we must fetch from the authoritative SS.
- DS: `file_catalog_by_name`, ACL check (read), `ns_select_read_server`, bridge `OP_SS_FETCH_FILE`, then run
```c
int on_execute(ns_worker_t *w, ns_conn_t *c, const Header *h, const ExecReq *req) {
    if (c->state < ST_LOGGED_IN) {
        return send_err(c, h, OP_EXECUTE, UNAUTHORIZED, "login required");
    }
    uint64_t fid = 0;
    if (!cache_lookup_file_id(req->filename, &fid) && file_catalog_by_name(req->filename, &fid) != 0) {
        return send_err(c, h, OP_EXECUTE, NOT_FOUND, "file not found");
    }
    bool allowed = false;
    if (acl_check_access(fid, c->user_id, false, &allowed) != 0 || !allowed) {
        return send_err(c, h, OP_EXECUTE, FORBIDDEN, "no read access");
    }
    uint64_t sid = 0;
    if (ns_select_read_server(fid, &sid) != 0) {
        return send_err(c, h, OP_EXECUTE, SS_UNAVAILABLE, "no SS");
    }
    uint8_t *pb = NULL;
    uint32_t pblen = 0;
    build_ss_fetch_req(fid, &pb, &pblen);
    uint64_t call = ns_bridge_submit(sid, OP_SS_FETCH_FILE, pb, pblen, w->id, c->fd, h->corr_id);
    pending_calls_insert(call, (pending_call_t){ .origin_fd = c->fd, .deadline_ms = now_ms() + 5000, .op_tag = EXEC_FETCH, .file_id = fid });
    free(pb);
    return 0;
}
```

5.11 Ticket issuers (READ/WRITE/STREAM/UNDO/CHECKPOINT*)
What/Where/Why
- What: mint short‑lived JWTs for data‑plane operations on SS.
- Where used: client → SS workflows (one ticket per op).
- Why these steps: enforce ACLs centrally, encode permissions and file_id into JWT, keep SS stateless for auth.
- DS: name→id, ACLs, placement, `ns_promote_primary_if_needed`, JWT mint
```c
int on_read_ticket(ns_worker_t *w, ns_conn_t *c, const Header *h, const ReadTicketReq *req) {
    if (c->state < ST_LOGGED_IN) {
        return send_err(c, h, OP_READ_TICKET, UNAUTHORIZED, "login required");
    }
    uint64_t fid = 0;
    if (!cache_lookup_file_id(req->filename, &fid) && file_catalog_by_name(req->filename, &fid) != 0) {
        return send_err(c, h, OP_READ_TICKET, NOT_FOUND, "file not found");
    }
    bool allowed = false;
    if (acl_check_access(fid, c->user_id, false, &allowed) != 0 || !allowed) {
        return send_err(c, h, OP_READ_TICKET, FORBIDDEN, "no read");
    }
    uint64_t sid = 0;
    if (ns_select_read_server(fid, &sid) != 0) {
        return send_err(c, h, OP_READ_TICKET, SS_UNAVAILABLE, "no SS");
    }
    Ticket t = (Ticket){ 0 };
    if (jwt_mint_read(c->user_id, fid, sid, &t) != 0) {
        return send_err(c, h, OP_READ_TICKET, INTERNAL_ERROR, "jwt");
    }
    TicketResp r = { .status = { 0 }, .ticket = t };
    return send_resp(c, h, OP_READ_TICKET, &r);
}
```

Write/undo/checkpoint ticket handlers follow the same structure with stricter ACLs (owner/write) and primary selection/promotion; see ns_lld/features_and_flows.md for complete variants.

Bridge result handling (runs on Client‑NS worker upon MSG_SS_CALL_RESULT)
What/Where/Why
- What: route SS responses back to the correct client socket and CorrId, complete the end‑to‑end request.
- Where used: for all bridged flows (CREATE/DELETE/FETCH…).
- Why these steps: the NS‑SS worker cannot write to client sockets; it must post results back so the owning Client‑NS worker replies.
```c
int on_ss_call_result(ns_worker_t *w, const worker_msg_t *msg) {
    pending_call_t p = (pending_call_t){ 0 };
    if (!pending_calls_lookup(msg->u.ss_call_result.call_id, &p)) {
        return 0;
    }
    if (p.op_tag == CREATE_PRIMARY) {
        CreateResp r = { .status = { .error_code = msg->u.ss_call_result.error_code }, .file_id = p.file_id };
        Header hdr = (Header){ 0 };
        memcpy(hdr.corr_id, p.origin_corr_id, 16);
        hdr.flags = F_RESP;
        send_resp(fd_to_conn(p.origin_fd), &hdr, OP_CREATE, &r);
    } else if (p.op_tag == DELETE_PRIMARY) {
        DeleteResp r = { .status = { .error_code = msg->u.ss_call_result.error_code } };
        Header hdr = (Header){ 0 };
        memcpy(hdr.corr_id, p.origin_corr_id, 16);
        hdr.flags = F_RESP;
        send_resp(fd_to_conn(p.origin_fd), &hdr, OP_DELETE, &r);
    } else if (p.op_tag == EXEC_FETCH) {
        uint8_t *out = NULL;
        uint8_t *err = NULL;
        size_t outlen = 0;
        size_t errlen = 0;
        int code = 0;
        Status st = (Status){ .error_code = OK };
        if (exec_run_bytes(msg->u.ss_call_result.payload, msg->u.ss_call_result.payload_len, &out, &outlen, &err, &errlen, &code) != 0) {
            st.error_code = EXECUTION_FAILED;
        }
        ExecResp r = { .status = st, .stdout = out, .stderr = err, .exit_code = code };
        Header hdr = (Header){ 0 };
        memcpy(hdr.corr_id, p.origin_corr_id, 16);
        hdr.flags = F_RESP;
        send_resp(fd_to_conn(p.origin_fd), &hdr, OP_EXECUTE, &r);
        free(out);
        free(err);
    }
    pending_calls_erase(msg->u.ss_call_result.call_id);
    return 0;
}
```

--------------------------------------------------------------------------------

## 6) NS⇄SS Control (runs on NS‑SS workers)
Architecture context
- SS control sockets are persistent connections initiated by SS to the NS. The NS‑SS workers own these fds.
- REGISTER assigns or confirms `server_id` and provides addresses/ports for SS‑Client and SS‑Control. HEARTBEAT keeps liveness and utilization metrics fresh.
- Reconcile can be triggered on REGISTER or on state flips to ensure SS actually hosts what the NS expects per placement.

Heartbeat semantics (from HLD + SS LLD)
- Who sends heartbeats: Storage Server (SS) sends `OP_SS_HEARTBEAT` to the Name Server (NS) periodically. NS does not need to ping SS.
- Interval: implementation‑defined (configurable). Typical values are 2–5 seconds with small jitter to avoid synchronization. The SS LLD reports `busy` and capacity in each heartbeat.
- Payload: at minimum `free_bytes`, `files`, `busy` (active client ops), and `server_id`. The NS stores these and sets `last_seen_unix = now()`.
- Health computation: NS treats an SS as healthy if `now - last_seen_unix <= heartbeat_timeout`. This is evaluated lazily on demand (e.g., when issuing tickets or picking a server), not by a mandatory periodic sweep.
- On missed heartbeats: when an operation needs a healthy primary and the current primary is stale by timeout, NS picks a healthy replica and promotes it (reactive promotion). No separate timer is required by HLD.
- Why this design: keeps the control path simple (SS pushes; NS aggregates) and avoids timer churn; decisions are made when needed by the request path.

Inbound opcodes on SS control sockets
```c
int on_ss_register(ns_worker_t *w, ns_conn_t *c, const SsRegister *req) {
    uint64_t assigned = 0;
    ss_registry_register(req->server_id,
                         req->ss_client_addr,
                         req->ss_client_port,
                         req->ss_control_addr,
                         req->ss_control_port,
                         req->files,
                         req->nfiles,
                         &assigned);
    /* Track in the global SS ring for RR selection (unique insert). */
    ss_ring_add_if_absent(assigned);
    reconcile_enqueue(assigned);
    StatusResp resp = { .status = { 0 } };
    return send_resp(c, current_header(), OP_SS_REGISTER, &resp);
}

int on_ss_heartbeat(ns_worker_t *w, ns_conn_t *c, const SsHeartbeat *hb) {
    ss_registry_update_heartbeat(hb->server_id, hb->free_bytes, hb->files, hb->busy, now());
    StatusResp resp = { .status = { 0 } };
    return send_resp(c, current_header(), OP_SS_HEARTBEAT, &resp);
}
```

Bridging submit (Client‑NS → NS‑SS)
What this does and why
- Client‑NS workers cannot touch SS‑Control sockets directly (ownership rule). This helper packages a request for a specific SS into a `worker_msg_t`, picks the NS‑SS worker that owns that SS fd, and enqueues the work. It also creates a `call_id` so we can correlate the later SS response with the original client CorrId and fd.
```c
uint64_t ns_bridge_submit(uint64_t server_id,
                          uint16_t opcode,
                          const uint8_t *pb,
                          uint32_t pblen,
                          uint32_t origin_worker,
                          int origin_fd,
                          const uint8_t corr_id_client[16]) {
    uint32_t ss_worker = pick_owner_of_server(server_id);
    worker_msg_t m = (worker_msg_t){ .type = MSG_SS_CALL_BEGIN };
    m.u.ss_call_begin.call_id = next_call_id();
    m.u.ss_call_begin.ss_worker_id = ss_worker;
    m.u.ss_call_begin.server_id = server_id;
    m.u.ss_call_begin.opcode = opcode;
    gen_uuid(m.u.ss_call_begin.corr_id_ss);
    m.u.ss_call_begin.payload = memdup(pb, pblen);
    m.u.ss_call_begin.payload_len = pblen;
    m.u.ss_call_begin.origin_client_worker = origin_worker;
    m.u.ss_call_begin.origin_fd = origin_fd;
    memcpy(m.u.ss_call_begin.origin_corr_id, corr_id_client, 16);
    mpscq_enqueue(&g_ss_workers[ss_worker].inbound, &m);
    return m.u.ss_call_begin.call_id;
}
```

NS‑SS worker handles `MSG_SS_CALL_BEGIN`: writes frame to SS with new CorrId, stores bridge context `(ss_fd, corr_id_ss) → {call_id, origin_worker, origin_fd, origin_corr_id}`; on SS response, it sends `MSG_SS_CALL_RESULT` back to the origin client worker.

Reconcile and replication hooks follow features_and_flows.md semantics: on REGISTER and HEARTBEAT transitions, compute expected files for server, enqueue SYNC_REQUEST for replicas that lag, and delete unexpected files.

--------------------------------------------------------------------------------

## 7) Placement Policy and Promotions

Selection (RR + health)
- Keep `ss_live_vec` of healthy servers (from registry).
- Primary = round‑robin pick among healthy; replicas = next healthy picks (skip duplicates).
- Optional: power‑of‑two choices by busy/free_bytes.

Promotion
- If primary unhealthy on read/write/ticket: scan replicas for first healthy, `placement_set_primary`, and `placement_mark_need_sync(file_id, old_primary, true)`.

Code — selection and promotion helpers
What these functions do and why
- `placement_select_plan(...)` chooses a primary and up to `desired_replicas` healthy replicas using a global ring of unique SS ids and a round‑robin cursor. It scans the ring cyclically until it finds enough healthy servers (by heartbeat), skipping duplicates.
- `ns_select_read_server(...)` resolves a single healthy SS for a read (prefer primary; else any healthy replica).
- `ns_promote_primary_if_needed(...)` promotes the first healthy replica to primary if the current primary is stale by heartbeat timeout, and marks the old primary as needing sync.

```c
/* Global RR cursor for primary selection. */
/* Global ring of SS ids and RR cursor (see DS §3). */
extern struct ss_ring g_ss_ring;

int placement_select_plan(uint64_t file_id,
                          uint32_t desired_replicas,
                          PlacementPlan *plan) {
    if (!plan) {
        return EINVAL;
    }
    memset(plan, 0, sizeof(*plan));
    pthread_rwlock_rdlock(&g_ss_ring.lock);
    size_t n = g_ss_ring.len;
    if (n == 0) {
        pthread_rwlock_unlock(&g_ss_ring.lock);
        return ENOENT;
    }
    uint32_t rcap = desired_replicas;
    if (rcap > NS_MAX_REPLICAS) { rcap = NS_MAX_REPLICAS; }
    bool healthy = false;
    /* Primary: advance global RR cursor per attempt (no local offsets). */
    plan->primary = 0;
    for (size_t attempts = 0; attempts < n; ++attempts) {
        uint32_t idx = __atomic_fetch_add(&g_ss_ring.rr, 1, __ATOMIC_RELAXED);
        uint64_t sid = g_ss_ring.ids[idx % n];
        if (ss_registry_is_healthy(sid, &healthy) == 0 && healthy) {
            plan->primary = sid;
            break;
        }
    }
    if (!plan->primary) {
        pthread_rwlock_unlock(&g_ss_ring.lock);
        return ENOENT;
    }
    /* Replicas: continue advancing RR cursor per attempt; pick healthy & distinct. */
    uint32_t rcount = 0;
    for (size_t attempts = 0; attempts < n && rcount < rcap; ++attempts) {
        uint32_t idx = __atomic_fetch_add(&g_ss_ring.rr, 1, __ATOMIC_RELAXED);
        uint64_t sid = g_ss_ring.ids[idx % n];
        if (sid == plan->primary) { continue; }
        if (ss_registry_is_healthy(sid, &healthy) == 0 && healthy) {
            plan->replicas[rcount++] = sid;
        }
    }
    plan->n_replicas = rcount;
    pthread_rwlock_unlock(&g_ss_ring.lock);
    return 0;
}

/* Return a single healthy SS for reads (prefer primary; else any replica). */
int ns_select_read_server(uint64_t file_id, uint64_t *server_id_out) {
    if (!server_id_out) {
        return EINVAL;
    }
    *server_id_out = 0;
    uint32_t sh = shard_for_u64(file_id);
    rwlock_t *lk = &g_place.file_id_to_placement.shard[sh].lock;
    map_u64_obj_t *m = &g_place.file_id_to_placement.shard[sh].m;
    placement_entry_t pe = { 0 };
    pthread_rwlock_rdlock(lk);
    bool ok = map_get_u64_obj(m, file_id, &pe);
    pthread_rwlock_unlock(lk);
    if (!ok) {
        return ENOENT;
    }
    bool healthy = false;
    if (ss_registry_is_healthy(pe.primary, &healthy) == 0 && healthy) {
        *server_id_out = pe.primary;
        return 0;
    }
    for (uint32_t i = 0; i < pe.n_replicas; ++i) {
        uint64_t sid = pe.replicas[i].server_id;
        if (ss_registry_is_healthy(sid, &healthy) == 0 && healthy) {
            *server_id_out = sid;
            return 0;
        }
    }
    return ENOENT;
}

/* Promote a healthy replica to primary if the current primary is stale. */
int ns_promote_primary_if_needed(uint64_t file_id) {
    uint32_t sh = shard_for_u64(file_id);
    rwlock_t *lk = &g_place.file_id_to_placement.shard[sh].lock;
    map_u64_obj_t *m = &g_place.file_id_to_placement.shard[sh].m;
    placement_entry_t pe = { 0 };
    pthread_rwlock_rdlock(lk);
    bool ok = map_get_u64_obj(m, file_id, &pe);
    pthread_rwlock_unlock(lk);
    if (!ok) {
        return ENOENT;
    }
    bool healthy = false;
    if (ss_registry_is_healthy(pe.primary, &healthy) == 0 && healthy) {
        return 0;
    }
    for (uint32_t i = 0; i < pe.n_replicas; ++i) {
        uint64_t cand = pe.replicas[i].server_id;
        if (ss_registry_is_healthy(cand, &healthy) == 0 && healthy) {
            uint64_t oldp = pe.primary;
            placement_set_primary(file_id, cand);
            placement_mark_need_sync(file_id, oldp, true);
            return 0;
        }
    }
    return ENOENT;
}
```

--------------------------------------------------------------------------------

## 8) Tickets and JWT

Policy
- Expiry ≤ 60s; RS256 recommended. Claims: `iss`, `uid`, `aud="SS:<server_id>"`, `op`, `file_id`, `iat`, `exp`, optional `jti`.

Skeleton
```c
int jwt_mint_read(uint64_t uid, uint64_t file_id, uint64_t server_id, Ticket *out) {
    jwt_builder_t b;
    jwt_begin(&b, RS256, g_privkey);
    jwt_set(&b, "uid", uid);
    jwt_set(&b, "aud", server_id);
    jwt_set(&b, "op", "READ");
    jwt_set(&b, "file_id", file_id);
    jwt_set(&b, "iat", now());
    jwt_set(&b, "exp", now() + 60);
    out->jwt = jwt_finalize(&b);
    ss_info_t info;
    ss_registry_get(server_id, &info);
    out->server_addr = info.ss_client_addr;
    out->server_port = info.ss_client_port;
    out->file_id = file_id;
    return 0;
}
```

Other issuers differ only by `op` and target server (primary for WRITE/UNDO/REVERT/CREATE).

--------------------------------------------------------------------------------

## 9) Races and How We Prevent Them

- Socket ownership
  - Only the owning worker reads/writes/closes its fds. Handoffs happen once via acceptor → worker queue.
- ET + ONESHOT stalls
  - Every path drains to `EAGAIN` and rearms with the correct mask. Unit tests should force partial writes to verify rearm.
- STOP/session expiry vs inflight
  - `ns_conn.inflight` counts active requests; upon `F_STOP`/expiry, we reject new requests but keep the fd until `inflight==0` and outbox is drained.
- Bridge results after client disconnect
  - `pending_calls` removal and `g_fd_owner[fd]==INVALID` check cause us to drop late results safely.
- CREATE rollback
  - If placement select fails or primary `OP_SS_CREATE` returns error/timeout, respond with `SS_UNAVAILABLE` and optionally delete the catalog entry.
- DELETE consistency
  - Catalog and placement removed eagerly; SS deletes are best‑effort across replicas. Reconcile on next REGISTER/HEARTBEAT cleans stragglers.
- Metadata map races
  - Sharded RW locks ensure single‑writer per shard; caches updated under same lock to keep read paths consistent.
- Heartbeat flapping
  - Health computed via `now - last_seen <= timeout` with hysteresis window; promotions occur only on clear down state.
- MPSC queue safety
  - Single consumer per worker; per‑slot sequence numbers with acquire/release semantics; eventfd coalesces wakes (see mpsc_queue.md).

--------------------------------------------------------------------------------

## 10) Config, Logging, Error Codes

- Config knobs
  - Worker counts (client/SS), shards (default 1024), heartbeat timeout, promotion grace, pending‑call timeout, JWT expiry, queue cap.
- Logging
  - Per request: timestamp, side, opcode, corr_id, uid/server_id, file_id, src/dst, latency, result.
- Error codes
  - Use HLD table: OK, BAD_REQUEST, VERSION_UNSUPPORTED, UNAUTHORIZED, SESSION_EXPIRED, FORBIDDEN, NOT_FOUND, NAME_EXISTS, SS_UNAVAILABLE, STREAM_INTERRUPTED, EXECUTION_FAILED, INTERNAL_ERROR, NOT_IMPLEMENTED.

--------------------------------------------------------------------------------

## 11) Implementation Checklist (Chronological)

- Bootstrapping
  - Implement DS from ns_core_datastructures_and_apis.md; initialize shards/locks.
  - Implement mpsc queue (ns_lld/mpsc_queue.md) and simple frame builder/parser.
  - Wire up listeners, workers, acceptor; validate ET + ONESHOT loop and rearm.
- Core features
  - Users, catalog/ACL, placement, registry, caches.
  - Ticket issuers with JWT.
  - Bridging path and pending calls; SS control handlers (REGISTER/HEARTBEAT).
- Advanced
  - Promotions and reconcile; replica sync triggers.
  - EXECUTE fetch + run.
  - Thorough race testing: partial I/O, timeouts, STOP, disconnect during bridge.

This unified LLD is faithful to HLD and the prior NS LLD documents, but elevates clarity with concrete code where it matters: thread orchestration, epoll discipline, data structures, and end‑to‑end flows.

--------------------------------------------------------------------------------

## 12) Error Codes — Complete Enum (HLD + New)

Enum (wire‑level Status.error_code values)
```c
typedef enum NfsErrorCode {
    /* Success */
    OK = 0,

    /* Request/Protocol */
    BAD_REQUEST = 1001,
    VERSION_UNSUPPORTED = 1002,

    /* AuthZ/AuthN */
    UNAUTHORIZED = 1101,
    SESSION_EXPIRED = 1102,
    FORBIDDEN = 1103,

    /* Not found / conflicts */
    NOT_FOUND = 1204,
    NAME_EXISTS = 1205,
    FILE_LOCKED = 1210,
    CONFLICT = 1211,

    /* Storage server reachability/streaming */
    SS_UNAVAILABLE = 1301,
    STREAM_INTERRUPTED = 1302,

    /* New (this LLD): explicit bridge timeout */
    SS_TIMEOUT = 1303,

    /* Execution */
    EXECUTION_FAILED = 1401,

    /* Server internal / backpressure */
    INTERNAL_ERROR = 1500,
    /* New (this LLD): backpressure / queue full */
    BUSY = 1600,

    /* Capability */
    NOT_IMPLEMENTED = 1900
} NfsErrorCode;
```

New codes added in this LLD
- SS_TIMEOUT (1303): NS→SS bridged call exceeded its deadline; distinct from SS_UNAVAILABLE which can also denote selection failure.
- BUSY (1600): NS is applying backpressure (e.g., pending_calls limit or queue capacity exceeded). Caller should retry after backoff.

Notes
- These codes appear in `Status{error_code, error_message}` in every response payload. `F_ERROR` is set in the frame header when `error_code != 0`.
- Keep handler return values for send/serialization outcomes; client‑visible outcomes must be expressed via `Status.error_code`.
# NS Implementation Directory Structure (lean — max 5 headers, 5 sources)

Goal: keep it simple and balanced. At most 5 headers and 5 sources. Group related logic to avoid too many tiny files, but don’t create a monolith.

Lean layout (tree)
```
ns/
  include/ns/
    ns.h        // config knobs, wire errors enum, public types (FileSummary, PlacementPlan, Header, Status)
    ds.h        // ALL in‑memory DS: base maps/sets + sharded wrappers + modules (users, catalog+ACLs, placement, registry, pending, caches)
    net.h       // transport: frame header/CRC helpers, rx/tx structs, queue MPSC API, acceptor/worker/bridge types, ss_ring API
    policy.h    // placement selection + promotions; JWT ticket API
    log.h       // logging interface (macros + fmt helpers)

  src/ns/
    ns.c        // ns_init/ns_run; signal/shutdown; acceptor + workers + epoll loop; bridging entry points; ss_ring impl
    ds.c        // base maps/sets + sharded wrappers + all modules: users, catalog+ACLs, placement tables, registry, pending, caches
    net.c       // frame build/parse; rx_drain/tx_flush/rearm; MPSC queue; acceptor/worker glue; bridge plumbing
    policy.c    // placement_select_plan / ns_select_read_server / promotions; JWT mint helpers
    log.c       // logging impl (can be a thin shim around fprintf or a JSON logger)
```

Notes
- ns.h collects the public surface: config constants, error enum (HLD + new), wire types, and shared structs. Keep it focused and stable.
- ds.h centralizes all DS definitions and APIs. Modules (users, catalog, placement, registry, pending, caches) are implemented in ds.c to keep the count low.
- net.h/net.c contain everything around the transport/eventing: wire framing, epoll workers, acceptor, MPSC queue, and bridging + ss_ring structs.
- policy.h/policy.c hold selection + promotion logic and JWT helpers.
- log.h/log.c contain helper functions for logging.
