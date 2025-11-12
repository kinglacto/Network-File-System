Name Server (NS) — Final Low‑Level Design (LLD)
==============================================

This is the consolidated, production‑grade LLD for the Name Server. It merges and orders the prior docs:

- Threading + epoll model
- Data structures (maps/sets + sharded concurrency)
- Core control flows (Users, Catalog/ACL, Placement, Tickets, Bridging, SS Control)
- Replication + reconcile
- Logging, error handling, and configuration

The intent is that a junior engineer can implement the NS by following this document. Code is C‑style pseudocode/skeletons (not every detail), with exact DS and function names where it matters.

1) Overview & Ports
-------------------

- NS exposes two listeners
  - Client control: `0.0.0.0:7000`
  - SS control: `0.0.0.0:7001`
- Transport is raw TCP with a fixed 34‑byte header (see HLD.md). Payloads are protobuf v3.
- CorrId (UUIDv4) tracks request/response across components.

2) Threading Model & Main Orchestration
---------------------------------------

2.1 Threads and responsibilities

- Acceptor thread
  - Accepts on both listeners; classifies connections (CLIENT vs SS) by fd.
  - Hands off accepted sockets to worker pools via per‑worker MPSC queue + `eventfd` poke.

- Client‑NS worker pool (N1)
  - Owns client sockets; epoll ET with `EPOLLONESHOT`.
  - Handles: REGISTER, LOGIN, DISCONNECT, VIEW, INFO, LIST_USERS, ADD/REM_ACCESS, ticket issuance, bridged ops (CREATE/DELETE/EXEC fetch), name/placement cache reads.

- NS‑SS worker pool (N2)
  - Owns persistent SS control sockets; epoll ET.
  - Handles: SS_REGISTER, SS_HEARTBEAT, SS_FILE_UPDATE_NOTIFY, SS_CREATE/DELETE send/recv, SS_LIST_FILES, SS_FETCH_FILE (for EXEC), SS_SYNC_REQUEST/RESULT.
  - Maintains SS liveness and process‑wide `ss_live_vec` of healthy server_ids.

- No extra timer threads
  - Workers run periodic housekeeping (e.g., pending‑call timeouts) inside the main loop after each epoll cycle.

2.2 Constants and APIs used

```c
#define NS_EP_MAX_EVENTS    512
#define NS_LISTEN_BACKLOG   1024

/* APIs (from epoll_and_threading.md and DS LLD) */
int ns_init(void);
void ns_run(void);
void ns_shutdown(void);

void ns_handoff_fd(ns_worker_t *w, int fd, conn_kind_t kind);
void *ns_client_worker_main(void *arg);
void *ns_ss_worker_main(void *arg);
void ns_worker_add_fd(ns_worker_t *w, int fd, conn_kind_t kind);
void ns_handle_io(ns_worker_t *w, ns_conn_t *c, uint32_t evmask);
int  ns_queue_tx(ns_conn_t *c, const uint8_t *frame, uint32_t len);

uint32_t lb_pick(lb_state_t *s);

/* Housekeeping */
void pending_calls_sweep_timeouts(ns_worker_t *w);
```

2.3 Acceptor

```c
void *acceptor_main(void *arg) {
    int epfd = epoll_create1(0);

    struct epoll_event ev;
    memset(&ev, 0, sizeof(ev));
    ev.events = EPOLLIN | EPOLLEXCLUSIVE;
    ev.data.fd = lsn_cli;
    epoll_ctl(epfd, EPOLL_CTL_ADD, lsn_cli, &ev);

    ev.events = EPOLLIN | EPOLLEXCLUSIVE;
    ev.data.fd = lsn_ss;
    epoll_ctl(epfd, EPOLL_CTL_ADD, lsn_ss, &ev);

    for (;;) {
        struct epoll_event evs[NS_EP_MAX_EVENTS];
        int n = epoll_wait(epfd, evs, NS_EP_MAX_EVENTS, -1);

        for (int i = 0; i < n; i++) {
            int lsn = evs[i].data.fd;

            for (;;) {
                int fd = accept4(lsn, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
                if (fd < 0) {
                    break;
                }

                if (lsn == lsn_cli) {
                    uint32_t idx = lb_pick(&g_lb_clients);
                    ns_handoff_fd(&g_client_workers[idx], fd, CONN_CLIENT);
                } else {
                    uint32_t idx = lb_pick(&g_lb_ss);
                    ns_handoff_fd(&g_ss_workers[idx], fd, CONN_SS);
                }
            }
        }
    }
}
```

2.4 Worker main loop (shared structure)

```c
void *ns_client_worker_main(void *arg) {
    ns_worker_t *w = arg;
    for (;;) {
        struct epoll_event evs[NS_EP_MAX_EVENTS];
        int n = epoll_wait(w->epfd, evs, NS_EP_MAX_EVENTS, -1);

        for (int i = 0; i < n; i++) {
            if (evs[i].data.fd == w->eventfd) {
                drain_worker_queue(w);
                continue;
            }
            ns_conn_t *c = evs[i].data.ptr;
            handle_io(w, c, evs[i].events);
        }

        pending_calls_sweep_timeouts(w);
    }
}
```

2.5 IO handling (ET, one‑shot)

```c
static void handle_io(ns_worker_t *w, ns_conn_t *c, uint32_t ev) {
    if (ev & (EPOLLERR | EPOLLRDHUP | EPOLLHUP)) {
        schedule_close(c);
    } else {
        if (ev & EPOLLIN) {
            drain_reads(w, c);
        }
        if (ev & EPOLLOUT) {
            flush_writes(c);
        }
    }
    rearm_epoll(w, c);
}
```

Key rules
- Only the owning worker touches its sockets (read/write/epoll_ctl/close).
- Edge‑triggered epoll requires draining reads/writes to EAGAIN and explicit re‑arm with `EPOLLONESHOT`.

2.6 Races and prevention

- Socket ownership: ensured by worker assignment; no cross‑thread writes to sockets.
- STOP/session expiry: per‑fd `inflight` tracks CorrIds; no close until `inflight==0` and outbox drained.
- Bridging lifetime: `pending_calls` table (by call_id) + per‑SS `corr_map`; remove entries on completion/timeout/disconnect.
- Sharded DS: per‑shard RW lock avoids contention; reads take RD lock; writes take WR lock.

3) Epoll & Framing
-------------------

- ET + `EPOLLONESHOT` for all sockets; re‑arm after each event.
- Client/SS control sockets are non‑blocking; `TCP_NODELAY` optional.
- Frame header is 34 bytes as per HLD (Magic, Version, HeaderLen, Opcode, Flags, CorrId[16], PayloadLen, CRC32C).
- Receive loop logic: read header → validate → malloc/stack buffer for payload → read payload → verify CRC → dispatch by opcode.

Skeleton
```c
int drain_reads(ns_worker_t *w, ns_conn_t *c) {
    for (;;) {
        ssize_t n = read(c->fd, c->rx.buf, sizeof(c->rx.buf));
        if (n < 0 && errno == EAGAIN) {
            break;
        }
        if (n <= 0) {
            schedule_close(c);
            return -1;
        }
        while (rx_frame_ready(&c->rx)) {
            dispatch(w, c, &c->rx);
            reset_rx(&c->rx);
        }
    }
    return 0;
}
```

2.6 Orchestrator (init and run)
--------------------------------

```c
int ns_init(void) {
    /* create listeners lsn_cli, lsn_ss; set SO_REUSEADDR/PORT, bind, listen */
    /* initialize sharded DS and caches */
    /* initialize worker pools and load balancers g_lb_clients, g_lb_ss */
    return 0;
}

void ns_run(void) {
    /* spawn client workers */
    for (uint32_t i = 0; i < g_num_client_workers; i++) {
        pthread_create(&g_client_threads[i], NULL, ns_client_worker_main, &g_client_workers[i]);
    }
    /* spawn ss workers */
    for (uint32_t i = 0; i < g_num_ss_workers; i++) {
        pthread_create(&g_ss_threads[i], NULL, ns_ss_worker_main, &g_ss_workers[i]);
    }
    /* spawn acceptor */
    pthread_create(&g_acceptor_thread, NULL, acceptor_main, NULL);
    /* join */
    pthread_join(g_acceptor_thread, NULL);
    for (uint32_t i = 0; i < g_num_client_workers; i++) {
        pthread_join(g_client_threads[i], NULL);
    }
    for (uint32_t i = 0; i < g_num_ss_workers; i++) {
        pthread_join(g_ss_threads[i], NULL);
    }
}
```

4) Data Structures (DS)
-----------------------

We use production‑grade hash maps/sets with double hashing and sharded concurrency. Full DS LLD: `ns_lld/ns_datastructures_lld.md`.

Core types used here
- `map_str_u64_t`: name→id (users, files, name cache)
- `map_u64_ptr_t`: id→ptr (user_id→username*, file_id→file_meta*, server_id→ss_info*, server_id→u64set*)
- `map_u64_obj_t`: id→object by value (file_id→placement_entry, call_id→pending_call, file_id→PlacementPlan cache)
- `u64set_t`: ACL sets; reverse indices (server_id→{file_id})
- Sharded wrappers: `shmap_*` with one RW lock per shard; acquire exactly once per op.

Key process‑wide structures
- Users: `users_by_name (map_str_u64)`, `users_by_id (map_u64_ptr)`
- Catalog: `filenames (map_str_u64)`, `files_by_id (map_u64_ptr)`
- ACLs: in `file_meta { u64set readers, writers; owner_uid; }`
- Placement: `placement_by_file (map_u64_obj)`; reverse indices
  - `primary_index (map_u64_ptr server_id→u64set*)`
  - `replica_index (map_u64_ptr server_id→u64set*)`
  - `placement_cache (map_u64_obj file_id→PlacementPlan)`
- SS Registry: `servers (map_u64_ptr server_id→ss_info*)`; `ss_live_vec` + atomic RR cursors
- Pending calls: `pending_calls (map_u64_obj call_id→pending_call)`; per‑SS worker `corr_map (map_u64_ptr corr_hash→pending_ref)`
- Caches: `name_cache (map_str_u64)`, `placement_cache (map_u64_obj)`

5) Placement Policy (Round‑Robin, O(K))
---------------------------------------

We do not sort on every create. We maintain:
- `ss_live_vec`: array of healthy server_ids, updated on REGISTER/HEARTBEAT transitions.
- `rr_primary`: atomic round‑robin cursor.

Selection
1) Snapshot `ss_live_vec`. If empty → SS_UNAVAILABLE.
2) Primary: `i = fetch_add(rr_primary) % size;` scan forward (wrap) until a server passes health/capacity checks (heartbeat timeout, `free_bytes`, `busy`). If none → SS_UNAVAILABLE.
3) Replicas: continue scanning forward, skipping already chosen servers, select up to `min(desired_replicas, NS_MAX_REPLICAS)`.
4) Optional P2C: for each pick, probe 2 candidates derived from RR and choose lower `busy`/higher `free_bytes`.

6) Key APIs & Control Flows (0.X)
----------------------------------

Below we outline each API with the exact DS calls and logic. All map/set operations go through sharded wrappers (acquire shard lock once).

6.1 Users

- Register: ensure unique name (name→id), allocate id, insert name→id and id→name.
- Login: name→id; ENOENT on miss.
- List: iterate `users_by_id` shards and materialize list.
- Lookup id / Get name: single map lookup.

6.2 Catalog & ACL

- Create(filename, owner)
  1) `map_str_u64_get(filenames, name)` → NAME_EXISTS if present.
  2) New `file_id`, allocate `file_meta*` (init summary; `u64set_init` readers/writers; set owner).
  3) `map_str_u64_put(filenames, name, file_id)`; `map_u64_ptr_put(files_by_id, file_id, meta)`.
  4) `map_str_u64_put(name_cache, name, file_id)`.

- Delete(file_id)
  1) `map_u64_ptr_get(files_by_id, file_id, &meta)` → ENOENT if missing.
  2) `map_str_u64_del(filenames, meta->filename)`; `map_str_u64_del(name_cache, meta->filename)`.
  3) `map_u64_ptr_del(files_by_id, file_id)`; free `meta` and ACL sets.
  4) Placement cleanup (below) — delete on SS done via bridging and plan removal.

- By name(filename)
  1) Try `map_str_u64_get(name_cache, filename, &file_id)`.
  2) Else `map_str_u64_get(filenames, filename, &file_id)` → ENOENT on miss; then cache fill.
  3) Return `file_id` (call `summary` to fetch metadata).

- Summary(file_id)
  1) `map_u64_ptr_get(files_by_id, file_id, &meta)`; ENOENT on miss.
  2) Copy `meta->summary`.

- ACL grant/revoke/lists/is_owner/check_access
  - Grant: get meta; `u64set_add(writers)` if write; always `u64set_add(readers)`.
  - Revoke: get meta; `u64set_del` from both.
  - Lists: iterate sets; map `uid→name` via `users_by_id`.
  - Owner: compare `meta->acl.owner_uid`.
  - Check: owner OR reader/writer membership by operation.

6.3 Placement

- Select plan(file_id, desired_replicas)
  - Use round‑robin as defined in §5; validate health/capacity via `servers` map.

- Bind plan(file_id, plan)
  1) Under placement shard WR lock: try `map_u64_obj_get(placement_by_file, file_id, &old)`.
  2) Compute Δdel (old servers minus new), Δadd (new servers minus old) for primary and replicas.
  3) `map_u64_obj_put(placement_by_file, file_id, plan)`.
  4) For s in Δdel: `map_u64_ptr_get(primary/replica_index, s, &set)` → `u64set_del(set, file_id)`.
  5) For s in Δadd: ensure set exists (create if absent) → `u64set_add(set, file_id)`.
  6) `map_u64_obj_put(placement_cache, file_id, plan)`.
  - On create, Δdel is empty; you only add.

- Mutations
  - Add replica: get entry; ensure not present & `< NS_MAX_REPLICAS`; append; need_sync=1; put; add to replica_index; update cache.
  - Remove replica: get entry; filter out; put; remove from replica_index; update cache.
  - Set primary: get entry; swap primary; put; update primary_index sets; update cache.
  - Need sync: get entry; toggle need flag; put; update cache.

- Queries
  - Get plan: `map_u64_obj_get`.
  - Files by primary/replica: `map_u64_ptr_get(index, server_id, &set)` then iterate.
  - Expected for server: union of primary and replica sets.
  - Role of server: compare against primary/replicas; return 0/1/2.
  - Replica count: `entry.n_replicas`.

6.4 Tickets (JWT issuance)

- Common steps
  1) name→file_id via cache, then catalog.
  2) ACL check: owner/read for READ/STREAM/VIEW/LIST; owner/write for WRITE/UNDO/REVERT/CREATE.
  3) Placement/SS selection
     - READ/STREAM/VIEW/LIST → any healthy SS (prefer primary, else replica).
     - WRITE/UNDO/REVERT/CREATE → primary must be healthy; if not, attempt promotion then re‑read plan.
  4) Mint JWT with op, aud=`SS:<server_id>`, file_id, uid, iat/exp≤60s.
  5) Optional JTI anti‑replay cache insert.

- Issuers
  - read_ticket, stream_ticket: as above (READ/STREAM).
  - write_ticket(sentence_number): primary target.
  - undo_ticket: primary target.
  - checkpoint_*: create/revert (WRITE+primary), view/list (READ+any healthy SS).

6.5 Bridging (NS⇄SS)

- Submit
  1) Build protobuf payload for SS op.
  2) Allocate `call_id`; `map_u64_obj_put(pending_calls, call_id, pending)`.
  3) Send frame to SS with fresh `corr_id_ss`; in per‑SS `corr_map`, `map_u64_ptr_put(corr_hash, pending_ref)`.
  4) Backpressure: if `pending_calls` grows past cap, reject with BUSY.

- Response
  1) `map_u64_ptr_get/del(corr_map, corr_hash, &pending_ref)`.
  2) `map_u64_obj_get/del(pending_calls, call_id, &pending)`.
  3) Route to client via `origin_fd`/`origin_corr_id`; drop if client is gone.
  4) Timeout expiry via timerfd: sweep `pending_calls` and remove expired; respond with SS_UNAVAILABLE.

6.6 EXECUTE

- Resolve file_id; READ ACL.
- Select healthy SS; bridge OP_SS_FETCH_FILE; on result, run locally and return outputs.
- Enforce fetch size/timeout limits.

6.7 SS Control

- SS_REGISTER
  - If `requested_server_id==0` or unknown → assign id; else update existing.
  - Upsert `servers` with addresses/ports; set `last_seen_unix=now`; insert into/refresh `ss_live_vec`.
  - Kick off reconcile for this server (below).

- SS_HEARTBEAT
  - Update `servers[server_id]` telemetry and `last_seen_unix`.
  - If server flips health state (down→up/up→down), update `ss_live_vec`.
  - On down event: trigger immediate promotions (below).

- SS_FILE_UPDATE_NOTIFY
  - `files_by_id`: update `summary`.
  - For primary updates: trigger `SS_SYNC_REQUEST` to replicas (coalesce per file/replica).

- SS_LIST_FILES / SS_FETCH_FILE / SS_SYNC_REQUEST/RESULT
  - Use bridging flow; update placement/metadata on results as needed.

6.8 Replication & Reconcile

- Promotions (primary down)
  1) For files where down SS is primary (via primary_index), choose new primary via RR/P2C among healthy replicas.
  2) `placement_set_primary(file_id, new_primary)`; `placement_mark_need_sync(file_id, old_primary, true)`.

- Lazy replica healing
  - After a grace period, choose replacement replicas and `placement_add_replica` (RR/P2C); sync; remove stale replicas.

- Reconcile on REGISTER
  - Compute `E = expected_for_server(server_id)` from placement; `R = reported`.
  - For `E−R`: enqueue sync from primary.
  - For `R−E`: enqueue deletes on this server.

7) Bridging‑Aware CREATE/DELETE/EXEC Flows (End‑to‑End)
-------------------------------------------------------

- CREATE(filename)
  1) Catalog create (name→id, id→meta).
  2) Placement select (RR/P2C) and bind plan.
  3) Bridge OP_SS_CREATE to primary (track pending); fire‑and‑forget to replicas; reply to client on primary ACK.

- DELETE(filename)
  1) Resolve name→file_id; owner check.
  2) Ensure healthy primary or promote.
  3) Bridge OP_SS_DELETE to primary (pending → reply) and to replicas (fire‑and‑forget); remove catalog + placement entries; invalidate caches.

- EXECUTE(filename)
  - Resolve id; select SS (READ); bridge OP_SS_FETCH_FILE; run locally; return outputs.

8) Logging & Error Handling
---------------------------

- Per request: timestamp, side (NS/SS/Client), corr_id, opcode, uid/server_id, file_id, src/dst IP/port, latency, result.
- Error codes map to HLD (OK, BAD_REQUEST, UNAUTHORIZED, FORBIDDEN, NOT_FOUND, NAME_EXISTS, SS_UNAVAILABLE, INTERNAL_ERROR, NOT_IMPLEMENTED).
- Unknown error codes are surfaced safely to clients.

9) Configuration Knobs
----------------------

- Worker counts: N1 (client), N2 (SS).
- Shards: default 1024; runtime configurable.
- Heartbeat timeout; promotion grace; replica healing window.
- Placement thresholds: `BUSY_MAX`, `MIN_FILE_BYTES`.
- Pending calls limit; per‑call timeout.
- JWT expiry ≤ 60s; anti‑replay JTI cache TTL.

10) Appendix — Minimal API Signatures (Cross‑Ref)
-------------------------------------------------

- DS: `ns_lld/ns_datastructures_lld.md` (map/set APIs + sharded wrappers)
- Core flows: `ns_lld/ns_core_api_logical_flows.md` (exact DS calls per API)
- Threading data types: `ns_lld/epoll_and_threading.md` (ns_conn_t, ns_worker_t, worker_msg_t)

This LLD is intentionally explicit about responsibilities, DS operations, and control flow sequencing so that it can be translated into the NS implementation with minimal ambiguity and without re‑reading all source docs.
