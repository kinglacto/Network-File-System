# Name Server Low-Level Design

## 1. Scope & Goals
- Single authoritative process that exposes the Client control plane on `0.0.0.0:7000` and the Storage-Server (SS) control plane on `0.0.0.0:7001`.
- Maintains durable metadata: user registry, file catalog, ACLs, placements, statistics, and outstanding tickets.
- Issues protobuf-based tickets to authorize Client⇄SS data flows.
- Mediates CREATE/DELETE/EXEC and handles metadata refreshes by talking to SS control connections.
- Provides efficient (`O(1)` average) lookups for usernames and filenames to satisfy the “efficient search” requirement.

## 2. Process Model & Directories
- Single UNIX process written in C11, linked against `libnfsproto.a` for request encoding/decoding.
- Directory layout:
  - `name_server/bin/name_server`: executable.
  - `name_server/logs/ns.log`: rolling text log (JSON lines).
  - `name_server/data/ns_state.bin`: latest full snapshot of persistent state (protobuf `NsPersistentState`).
  - `name_server/data/ns_journal.log`: append-only WAL of metadata mutations for crash recovery.
  - `name_server/run/ns.pid`: PID file for supervision, plus UNIX domain socket for admin CLI (optional later).
- `NS_DATA_DIR` defaults to `name_server/data/` but can be overridden via env/CLI flag.

## 3. Threading & Worker Pools
### 3.1 Thread inventory
1. **Main thread**: parses CLI flags, initializes state, spawns worker threads, blocks on signal handler (`sigwait`).
2. **Acceptor thread**: owns both listening sockets (`client_listen_fd`, `ss_control_listen_fd`) and dispatches accepted sockets to worker pools.
3. **Client worker pool** (`N_c` threads, default 6): each worker drives an `epoll` loop and can multiplex many client FDs concurrently. Work items are limited to “add connection”, “send bytes”, and “shutdown”; RPC handling happens inline on the worker thread that owns the FD, so blocking NS→SS RPCs (CREATE/DELETE/METADATA/EXEC fetch) can head-of-line block other client sockets owned by that worker.
4. **SS worker pool** (`N_s` threads, default 2): identical structure for SS control FDs; handles register/heartbeat/list-files/metadata/fetch responses and routs results back to the originating client worker.
5. **Persistence thread**: consumes mutation events, writes to `ns_journal.log`, and refreshes `ns_state.bin` snapshots every X seconds or when `flush_now` flag is set.
6. **Maintenance thread**: runs periodic jobs (ticket GC, stale connection cleanup, heartbeat validation).

- Two arrays `client_workers[]` and `ss_workers[]`. Each worker keeps `epoll_fd`, `event_fd` (for wakeups), and an intrusive doubly linked list of owned connections; connections do not migrate between workers until close.
- Acceptor uses the **threshold doubling** strategy from `LLD_pointers.md` per pool:
  - Track `assigned_fds[pool_idx]` and threshold `T_pool` (start at 2).
  - When all workers reach `T_pool`, double the threshold.
- FD ownership never migrates between workers until close; cross-worker communication is avoided by keeping the whole RPC lifecycle on the owning worker.

### 3.3 Work queues
- `struct WorkItem` (shared header): `{ uint64_t id; enum WorkType type; uint32_t opcode; int src_worker; int dst_worker; int fd; nfs__status status; Nfs__Ticket ticket; Buffer payload; }`.
- Each worker owns `InboundQ` (mutex + condvar protected) for tasks it must perform, and `OutboundQ` for tasks destined to other workers. `eventfd` notifies the peer worker to wake its epoll loop when new work arrives.
- Client worker enqueues `{WORK_SS_REQUEST}` into the SS worker that owns the target SS FD. SS worker enqueues `{WORK_CLIENT_RESPONSE}` once a reply arrives.

### 3.4 Timeouts
- Client sessions: 30-minute absolute timeout from `OP_LOGIN`. Worker annotates `conn->login_expiry` and rejects new requests after expiry with `SESSION_EXPIRED`.
- SS heartbeats: expect `OP_SS_HEARTBEAT` at least every 5 seconds (configurable). Missed heartbeats beyond 3 intervals mark the server `UNAVAILABLE`.
- Ticket lifetime: ≤60 seconds, enforced by `expires_unix` within minted ticket; maintenance thread prunes stale issued tickets from cache to free memory.

## 4. Networking & Framing
### 4.1 Common framing
- Use the fixed 30-byte header described in HLD §1 (`NFS1` magic, version byte, opcode, flags, CorrId UUID, payload length).
- Implement `struct FrameDecoder` per FD with a two-stage state machine (`READ_HEADER`, `READ_PAYLOAD`). Buffer header in 30-byte array; once full, allocate payload buffer of `PayloadLen` bytes and read until complete.
- Each decoded payload is passed to protobuf-c generated functions, e.g. `nfs__view_req__unpack()`.

### 4.2 Client connection state
- `struct ClientConn` (per FD) includes: `fd`, `worker_id`, `state` (`CONNECTED`, `LOGGED_IN`, `READY`, `CLOSING`), `user_id`, `username[USERNAME_MAX]`, `login_expiry`, `last_seen`, `inflight_reqs` (hash keyed by CorrId), `write_buf`, and `pending_disconnect` flag.
- On `OP_LOGIN`, bind `user_id` to connection; reject duplicate login attempts on the same FD.
- `F_STOP` flag triggers graceful close after inflight requests drain.

### 4.3 SS control connection state
- `struct SsConn` captures `server_id`, `addr`, `last_heartbeat`, `capabilities`, `busy_count`, `files_served`, `expected_ops`. Stored in both global `servers_by_id` map and worker-local list (the owning worker handles that FD).
- First message must be `OP_SS_REGISTER`; until that arrives the connection remains in `CONNECTING` state.

## 5. Persistent Metadata Model
### 5.1 Protobuf snapshot structure
Define an internal protobuf (`ns_state.proto`, compiled into `libnsstate.a`) with:
```
message NsPersistentState {
  uint64 next_user_id = 1;
  uint64 next_file_id = 2;
  uint64 next_ticket_id = 3;
  repeated UserRecord users = 4;
  repeated FileRecord files = 5;
  repeated AccessRecord acls = 6;
}
message UserRecord { uint64 user_id = 1; string username = 2; }
message FileRecord {
  uint64 file_id = 1;
  string filename = 2;
  uint64 owner_user_id = 3;
  // reserved field 4 (legacy primary server id)
  // reserved field 5 (unused legacy field)
  nfs.FileSummary summary = 6; // reuse shared proto; **placements are runtime-only and not persisted**
}
message AccessRecord { uint64 file_id = 1; uint64 user_id = 2; bool can_write = 3; }
```
- Snapshot contains the authoritative user/file/ACL tables. `ns_state.bin` stores serialized `NsPersistentState`.
- WAL entries written to `ns_journal.log` encode single mutations as JSON lines `{"ts":..., "op":"add_user", ...}` to allow forward-compatible replay.

### 5.2 Recovery procedure
1. On boot, load `ns_state.bin` if present. Else initialize with empty tables and `next_* = 1`.
2. Replay `ns_journal.log` in order, applying each mutation (idempotent) onto in-memory tables.
3. **Storage-Server data and placements are not persisted.** `PersistentServer` entries are ignored; the authoritative
   view of live storage servers and file→server placements is rebuilt dynamically from `OP_SS_REGISTER` plus
   `OP_SS_LIST_FILES`/CREATE/DELETE. After restart, any file that lacks a live placement returns `SS_UNAVAILABLE` until
   a storage server re-registers with that mapping.
4. Truncate/rotate `ns_journal.log` once a fresh snapshot is written successfully.

## 6. In-memory Data Structures
- All tables stored in hash maps built with `uthash` for `O(1)` average operations.
  - `struct UserEntry { uint64_t user_id; char username[USERNAME_MAX]; UT_hash_handle by_id; UT_hash_handle by_name; }` (two hash heads for id and username).
  - `struct FileEntry { uint64_t file_id; char filename[FILENAME_MAX]; uint64_t owner_user_id; uint64_t version; Nfs__FileSummary summary; UT_hash_handle by_id; UT_hash_handle by_name; }`.
  - `struct AccessEntry { uint64_t file_id; uint64_t user_id; bool can_write; UT_hash_handle by_file; UT_hash_handle by_user; }`.
  - Runtime-only `NsFileLocation` hash map: `file_locations_by_id[file_id] -> server_id`. This lives outside the persistent catalog and is rebuilt whenever an SS registers (`OP_SS_LIST_FILES`) and whenever CREATE/DELETE succeed.
  - Runtime-only `NsActiveUser` hash: `active_users[user_id] -> NsConn*`, guarding single active login per account (enforced by connection address/port).
  - `struct TicketRecord { uuid_t corr_id; uint64_t file_id; uint64_t user_id; enum TicketType type; time_t expires_at; uint64_t version_hint; UT_hash_handle hh; }` (helps detect replay or double-issue).
- Synchronization model:
  - `pthread_rwlock_t state_lock` protects the persistent catalog (users/files/ACLs).
  - `pthread_mutex_t servers_mu` protects the runtime `NsServerConnInfo` list/hash, heartbeat metadata, and the `NsFileLocation` table.
  - `struct NsServerConnInfo { uint64_t server_id; char ss_client_addr[64]; uint32_t ss_client_port; char ss_control_addr[64]; uint32_t ss_control_port; uint64_t free_bytes; uint64_t busy; time_t last_heartbeat; bool healthy; ... }` entries are never persisted; they are recreated solely from live SS registrations and heartbeats.

## 7. Request Pipelines
| Opcode | Flow |
| --- | --- |
| `OP_REGISTER` | Client worker validates username uniqueness (`users_lock` shared). On success allocate new `user_id`, update in-memory table, append `add_user` journal entry, reply with `user_id`. |
| `OP_LOGIN` | Validate username exists; reject if `user_id` already has an active session (based on the peer IP/port recorded in `NsActiveUser`, returning `ALREADY_LOGGED_IN`). Otherwise bind connection to `user_id`, stamp `login_expiry`, record the session in `active_users`, reply with expiry. |
| `OP_VIEW` | Determine scope via flags. Build file list from catalog: `VIEW_ALL` uses all filenames, otherwise filter by ACL table + ownership. Responses are assembled on demand from the catalog tables. |
| `OP_INFO` | Lookup `FileEntry` by filename. First consult the Info-cache (LRU, §10) to serve recent responses without rehydrating ACLs. On miss, gather `summary` + ACL lists (`readers`, `writers`), respond, and populate the cache; invalidate entries whenever ACLs or metadata change. |
| `OP_LIST_USERS` | Iterate `UserEntry` hash into response; consider pagination (not required now). |
| `OP_ADD_ACCESS`/`OP_REM_ACCESS` | Validate requester owns file. Update `AccessEntry` table (insert or toggle `can_write`). Journal the change. |
| `OP_CREATE` | Choose target SS via placement policy (see §8). Allocate `file_id`, insert `FileEntry` with blank summary, mark owner. Build `SsCreateReq` payload, enqueue work for SS worker owning that server’s FD. Upon success, persist `FileEntry`, respond with `file_id`. On failure, roll back metadata and surface error code. |
| `OP_DELETE` | Similar to CREATE: confirm owner, pick hosting SS, send `OP_SS_DELETE`, update placements & ACLs on success. |
| `OP_READ/WRITE/STREAM/UNDO/CHECKPOINT tickets` | Validate ACLs (owner or explicit), check file health, select the primary server via placement data. Build `Ticket` with `expires_unix=now+60`, `version` from `FileEntry`, `operation` string. Cache ticket in `TicketRecord` for auditing. |
| `OP_EXECUTE` | Lookup `file_id`, pick healthy SS, send `OP_SS_FETCH_FILE` via SS worker, stream into temp file under `/tmp/ns_exec_<corrid>`. Run `sh -c` on contents; execution is intentionally **unsandboxed and not time-limited** per TA guidance. Capture stdout/stderr, reply to client, delete temp file. |
| Admin responses (`OP_DISCONNECT`, `F_STOP`) | Mark connection closing and drop after inflight requests finish. |

## 8. Storage-Server Selection
### 8.1 Placement policy
- Maintain `servers_by_id` with live metrics from heartbeats.
- On `CREATE`, pick the healthiest server using weighted score: `score = free_bytes_weight * free_bytes + busy_weight * (max_busy - busy)`; optionally ensure even distribution.

### 8.2 Heartbeat handling
- SS worker decodes `SsHeartbeat`; updates `ServerEntry.free_bytes`, `busy`, `last_heartbeat`. Missing heartbeats escalate `health` to `SS_UNAVAILABLE` and cause new ticket issuance to skip that server. If server recovers, `health` flips to `SS_HEALTHY` once `OP_SS_REGISTER`/heartbeat arrives.

### 8.3 SS registration handshake
1. SS connects; SS worker keeps the FD in `CONNECTING` state until `OP_SS_REGISTER` arrives.
2. Parse `SsRegisterReq`. The SS **must** set `server_id = 0`. The NS ignores any non-zero value.
3. NS assigns a fresh `server_id = next_server_id` for **every** successful registration. `next_server_id` is a
   runtime-only counter that starts at `1` every time the Name Server boots and is not persisted. The assigned id is
   returned via `SsRegisterResp.assigned_server_id`, and the `{server_id, ss_client_addr, ss_client_port,
   ss_control_addr, ss_control_port}` tuple is recorded only in RAM (`NsServerConnInfo`). Storage servers must expose a
   unique client endpoint; if an SS reports a wildcard address (e.g. `0.0.0.0`/`::`), the NS substitutes the peer IP
   from the control socket so that tickets always reference a routable address. Losing the NS clears these mappings, so
   every SS must re-register on restart to obtain a new id.
4. Immediately after registration, NS issues `OP_SS_LIST_FILES` to the new server to obtain its full `FileSummary` list
   and reconcile it with the file catalog (adding unknown files if allowed). Each reported `file_id` is bound to the
   freshly assigned `server_id` in the runtime `file_locations` hash. CREATE and DELETE operations update this hash on
   success; if no placement is recorded for a file, subsequent tickets return `ERR_SS_UNAVAILABLE` until some SS
   advertises ownership again.

### 8.4 Metadata updates
- After each SS `OP_SS_FILE_UPDATE_NOTIFY`, locate `FileEntry`, update `summary`/`version`, and touch `last_access`.
- On-demand metadata fetch via `OP_SS_FILE_METADATA_REQUEST` when NS detects stale or missing info (e.g., after server restart).

## 9. Ticket Issuance & Validation
- `struct TicketContext` stores minted tickets hashed by CorrId for 60 seconds for audit and potential revocation.
- Ticket builder fields:
  - `server_addr`/`port`: from selected `ServerEntry`.
  - `file_id`: from catalog.
  - `user_id`: bound to client connection.
  - `server_id`: target SS id.
  - `version`: from `FileEntry.version` (0 if unknown).
  - `operation`: literal (READ/WRITE/STREAM/UNDO/CHECKPOINT*).
  - `expires_unix`: `now + 60`. Maintenance thread prunes expired entries.
- Tickets do not require storing the serialized bytes; we send the payload immediately and optionally keep a copy for logging.

## 10. Search Strategy
- Filename and username lookups rely on hash maps (O(1)).
- `VIEW` responses are assembled directly from the catalog/ACL tables each time they are requested. `INFO` requests are backed by a 128-entry LRU cache (TTL ≈30 s) that stores immutable snapshots of `FileSummary` + ACL enumerations. Hits bypass the ACL scan; cache entries are invalidated whenever metadata changes (SS notify/metadata fetch), ACL mutations, or deletions occur. This satisfies the “efficient search + caching” requirement while keeping correctness via aggressive invalidation.

## 11. Logging & Diagnostics
- The logger mirrors to stdout and to `logs/ns.log` with a mutex-protected FILE backend. `NS_LOG_PERSISTENT` (compile-time macro) controls whether the log file is truncated on startup; at runtime the `NS_LOG_PERSISTENT` env var (`0`/`1`) overrides it.
- Setting `VERBOSE_DEBUGGING=1` before launching the NS enables per-frame header/payload dumps and enriched ticket lines (`operation`, `file_id`, `server_id`, `addr:port`, `version`). With the flag unset the NS sticks to concise INFO/WARN lines without payload/header prints.
- Each RX/TX still records opcode name/hex, corr_id, peer/local addresses, user/file/server hints, and status code.
- Metrics export is in-memory only for now (no HTTP); counters track active clients/SS, issued tickets by op, heartbeat health, queue lengths, and persistence lag.

## 12. Error Handling Strategy
- Central `ns_error.h` enumerates codes mirroring spec (§6). Map internal failures to appropriate code before responding.
- Validation ordering per request: (1) session/auth checks → (2) argument sanity (non-empty filename, ascii) → (3) ACL/placement checks → (4) dispatch.
- Unknown opcodes or unsupported flags respond with `NOT_IMPLEMENTED`.
- Any uncaught exception route sends `INTERNAL_ERROR` and closes connection conservatively.

## 13. EXEC Workflow
1. Client worker receives `OP_EXECUTE{filename}`.
2. Resolve file and ensure read access.
3. Pick healthy SS hosting file, request content via SS worker using `OP_SS_FETCH_FILE`.
4. SS worker streams chunks; data writer writes into temporary swap file under `name_server/tmp/<corrid>.txt`.
5. After fetch completes, spawn child process executing `/bin/sh -c <file>` without additional sandboxing or enforced timeout (per TA guidance). Capture stdout/stderr using pipes.
6. Send `ExecResp` with captured buffers, delete temp file, audit log the command.

## 14. Initialization & Shutdown
- **Startup sequence**:
  1. Create directories (`data`, `logs`, `run`).
  2. Initialize locks, hash tables, work queues, thread pools.
  3. Load persistent state + replay journal.
  4. Bind listening sockets; set `SO_REUSEPORT`, `SO_KEEPALIVE`.
  5. Spawn worker, persistence, maintenance threads, then acceptor.
- **Shutdown** (SIGINT/SIGTERM):
  1. Set global `shutting_down` flag.
  2. Stop acceptor, close listen sockets.
  3. Notify workers via `eventfd` to drop loops after pending work drains.
  4. Flush persistence queue, write final snapshot, fsync logs.
  5. Join threads and remove PID file.

## 15. Future Extensibility Hooks
- Additional durability features (e.g., richer checkpoint policies or sharding) can reuse the existing metadata scaffolding without altering client-visible protocols.
- Admin CLI (UNIX socket) can reuse worker queues to inject commands (e.g., trigger resync, dump catalog, adjust logging level) without new networking primitives.
- Observability: integration with eBPF or Prometheus exporters can read metrics snapshot without blocking worker threads.
