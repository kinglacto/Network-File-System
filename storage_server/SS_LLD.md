# Storage Server Low‑Level Design (SS_LLD)

Scope: This document specifies the Storage Server (SS) design. It is authoritative for the SS implementation and aligns with HLD and LLD_pointers transport and opcode contracts. There is no ambiguity or optional behavior in this document.

Key compliance anchors
- Transport/wire: 34‑byte header, protobuf v3, assigned opcodes, CorrId semantics.
- Security: JWT tickets minted by the Name Server (NS). SS validates signature and claims.
- Client⇄SS data plane: exactly 1 operation per TCP connection; SS closes on terminal response.
- SS⇄SS replication: exactly 1 operation per TCP connection; SS closes on terminal response.
- Concurrency: sentence‑level exclusive locks; reads always allowed.
 - Logging: required. Include timestamp, role, corr_id, opcode, user, file_id, server_id, source IP/port, destination IP/port, latency, result. Persist to disk under `logs/` only.
- Error codes: use existing codes. If a new code is needed, it is requested for manual addition before use.

## 1) Process Model & Listeners

- Single process per SS instance.
- Two TCP listeners (ports configurable):
  - SS‑Client listener (default 7200) handles Client data ops and SS→SS sync pulls.
  - SS‑Control listener (default 7201) handles persistent control channel with NS.
- Client⇄SS: exactly 1 operation per TCP connection; SS closes after final response.
- SS⇄SS: exactly 1 operation per TCP connection; SS closes after final response.

## 2) On‑Disk Layout

Root directory: `/var/ss/data`.

Global files in root
- `files.json` (JSON): persistent mapping of file_id to filename. A single JSON object maps decimal string file_id to filename.
- `server.meta` (JSON): stores `{ server_id: u64, free_bytes: u64, files_count: u64, busy: u64 }`. Update on startup and every heartbeat.
- `logs/`: directory for structured logs.

Per‑file directory: `/var/ss/data/<file_id>/`
- `original.txt`: immutable initial content (UTF‑8). Reads/streams are reconstructed by traversing the piece tree and reading from `original.txt` and `append.txt` according to each piece’s buffer.
- `append.txt`: append‑only store for all newly created sentence bodies (UTF‑8). Contains only sentence body bytes (no delimiters). Never truncated except by compaction/reset workflows.
- `.metadata`: metadata file for this file_id with fields `{ file_id, filename, owner, size_bytes, word_count, char_count, created_unix, updated_unix, last_access_unix, version }`. No ACLs stored here.
- `.journal`: stores exactly the latest change sufficient to UNDO (see §9). Durable and fsynced on commit and undo.
- `.ptree`: compact in‑order snapshot of the current piece tree. Persist `.ptree` after every commit, undo, replication pull, revert, and compaction. On startup, the SS MUST load `.ptree`; if missing or corrupt, it MUST rebuild a tree by parsing `original.txt` (treating `append.txt` bytes as unreferenced), persist a fresh `.ptree`, and continue.
- `checkpoints/`: snapshot files by tag, named `checkpoints/<tag>.snap`.

Atomicity & durability
- Never mutate `original.txt` during normal edits; only append sentence bodies to `append.txt` and update the in‑memory tree.
- Commit order for edits: append to `append.txt` → fsync → write `.journal` undo record → apply tree mutation in memory → rewrite `.ptree` → fsync. Details in §9.
- `.journal` always contains exactly the latest change (or is empty). It is overwritten atomically and fsynced on commit and undo.

## 3) Threading Model

- One acceptor thread for both listeners; N worker threads with epoll using EPOLLIN only.
- Each worker owns its accepted sockets and processes them synchronously within its event loop.
- Non‑blocking writes: perform write loops. If a write returns `EAGAIN`, retry on the next loop iteration. EPOLLOUT is not enabled.
- Acceptor assigns fds to workers in round‑robin; the owning worker holds the fd. 
- Busy metric: atomic counter of active data ops on the SS‑Client listener (increment after JWT validation and before processing; decrement on terminal response and close). Included in heartbeats to NS and recorded in `server.meta`.
- Session routing: track `(fd, CorrId) → write_session_state`. All WRITE_BEGIN/APPLY/COMMIT frames for a given fd reuse the same CorrId.

## 4) In‑Memory Structures (Piece‑Tree)

NOTE: We model the file as an order‑statistics Red‑Black piece‑tree with exactly one sentence per leaf. All public indices are 1‑based sentence numbers.

4.1 Structures and caches
- Piece‑tree `root` per file (order‑statistics RB tree). The tree is built on demand from `.ptree` and kept resident while any write sessions or locks exist.
- Lock table `locks: (file_id, node_id) → { fd, CorrId, start_ts_unix, timeout_ms }` for sentence‑exclusive locks.
- Write sessions `sessions: (fd, CorrId) → { file_id, anchor_node_ptr, anchor_node_id, session_buffer }`.

4.2 Buffers
- `BufferId`: `ORIG=0`, `APPEND=1`.
- Both buffers are treated as immutable byte arrays. `append.txt` only grows; compaction rewrites `original.txt` and clears `append.txt` (see §10).

4.3 Sentence piece (leaf payload)
- Piece fields (closed byte offsets; body excludes delimiter):
  - `buf: u8` (0=ORIG, 1=APPEND)
  - `start: u64` (inclusive)
  - `end: u64` (inclusive)
  - `delim: u8` ('.'|'!'|'?'|0 where 0 means EOF)

4.4 Tree node (order‑statistics RB tree)
- Node fields: `Piece p; Node *left, *right, *parent; bool red; uint32_t size; uint64_t node_id;`
- `node_id` is a monotonically increasing per‑file identifier assigned when the node is created. It is not persisted across process restarts but remains stable for the lifetime of the in‑memory tree. Lookup by `node_id` is O(N) via in‑order walk.
- Maintain standard RB invariants; `size` = subtree sentence count for `select_kth` and `rank_of`.

4.5 Locking model (node‑id authoritative)
- NEVER use `sentence_index` for critical operations. It is a transient, shifting view.
- Lock key: `(file_id, node_id)` captured at WRITE_BEGIN. Use the index `k` only once to locate the node: `node = select_kth(root, k)`. From then on, refer to `node_id` only.
- The session captures `anchor_node_ptr` and `anchor_node_id` and obtains the lock on `(file_id, anchor_node_id)`. Idle timeout aborts the session and releases the lock.

4.6 PT core APIs (internal)
- `select_kth(root, k) -> Node*` (O(log N))
- `rank_of(node) -> k` (O(log N))
- `find_by_node_id(root, id) -> Node*` (O(N) in‑order traversal)
- `replace_by_node_id(root, node_id, newText)` → deletes the node identified by `node_id` and inserts `K` new nodes parsed from `newText` (K≥0)
- `save_snapshot(path)` / `load_snapshot(path)` → serialize/restore `.ptree` as in §9.4 (REQUIRED)

4.7 Node identity and session fallback
- On WRITE_BEGIN, capture both `anchor_node_ptr` and `anchor_node_id = node->node_id` in the session.
- During COMMIT, if `anchor_node_ptr` is no longer valid (e.g., tree was rebuilt for maintenance), attempt `find_by_node_id(anchor_node_id)` and use that pointer.
- Tree lifetime is pinned while any write sessions exist for the file; maintenance tasks (compaction, rebuild, UNDO) MUST NOT rebuild the tree during active sessions. Therefore, `anchor_node_ptr` remains valid; `node_id` is retained as a defensive fallback.

## 5) Tokenization & Sentence Indexing

Delimiter rules are exact to the specification:
- Boundary on any of `.`, `!`, `?` every time they appear (even mid‑word).
- A sentence’s body excludes its following delimiter.
- Spaces immediately after a delimiter belong to the next sentence.
- Byte offsets are inclusive at both ends for bodies; we store the following delimiter as metadata.
- If the file does NOT end with a delimiter, the last sentence’s `delim = EOF (0)`; consecutive delimiters produce empty sentences between them and are allowed.

Initial tree build on `original.txt`
1) Scan bytes. Maintain `prev_delim_pos = -1` initially.
2) On encountering a delimiter at position `d`, emit a piece `[prev_delim_pos+1, d-1]` with `delim = text[d]` and set `prev_delim_pos = d`.
3) After EOF, if `prev_delim_pos < last_index`, emit a final piece `[prev_delim_pos+1, last_index]` with `delim = EOF`.
4) Build a perfectly balanced RB tree from the emitted pieces and compute `size` aggregates.

## 6) Control Plane (NS⇄SS)

- OP_SS_REGISTER: on boot, connect and register. Provide SS‑Client and SS‑Control addresses and ports, and current catalog summary from `.metadata` and `files.json`. If `server_id` is persisted in `server.meta`, include it; otherwise omit. Receive and accept the `server_id` assigned by NS.
- OP_SS_HEARTBEAT: send every 5 seconds with `{server_id, free_bytes, files_count, busy}`. NS marks down after 3 misses. Persist these values to `server.meta` on send.
- OP_SS_CREATE: create a new per‑file directory `<file_id>`; initialize: `original.txt` empty; `append.txt` empty; `.metadata` `{ file_id, filename, owner, size_bytes=0, word_count=0, char_count=0, created_unix=now, updated_unix=now, last_access_unix=now, version=1 }`; `.journal` empty; `checkpoints/` directory created. Update `/var/ss/data/files.json` under `files_json_lock` by read‑modify‑write (open, read, truncate, write full JSON, fsync). Respond with success.
- OP_SS_DELETE: remove `<file_id>/` when there are no active sessions or locks. If present, respond FILE_LOCKED or CONFLICT. Update `/var/ss/data/files.json` under `files_json_lock` by read‑modify‑write (open, read, truncate, write full JSON, fsync). Respond with success.
- OP_SS_LIST_FILES: return summaries derived from `.metadata` across all `<file_id>/` directories.
- OP_SS_FETCH_FILE: stream the materialized file by traversing PT leaves and reading inclusive ranges from `original.txt` and `append.txt`, chunked up to 65,536 bytes, then a terminal Done frame with `version`.
- OP_SS_FILE_METADATA_REQUEST/RESP: respond with the current `FileSummary` from `.metadata`.
- OP_SS_FILE_UPDATE_NOTIFY (SS→NS): after every write, undo, or checkpoint revert, send updated summary.
- OP_SS_SYNC_REQUEST (NS→Replica SS): handled as replication orchestration.

## 7) Data Plane (Client⇄SS)

7.1 READ (OP_CLIENT_READ)

Ephemeral TCP connection per operation. JWT validation is required for all data plane requests.

- Validate JWT (issuer, signature, expiration, audience equals `SS:<server_id>`, operation READ, `file_id` matches).
- Acquire `file_guard[file_id]` in shared mode. If an in‑memory tree exists, use it; otherwise, load from `.ptree`. If `.ptree` is missing/corrupt, rebuild from `original.txt`, persist `.ptree`, then continue.
- Materialize by in‑order traversal: for each leaf, read from the buffer indicated by `piece.buf` using `[start..end]` and then append the delimiter if not EOF. Chunk responses up to 65,536 bytes. Send `ReadDone{status=OK, version}` and close. Release `file_guard`.

7.2 STREAM (OP_CLIENT_STREAM)
- Validate JWT (operation STREAM).
- Tokenize using PT traversal. Emit `ClientStreamWord{word}` every 100 milliseconds in file order. On completion, send `ClientStreamDone{status=OK, version}` and close. If the process dies mid‑stream, the client experiences a socket close and reports STREAM_INTERRUPTED.

7.3 WRITE (BEGIN/APPLY/COMMIT)
- BEGIN (OP_CLIENT_WRITE_BEGIN):
  1) Validate JWT (operation WRITE) and `file_id`. If `expected_version` is non‑zero and differs from current `.metadata.version`, respond CONFLICT.
  2) Ensure CorrId discipline: this connection’s CorrId becomes the session CorrId; verify not already used for another operation on this fd.
  3) Resolve the public `sentence_index` to a node by `select_kth(root, k)`; do not retain `k` beyond this step.
  4) Capture `anchor_node_ptr` and `anchor_node_id = node->node_id`. Acquire lock on `(file_id, anchor_node_id)`; on contention, respond FILE_LOCKED.
  5) Initialize write session state `{ file_id, anchor_node_ptr, anchor_node_id, session_buffer}`.
  6) Respond with OK.
- APPLY (OP_CLIENT_WRITE_APPLY):
  - Receive `<word_index, content>` and update `session_buffer` with an O(N) algorithm: copy words up to `word_index‑1`, append `content`, copy remaining words. If `.`, `!`, `?` appear in `content`.
  - Respond with OK.
- COMMIT (OP_CLIENT_WRITE_COMMIT):
  1) Acquire `file_guard[file_id]` in exclusive mode.
  2) Resolve anchor: prefer `anchor_node_ptr`; if invalid, try `find_by_node_id(root, anchor_node_id)` (O(N)). If both fail, respond `CONFLICT` (session invalidated) and abort.
  3) Parse `session_buffer` into new sentences using the delimiter rules in §5, producing K sentences with bodies and delimiters.
  4) For each new sentence body: append raw bytes to `append.txt`; record offsets; fsync `append.txt` when all appends for this commit are written.
  5) Write `.journal` undo record in PREPARED state describing this replacement (see §9.1): includes the single `before` piece that will be removed and the K `after` pieces (buffer/offset/len/delim), plus `append_size_at_commit`. Do not include indices. Fsync `.journal`.
  6) Apply the tree mutation in memory: delete the anchor node and insert the K new sentence pieces immediately at the anchor’s position in in‑order sequence. Update RB invariants, `size`, and assign fresh `node_id`s for new nodes.
  7) Update `.metadata` counts, timestamps, increment `version`. Fsync.
  8) Persist `.ptree` snapshot (see §9.4) and fsync. Do NOT mutate `original.txt` here.
  9) Flip `.journal` state to COMMITTED (see §9.2) and fsync.
  10) Release `file_guard[file_id]`; release the sentence lock; clear session state. Send `OP_SS_FILE_UPDATE_NOTIFY` to NS and respond `{status=OK, new_version}`; close the socket.

7.4 UNDO (OP_CLIENT_UNDO)
- Validate JWT (operation UNDO). If there are active WRITE sessions or sentence locks on this file, respond `FILE_LOCKED`.
- Load `.journal`; if empty or not for this `file_id`, respond `CONFLICT`.
- Acquire `file_guard[file_id]` in exclusive mode.
- Apply inverse of the last change in the piece‑tree only: remove the `after` K pieces at position `k` and insert the single `before` piece; do not modify `append.txt` (unreferenced bytes are acceptable).
- Persist `.ptree` snapshot; overwrite `.journal` with the inverse record (swap before/after) and fsync.
- Increment `version`, update `.metadata` timestamps and counts, fsync; release `file_guard[file_id]`. Notify NS, respond `{new_version}` and close.

7.5 CHECKPOINTS
- CREATE (OP_CLIENT_CHECKPOINT_CREATE): validate JWT, acquire `file_guard[file_id]` in exclusive mode, materialize the complete file by PT traversal by truncating and writing `checkpoints/<tag>.snap`, fsync, update `.metadata.updated_unix`, release `file_guard[file_id]`, respond OK.
- VIEW (OP_CLIENT_CHECKPOINT_VIEW): validate JWT, stream `checkpoints/<tag>.snap` in chunks up to 65,536 bytes, then `ClientCheckpointViewDone{status=OK, version}`.
- REVERT (OP_CLIENT_CHECKPOINT_REVERT): validate JWT, acquire `file_guard[file_id]` in exclusive mode, truncate and write `original.txt` from snapshot; truncate `append.txt`; clear `.journal`; increment `version`; update `.metadata`; fsync; persist an all‑original `.ptree` snapshot; release `file_guard[file_id]`; notify NS; respond `{status=OK, new_version}`.
- LIST (OP_CLIENT_CHECKPOINT_LIST): validate JWT; enumerate `checkpoints/` and respond with tags.

## 8) Replication (SS⇄SS)

- On `OP_SS_SYNC_REQUEST` from NS, Replica SS uses the provided SYNC ticket to open an SS‑Client connection to the Primary and send `OP_SS_SYNC_PULL{jwt, file_id}`.
- Primary sends exactly one metadata frame first: `SsSyncPullMeta{summary}` with `F_RESP|F_MORE`, then streams `SsSyncPullChunk{data}` frames with `F_RESP|F_MORE`, and finally sends `SsSyncPullDone{status, version}` with `F_RESP`.
- Replica acquires `file_guard[file_id]` in exclusive mode, truncates and writes `original.txt` with streamed bytes, truncates `append.txt`, resets `.journal`, writes `.metadata` using fields from `summary` (including `version`), fsyncs, saves an all‑original `.ptree` snapshot, and releases `file_guard[file_id]`.
- Respond to NS with `OP_SS_SYNC_RESULT{success=true, new_version=summary.version}` and send `OP_SS_FILE_UPDATE_NOTIFY`.

## 9) Journaling/UNDO & Crash Recovery

9.1 Journal record format (latest change only)
- Purpose: enable a single‑step UNDO of the latest commit without reading/modifying `append.txt`.
- File layout:
  - Header: `magic = "JNL1" (4 bytes)`, `state: u8` (`0=EMPTY`, `1=PREPARED`, `2=COMMITTED`), `reserved: 3 bytes`.
  - Body fields (little‑endian):
    - `file_id: u64`
    - `prior_version: u64`
    - `ts_unix: i64`
    - `uid: u64` (user id who committed)
    - `before: DiskPiece` (see §9.6 format; single sentence piece removed)
    - `after_count: u32`
    - `after[after_count]: DiskPiece[]` (the K pieces inserted)
    - `append_size_at_commit: u64` (file size of `append.txt` after appends; used to ignore trailing garbage if any)

9.2 Commit sequence & fsync ordering (crash‑aware)
- Steps under exclusive `file_guard[file_id]`:
  1) Append all new sentence bodies to `append.txt`; `fsync(append.txt)`.
  2) Write `.journal` with `state=PREPARED` containing the undo record (fields in §9.1); `fsync(.journal)`.
  3) Apply in‑memory tree mutation (delete anchor, insert K pieces) and update RB metadata.
  4) Update `.metadata` (counts/timestamps/version) and `fsync`.
  5) Persist `.ptree` snapshot and `fsync`.
  6) Overwrite `.journal` header `state=COMMITTED` and `fsync`.

Crash windows and effects:
- Crash before (1): nothing changed; `.journal` missing or `EMPTY`.
- Crash after (1) but before (2): stray bytes in `append.txt` not referenced; `.journal` missing; tree/ptree untouched.
- Crash after (2) but before (5): `.journal=PREPARED`; tree/ptree not updated. On startup, we IGNORE `PREPARED` (not committed) and keep current `.ptree` state; UNDO is unavailable for this partial change.
- Crash after (5) but before (6): tree and `.ptree` reflect the new state; `.journal` still `PREPARED`. On startup, we load `.ptree` and ignore `.journal` for recovery. UNDO works if the user invokes it, but we first flip `state` to `COMMITTED` during the next maintenance pass or prior to executing UNDO.
- Crash after (6): fully committed; `.ptree` and `.journal` consistent.

9.3 Startup behavior
- On startup, the SS MUST load `.ptree` to reconstruct the tree; `.journal` is not applied as a recovery log.
- If `.ptree` is missing or corrupt, rebuild a tree by parsing `original.txt` (edits not visible), persist a fresh `.ptree`, and continue. `.journal` is ignored for recovery.
- If `.journal.state == PREPARED`, it is considered incomplete and ignored for recovery; it will be overwritten on the next commit/undo.

9.4 UNDO semantics (user command)
- Preconditions: no active sentence locks or write sessions for the file (else `FILE_LOCKED`). `.journal.state == COMMITTED` and `file_id` must match.
- Steps under exclusive `file_guard[file_id]`:
  1) Locate the exact `after` K pieces by matching each `(buf,start,end,delim)` tuple via in‑order traversal; remove them; then insert the single `before` piece at that location. Update RB invariants and `size`.
  2) Increment `version`, update timestamps/derived counts in `.metadata`; `fsync`.
  3) Persist `.ptree` and `fsync`.
  4) Overwrite `.journal` with the inverse record (swap before/after), set `state=COMMITTED`, and `fsync`. This makes repeated UNDO toggle the same two states idempotently.

9.5 DiskPiece serialization (`.ptree` and `.journal`)
- Fixed record:
  - `buf: u8` (0/1)
  - `delim: u8` ('.'|'!'|'?'|0)
  - `reserved: u16 = 0`
  - `start: u64` (inclusive)
  - `end: u64` (inclusive)


9.6 `.ptree` snapshot serialization
- Header: magic `"PT01"`, `node_count: u64`, `append_size: u64`.
- Body: in‑order list of fixed records:
  - `buf: u8`, `delim: u8`, `reserved: u16=0`, `start: u64`, `end: u64`.
- Load by rebuilding a perfectly balanced tree from the list; compute `size` by post‑order.

## 10) Compaction/Rebuild

Compaction folds `append.txt` into `original.txt` to keep append bounded and the piece tree compact.

- Trigger: fixed cadence and thresholds (implementation-defined). Compaction MUST NOT run if the file has active sentence locks or write sessions.
- Process:
  1) Acquire `file_guard[file_id]` in exclusive mode.
  2) Materialize the full file by PT traversal and write to `original.txt` (truncate then write), appending delimiters for all non‑EOF pieces; fsync.
  3) Truncate `append.txt` to empty; fsync.
  4) Update `.metadata` timestamps and derived counts; fsync. Version does not change during compaction.
  5) Persist an all‑original `.ptree` snapshot. Release `file_guard[file_id]`. Discard in‑memory tree; it is rebuilt on demand.

## 11) Logging, Metrics & Heartbeats

Per request log line: `{ timestamp, role="SS", corr_id, opcode_name, opcode_number, user_id_or_empty, file_id_or_zero, server_id, source_ip, source_port, destination_ip, destination_port, latency_ms, error_code }`.

Metrics: bytes in/out, open FDs, PT build time, compaction count, journal writes, busy counter.

Heartbeat payload to NS: `{server_id, free_bytes, files_count, busy}`. Free bytes from filesystem stat of `/var/ss/data`.


## 12) Thread Pseudocode (Acceptor, Worker)

Acceptor thread
- listen_fd_client = socket_bind_listen(SS_CLIENT_PORT)
- listen_fd_control = socket_bind_listen(SS_CONTROL_PORT)
- set both to non‑blocking
- create worker threads and their epoll instances
- ep = epoll_create()
- epoll_ctl_add(ep, listen_fd_client, EPOLLIN)
- epoll_ctl_add(ep, listen_fd_control, EPOLLIN)
- loop:
  - events = epoll_wait(ep, -1)
  - for each ev in events:
    - if ev.fd is a listen fd:
      - conn_fd, src_addr = accept(ev.fd)
      - if conn_fd < 0: continue
      - set_nonblocking(conn_fd)
      - worker = next_worker_round_robin()
      - assign_fd_to_worker(worker, conn_fd, src_addr)

Worker thread
- ep = epoll_create()
- for each fd assigned by acceptor: epoll_ctl_add(ep, fd, EPOLLIN)
- loop:
  - events = epoll_wait(ep, timeout_ms)
  - for each ev in events:
    - if ev.events & EPOLLIN:
      - frame = read_frame(ev.fd)
      - if EOF: close_fd(ev.fd); continue
      - if header invalid: write error response (BAD_REQUEST); close_fd(ev.fd); continue
      - decode protobuf payload
      - switch opcode:
        implement accordingly.
      - when writing frames, use non‑blocking send; if EAGAIN, retry next iteration without EPOLLOUT
