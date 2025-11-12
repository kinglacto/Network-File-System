# Storage Server Low‑Level Design (SS_LLD)

Scope: This document specifies the Storage Server (SS) design for this project. It follows the HLD and LLD_pointers.md for transport, opcodes and behaviors, while adopting the SS‑specific file layout and algorithms as requested. Where conflicts exist, this plan takes precedence. No code in this document — only design ready for implementation.

Key compliance anchors
- Transport/wire: HLD Rev. B header (34 bytes), protobuf v3, opcodes and CorrId semantics.
- Security: JWT tickets minted by Name Server (NS). SS validates signature and claims.
- Data plane: Exactly 1 operation per TCP connection; SS closes on terminal response.
- Concurrency: Sentence‑level exclusive locks; reads always allowed.
- Logging: REQUIRED. Include timestamp, role, corr_id, opcode, user, file_id, server_id, source IP/port, destination IP/port, latency, result. Persist under `logs/` and also emit to stdout.
- Error codes: Use existing codes (OK, BAD_REQUEST, UNAUTHORIZED, FORBIDDEN, NOT_FOUND, NAME_EXISTS, FILE_LOCKED, CONFLICT, SS_UNAVAILABLE, STREAM_INTERRUPTED, EXECUTION_FAILED, SESSION_EXPIRED, INTERNAL_ERROR, NOT_IMPLEMENTED). If new codes become necessary during implementation, surface them to the user for manual addition.

Contents
1) Process Model & Listeners
2) On‑Disk Layout (root, per‑file directories, global mapping)
3) Threading Model
4) In‑Memory Structures (Piece Tree, caches, locks, sessions)
5) Tokenization & Sentence Indexing
6) Control Plane (NS⇄SS) Handlers
7) Data Plane (Client⇄SS) Operations
8) Replication (SS⇄SS) Pulls
9) Journaling/UNDO & Crash Recovery
10) Compaction/Rebuild (Original + Append → Original)
11) Metadata & Versioning
12) Logging, Metrics & Heartbeats
13) Configuration & Limits
14) Security & Validation
15) Thread Pseudocode (Acceptor, Worker)

## 1) Process Model & Listeners

- Single process per SS instance.
- Two TCP listeners (ports configurable; defaults from HLD):
  - SS‑Client listener (default 7200): handles Client data ops and SS→SS sync pulls.
  - SS‑Control listener (default 7201): persistent control channel with NS.
- One acceptor for both listeners; a shared worker pool using epoll.
- Exactly one operation per SS‑Client TCP connection, then SS closes after final response.

## 2) On‑Disk Layout

Root directory: a single directory passed on SS startup (for example `/var/ss/data`). Everything the SS owns lives here.

Global files in root
- `files.map` (JSON, REQUIRED): persistent mapping of file_id to filename. Format: single JSON object mapping stringified decimal `file_id` to `filename`. Example: `{ "1001": "report.txt", "1002": "notes.md" }`. Updates must be atomic via write‑to‑temp and rename.
- `server.meta` (JSON, REQUIRED): stores `{ server_id: u64, free_bytes: u64, files_count: u64, busy: u64 }`. Update on startup and every heartbeat.
- `logs/` (REQUIRED): directory for rotated structured logs. Must exist at boot.

Per‑file directories (one directory per file): `<root>/<file_id>/`
- `original.txt` — base text (UTF‑8). Reads and streams are reconstructed by traversing the piece tree and reading from `original.txt` and `append.txt` in order.
- `append.txt` — append buffer for edited or new sentences (UTF‑8). Contains only newly written sentence bytes from commits after CREATE or post‑compaction.
- `.metadata` — metadata file for this file_id with fields `{ file_id, filename, owner, size_bytes, word_count, char_count, created_unix, updated_unix, last_access_unix, version, next_sentence_id }`. No ACLs stored here.
- `.idx` — linear sentence index persisted to disk. Stores ordered entries of `{ sentence_id, buffer (ORIGINAL|APPEND), start_byte, end_byte_inclusive, word_count, char_count }`. Acts as serialized leaves of the piece tree. Rewritten atomically on eviction or commit.
- `.journal` — latest change journal (WAL): sufficient to revert the last committed change (single‑level UNDO). Durable and fsynced on commit and undo.
- `checkpoints/` (REQUIRED): snapshot files by tag, named `checkpoints/<tag>.snap`.

Atomicity patterns
- Write to temp (`.tmp`) then rename for `.metadata` and `.idx` updates.
- Append `.journal` synchronously and fsync on commit and undo. Maintain only the latest change in `.journal` by truncating after undo.

## 3) Threading Model

- One acceptor thread for both listeners; N worker threads with epoll using EPOLLIN only.
- No per‑worker inbound or outbound queues. Each worker owns its accepted sockets and processes them synchronously within its event loop.
- Writes use non‑blocking send with a write loop. If a write returns `EAGAIN`, retry on the next loop iteration. EPOLLOUT is not used.
- Mapping of sockets to workers uses round‑robin on accept, recorded in a global `fd → worker_id` table.
- Busy metric: atomic counter of active data ops on the SS‑Client listener (increment after JWT validation and before processing; decrement on terminal response and close). Included in heartbeats to NS and recorded in `server.meta`.
- Session routing: Track `(fd, CorrId) → write_session_state`. All WRITE_BEGIN/APPLY/COMMIT frames for a given fd must reuse the same CorrId; otherwise respond CONFLICT.

## 4) In‑Memory Structures

4.1 LRU Cache of Piece Trees (PT)
- Global LRU cache keyed by `file_id` → `PieceTree*`. Capacity configurable. Eviction only if the file has no active sentence locks and is not in a write session.
- When a file is first accessed (read or write), if not cached:
  - If `append.txt` is empty, build PT with an O(N) scan of `original.txt` only and produce leaves reflecting sentence ranges.
  - If `append.txt` is not empty, build PT strictly from `.idx`. If `.idx` is missing or invalid in this state, return INTERNAL_ERROR for the request and log a critical error.
- PT compliance with plan: one sentence per leaf; internal nodes keep counts (subtree sentence count, total words, total chars) for logarithmic rank and select.

4.2 Piece Tree Node Types
- Self‑balancing AVL tree with exactly one sentence per leaf.
- Internal node fields: `{ left*, right*, subtree_sentence_count (u64), subtree_word_count (u64), subtree_char_count (u64), height (i32), balance (i32) }`.
- Leaf node fields: `{ sentence_id (u64), buffer_id (ORIGINAL|APPEND), start_byte (u64), end_byte (u64, inclusive), word_count (u64), char_count (u64) }`.
- In‑order traversal of leaves yields sentences in file order. Rotations maintain balance and recompute aggregates.

4.3 Lock Table (sentence‑exclusive)
- Key: `(file_id, sentence_id)` captured at WRITE_BEGIN.
- Public sentence number is resolved at WRITE_BEGIN using PT at the current version; the identified `sentence_id` is locked for the session duration.
- Map: `(file_id, sentence_id) → {fd, CorrId, start_ts_unix, timeout_ms}`. Idle timeout is enforced; on timeout, abort the session and release the lock.

4.4 Sentence ID Map
- Maintain `sentence_id → leaf_node*` mapping per file for O(1) access to the target leaf even if the PT changes shape.
- On commit that replaces one sentence with `k` sentences, remove the old `sentence_id` from the map and allocate new `sentence_id` values for the `k` leaves using `.metadata.next_sentence_id`. Update both PT and the map. On UNDO, restore the original `sentence_id` when reverting to the original sentence.

4.5 Write Sessions Map
- Key: `(fd, CorrId)` → `{file_id, anchor (sentence_id), expected_version, session_buffer, new_sentences_delta, applied_ops_count}`
- `session_buffer` stores the working copy of the targeted sentence text in RAM. It is replaced linearly on APPLY.
- `new_sentences_delta` tracks how many new sentences were introduced by editing and the starting index of insertion relative to the public index at BEGIN.

## 5) Tokenization & Sentence Indexing

Sentence delimiter rules per HLD: `.`, `!`, and `?` terminate sentences. Every such mark is a delimiter even when it appears inside strings like `e.g.`. Tokenization computes sentence boundaries as byte ranges with `start_byte` and `end_byte` inclusive within the referenced buffer. Word is defined as a sequence of ASCII characters with no spaces. Public sentence numbers are 1‑based. Internally, the anchor is the stable `sentence_id`. Index recomputation occurs on COMMIT.

## 6) Control Plane (NS⇄SS)

Persistent SS‑Control connection to NS with the following handlers:

- OP_SS_REGISTER: on boot, connect and register. Provide SS‑Client and SS‑Control addresses and ports, an `auth_id` string (empty string if not provisioned), and current catalog summary from `.metadata` and `files.map`. Receive and confirm `server_id`.
- OP_SS_HEARTBEAT: send every 5 seconds with `{server_id, free_bytes, files_count, busy}`. NS marks down after 3 misses. Persist these values to `server.meta` on send.
- OP_SS_CREATE: create a new per‑file directory named `<file_id>`; initialize:
  - `original.txt` empty; `append.txt` empty; `.metadata` with fields `{ file_id, filename, owner, size_bytes=0, word_count=0, char_count=0, created_unix=now, updated_unix=now, last_access_unix=now, version=1, next_sentence_id=1 }`; `.idx` empty; `.journal` empty; `checkpoints/` created.
  - Update `files.map` atomically.
  - Respond with success.
- OP_SS_DELETE: remove the `<file_id>/` directory atomically when there are no active sessions or locks. If present, respond FILE_LOCKED or CONFLICT. Update `files.map`. Respond with success.
- OP_SS_LIST_FILES: return summaries derived from `.metadata` across all `<file_id>/` directories. Use an in‑memory cache and refresh on any change notification or control request that mutates files.
- OP_SS_FETCH_FILE: stream the materialized file by traversing PT leaves and reading inclusive ranges from `original.txt` and `append.txt`, chunked up to 65,536 bytes, then a terminal Done frame with `version`.
- OP_SS_FILE_METADATA_REQUEST/RESP: respond with the current `FileSummary` from `.metadata`.
- OP_SS_FILE_UPDATE_NOTIFY (SS→NS): after every write, undo, or checkpoint revert, send updated summary.
- OP_SS_SYNC_REQUEST (NS→Replica SS): handled as replication orchestration; see §8.

## 7) Data Plane (Client⇄SS)

Ephemeral TCP connection per operation. JWT validation required for all data plane requests.

7.1 READ (OP_CLIENT_READ)
- Validate JWT (issuer, signature, expiration, audience equals `SS:<server_id>`, operation is READ, `file_id` matches).
- Build or load PT: if PT not in cache and `append.txt` is empty, perform O(N) scan of `original.txt` only. If `append.txt` is not empty, reconstruct PT strictly from `.idx`. If `append.txt` is not empty and `.idx` is missing or invalid, return INTERNAL_ERROR and log a critical error.
- Materialize stream by in‑order traversal of PT leaves and reading the referenced ranges from `original.txt` or `append.txt`. For each leaf with inclusive `end_byte`, read exactly `end_byte - start_byte + 1` bytes. Send `ReadChunk` frames up to 65,536 bytes, then `ReadDone{status=OK, version}` and close.

7.2 STREAM (OP_CLIENT_STREAM)
- Validate JWT (operation is STREAM).
- Tokenize using PT or on‑the‑fly scanning of the referenced byte ranges. Emit `ClientStreamWord{word}` every 100 milliseconds in file order. On completion, send `ClientStreamDone{status=OK, version}` and close. If the process dies mid‑stream, the client experiences a socket close and reports STREAM_INTERRUPTED.

7.3 WRITE (BEGIN/APPLY/COMMIT)
- BEGIN (OP_CLIENT_WRITE_BEGIN):
  1) Validate JWT (operation is WRITE) and `file_id`. If `expected_version` is non‑zero and differs from current `.metadata.version`, respond CONFLICT.
  2) Ensure CorrId discipline: this connection’s CorrId becomes the session CorrId; verify not already used for another file op on this fd.
  3) Resolve public `sentence_number` to `sentence_id` via PT at current version; acquire sentence‑exclusive lock `(file_id, sentence_id)`; on contention, respond FILE_LOCKED.
  4) Load the sentence bytes into `session_buffer` from `original.txt` or `append.txt` according to the leaf’s buffer and range.
  5) Initialize write session state `{file_id, anchor=sentence_id, expected_version, session_buffer, new_sentences_delta=0, applied_ops_count=0}`.
  6) Respond with OK.
- APPLY (OP_CLIENT_WRITE_APPLY):
  - Receive `<word_index, content>`; update `session_buffer` with an O(N) algorithm:
    1) Split `session_buffer` into words on spaces.
    2) Construct a new buffer by copying words up to `word_index - 1`, appending `content`, then copying remaining words.
    3) Treat `.`, `!`, and `?` appearing in `content` as sentence delimiters and split the in‑RAM buffer into `k` sentences if present. Do not cross delimiters from prior content.
  - Update `new_sentences_delta` bookkeeping if `k > 0`.
  - Respond with OK.
- COMMIT (OP_CLIENT_WRITE_COMMIT):
  1) Serialize commit: append the final `session_buffer` or `k` split sentences to `append.txt`, recording for each sentence the inclusive `(start_byte, end_byte)` offsets.
  2) Update PT in memory: replace the leaf for `sentence_id` with `k` new leaves. Assign new `sentence_id` values if `k ≠ 1` using `.metadata.next_sentence_id` and update the `sentence_id → leaf_node*` map.
  3) Persist `.idx` by writing the complete ordered list of leaves atomically to `.idx.tmp` and renaming to `.idx`.
  4) Update `.journal` with the last change record containing the prior sentence content and index, and the newly committed replacement set. Fsync `.journal`.
  5) Update `.metadata`: recompute `size_bytes`, `word_count`, `char_count`, set `updated_unix=now`, increment `version`. Atomic write and fsync.
  6) Release the sentence lock and clear the write session state for `(fd, CorrId)`.
  7) Send `OP_SS_FILE_UPDATE_NOTIFY` to NS with the updated summary.
  8) Respond with `{status=OK, new_version}` and close the socket.

7.4 UNDO (OP_CLIENT_UNDO)
- Validate JWT (operation is UNDO).
- Load `.journal`; if empty or invalid for the target file, respond CONFLICT.
- Apply inverse of the last change deterministically:
  - If prior edit replaced one sentence with `k` sentences, revert by removing the `k` leaves and restoring the prior sentence at the original index with its original `sentence_id` when possible.
  - If prior edit replaced one sentence with one sentence, replace the leaf content in PT. Append the restored sentence bytes to `append.txt` and update ranges accordingly.
  - Persist `.idx` atomically to reflect the restored leaves.
- Increment `version`, write `.metadata`, clear `.journal`, notify NS, respond `{new_version}` and close.

7.5 CHECKPOINTS (REQUIRED)
- CREATE (OP_CLIENT_CHECKPOINT_CREATE): validate JWT, materialize PT to `checkpoints/<tag>.tmp`, rename to `checkpoints/<tag>.snap`, update `.metadata.updated_unix`, respond OK.
- VIEW (OP_CLIENT_CHECKPOINT_VIEW): validate JWT, stream `checkpoints/<tag>.snap` in chunks up to 65,536 bytes, then `ClientCheckpointViewDone{status=OK, version}`.
- REVERT (OP_CLIENT_CHECKPOINT_REVERT): validate JWT, overwrite `original.txt` from snapshot via `original.tmp` rename; truncate `append.txt`; rebuild PT and `.idx`; clear `.journal`; increment `version`; update `.metadata`; notify NS; respond `{status=OK, new_version}`.
- LIST (OP_CLIENT_CHECKPOINT_LIST): validate JWT; enumerate `checkpoints/` and respond with tags.

## 8) Replication (SS⇄SS) — SYNC_PULL

- On `OP_SS_SYNC_REQUEST` from NS, Replica SS uses the provided SYNC ticket to open an SS‑Client connection to the Primary and send `OP_SS_SYNC_PULL{jwt, file_id}`.
- Primary sends exactly one metadata frame first: `SsSyncPullMeta{summary}` with `F_RESP|F_MORE`, then streams `SsSyncPullChunk{data}` frames with `F_RESP|F_MORE`, and finally sends `SsSyncPullDone{status, version}` with `F_RESP`.
- Replica writes to `<file_id>/original.tmp`, atomically renames to `original.txt`, truncates `append.txt`, rewrites `.idx` to a single‑buffer mapping, resets `.journal`, and writes `.metadata` using fields from `summary` (including `version`). Invalidate any cached PT for this file.
- Respond to NS with `OP_SS_SYNC_RESULT{success=true, new_version=summary.version}` and send `OP_SS_FILE_UPDATE_NOTIFY`.

## 9) Journaling/UNDO & Crash Recovery

9.1 Journal format
- `.journal` is a binary file containing exactly one record describing the last committed change.
- Record structure: `{ prior_version: u64, new_version: u64, ts_unix: i64, uid: u64, public_start_index: u64, replaced_count: u32, inserted_count: u32, old_bytes_len: u64, old_bytes: byte[old_bytes_len], new_bytes_len: u64, new_bytes: byte[new_bytes_len] }`.

9.2 Commit journaling
- On COMMIT: write the journal record and fsync `.journal`, then persist `.idx` and `.metadata` atomically.

9.3 Undo flow
- On UNDO: apply the inverse according to the `.journal` record, write a journal record describing the revert, fsync, then persist `.idx` and `.metadata`.

9.4 Crash recovery
- At boot, for each `<file_id>/`, compare `.journal` with `.metadata.version`:
  - If `.journal.new_version == .metadata.version + 1`, reapply the change to reach `.journal.new_version` and persist `.idx` and `.metadata`.
  - If `.journal.new_version <= .metadata.version`, clear `.journal` as stale.
- Verify by byte equality checks where applicable to ensure idempotence.

## 10) Compaction/Rebuild

Goal: fold `append.txt` into `original.txt` periodically to keep append bounded and PT compact.

- Trigger: background timer with fixed cadence and thresholds (append ratio above configured percentage or append bytes above configured size). Skip if the file has active sentence locks or write sessions.
- Process:
  1) Build a compaction snapshot by iterating PT leaves in order and streaming bytes to `original.tmp`, reading `(start_byte, end_byte inclusive)` for each leaf.
  2) Atomically rename `original.tmp` to `original.txt`.
  3) Truncate `append.txt` to empty.
  4) Recompute `.idx` to a single‑buffer (ORIGINAL) mapping and write atomically.
  5) Update `.metadata` timestamps and derived counts. Version does not change during compaction.
  6) Invalidate the file’s PT from LRU to force a rebuild on next access.

## 11) Metadata & Versioning

`.metadata` fields: `{ file_id: u64, filename: string, owner: string, size_bytes: u64, word_count: u64, char_count: u64, created_unix: i64, updated_unix: i64, last_access_unix: i64, version: u64, next_sentence_id: u64 }`.
Version increments on WRITE commit, UNDO, and checkpoint REVERT. Compaction does not increment version. Update `last_access_unix` for READ and STREAM.

## 12) Logging, Metrics & Heartbeats

Per request log line: `{ timestamp, role="SS", corr_id, opcode_name, opcode_number, user_id_or_empty, file_id_or_zero, server_id, source_ip, source_port, destination_ip, destination_port, latency_ms, error_code }`.
Metrics: bytes in/out, open FDs, LRU hits/misses, PT build time, compaction count, `.idx` writes, journal writes, busy counter.
Heartbeat payload to NS: `{server_id, free_bytes, files_count, busy}`. Free bytes via filesystem stat of root.

## 13) Configuration & Limits

Ports: SS‑Client 7200, SS‑Control 7201.
Timeouts: socket I/O 30 seconds; write session idle timeout; replication timeout.
Max frame payload: 65,536 bytes.
LRU capacity: fixed integer count; eviction only when no locks or write sessions exist for the file.
Compaction thresholds: both percentage ratio and absolute bytes thresholds required.
`.idx` format: versioned binary with magic and version header. Each record: `{ sentence_id, buffer_id, start_byte, end_byte_inclusive, word_count, char_count }`.

## 14) Security & Validation

JWT validation uses NS public key and checks issuer, signature, expiration, audience equals `SS:<server_id>`, user id, operation (READ, WRITE, STREAM, UNDO, CHECKPOINT_CREATE, CHECKPOINT_VIEW, CHECKPOINT_REVERT, CHECKPOINT_LIST, SYNC), and `file_id` claim. Reject with UNAUTHORIZED on any failure and do not parse the payload further. For WRITE_BEGIN: if `expected_version` is non‑zero and not equal to current version, respond CONFLICT. Lock violations respond FILE_LOCKED. Out‑of‑range indices or malformed frames respond BAD_REQUEST. Handle unknown error codes gracefully and request manual addition before emitting any new code.

## 15) Protocol & Opcode Mapping (reference)

- Client⇄SS data plane:
  - OP_CLIENT_READ, OP_CLIENT_STREAM, OP_CLIENT_WRITE_BEGIN, OP_CLIENT_WRITE_APPLY, OP_CLIENT_WRITE_COMMIT, OP_CLIENT_UNDO
- NS⇄SS control plane:
  - OP_SS_REGISTER, OP_SS_HEARTBEAT, OP_SS_CREATE, OP_SS_DELETE, OP_SS_LIST_FILES, OP_SS_FETCH_FILE, OP_SS_FILE_METADATA_REQUEST/RESP, OP_SS_FILE_UPDATE_NOTIFY, OP_SS_SYNC_REQUEST/SYNC_RESULT
- SS⇄SS replication:
  - OP_SS_SYNC_PULL (Replica→Primary; treated as READ by Primary)

## 16) Thread Pseudocode (Acceptor, Worker)

16.1 Acceptor thread
- Initialize:
  - `listen_fd_client = socket_bind_listen(SS_CLIENT_PORT)`
  - `listen_fd_control = socket_bind_listen(SS_CONTROL_PORT)`
  - `set_nonblocking(listen_fd_client)` and `set_nonblocking(listen_fd_control)`
  - Create worker threads and their epoll instances
  - `ep = epoll_create()`
  - `epoll_ctl_add(ep, listen_fd_client, EPOLLIN)`
  - `epoll_ctl_add(ep, listen_fd_control, EPOLLIN)`
- Loop:
  - `events = epoll_wait(ep, -1)`
  - For each `ev` in `events`:
    - If `ev.fd` is a listen fd:
      - `conn_fd, src_addr = accept(ev.fd)`
      - If `conn_fd < 0`, continue
      - `set_nonblocking(conn_fd)`
      - `worker = next_worker_round_robin()`
      - `assign_fd_to_worker(worker, conn_fd, src_addr)`

16.2 Worker thread
- Initialize:
  - `ep = epoll_create()`
  - For each fd assigned by acceptor: `epoll_ctl_add(ep, fd, EPOLLIN)`
- Loop:
  - `events = epoll_wait(ep, timeout_ms)`
  - For each `ev` in `events`:
    - If `ev.events & EPOLLIN`:
      - `frame = read_frame(ev.fd)`
      - If `frame == EOF`: `close_fd(ev.fd)`; continue
      - If header invalid: write error response (BAD_REQUEST) and `close_fd(ev.fd)`; continue
      - Decode protobuf payload
      - Switch on opcode:
        - `OP_CLIENT_READ`: validate JWT; build/load PT per §7.1; stream chunks by traversing PT; send `ReadDone`; close fd
        - `OP_CLIENT_STREAM`: validate JWT; iterate words in PT order at 100 ms cadence; send `ClientStreamDone`; close fd
        - `OP_CLIENT_WRITE_BEGIN`: validate JWT and expected_version; map sentence_number→sentence_id; acquire lock; init session; respond OK
        - `OP_CLIENT_WRITE_APPLY`: locate session by `(fd, CorrId)`; apply O(N) word edit in RAM; update split bookkeeping; respond OK
        - `OP_CLIENT_WRITE_COMMIT`: append bytes to `append.txt`; update PT and sentence id map; write `.idx`; write `.journal`; write `.metadata` with version increment; release lock; notify NS; respond with new_version; close fd
        - `OP_CLIENT_UNDO`: validate JWT; read `.journal`; revert last change; update `.idx` and `.metadata`; notify NS; respond with new_version; close fd
        - `OP_CLIENT_CHECKPOINT_CREATE`: validate JWT; materialize PT to `checkpoints/<tag>.snap` atomically; update `.metadata.updated_unix`; respond OK; close fd
        - `OP_CLIENT_CHECKPOINT_VIEW`: validate JWT; stream `checkpoints/<tag>.snap`; send `ClientCheckpointViewDone`; close fd
        - `OP_CLIENT_CHECKPOINT_REVERT`: validate JWT; overwrite `original.txt` from snapshot; truncate `append.txt`; rebuild PT and `.idx`; clear `.journal`; increment version; notify NS; respond; close fd
        - `OP_CLIENT_CHECKPOINT_LIST`: validate JWT; enumerate `checkpoints/`; respond with tags; close fd
        - Control opcodes on control sockets handled similarly:
          - `OP_SS_REGISTER`: send registration and handle response
          - `OP_SS_HEARTBEAT`: send heartbeat and update `server.meta`
          - `OP_SS_CREATE`: create per‑file directory and files
          - `OP_SS_DELETE`: delete per‑file directory if no locks/sessions
          - `OP_SS_LIST_FILES`: respond with summaries
          - `OP_SS_FETCH_FILE`: stream materialized content by PT order
          - `OP_SS_FILE_METADATA_REQUEST`: respond with summary
          - `OP_SS_SYNC_REQUEST`: initiate SYNC_PULL as Replica to Primary
        - `OP_SS_SYNC_PULL` (as Primary): validate SYNC ticket; send `SsSyncPullMeta{summary}` first, then chunks, then `SsSyncPullDone{status, version}`; close fd
      - When writing frames, use non‑blocking send in a tight loop; if `EAGAIN`, retry next iteration without EPOLLOUT

---

This design is implementation‑ready and compliant with HLD and your plan. Any need for new error codes will be raised for manual addition before use.
