# Storage Server Low‑Level Design (SS_LLD)

Scope: This document specifies the Storage Server (SS) design for this project. It follows the HLD and LLD_pointers.md for transport, threading, opcodes and behaviors, while adopting the SS‑specific file layout and algorithms as requested. Where conflicts exist, this plan takes precedence. No code in this document — only design ready for implementation.

Key compliance anchors
- Transport/wire: HLD Rev. B header (34 bytes), protobuf v3, opcodes and CorrId semantics.
- Security: JWT tickets minted by Name Server (NS). SS validates signature and claims.
- Data plane: Exactly 1 operation per TCP connection; SS closes on terminal response.
- Concurrency: Sentence‑level exclusive locks; reads always allowed.
- Logging: Include timestamp, role, corr_id, opcode, user, file_id, server_id, source IP/port, destination IP/port, latency, result.
- Error codes: Use existing codes (OK, BAD_REQUEST, UNAUTHORIZED, FORBIDDEN, NOT_FOUND, NAME_EXISTS, FILE_LOCKED, CONFLICT, SS_UNAVAILABLE, STREAM_INTERRUPTED, EXECUTION_FAILED, SESSION_EXPIRED, INTERNAL_ERROR, NOT_IMPLEMENTED). If new codes become necessary during implementation, surface them to the user for manual addition.

Contents
1) Process Model & Listeners
2) On‑Disk Layout (root, per‑file directories, global mapping)
3) Threading Model & Queues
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

## 1) Process Model & Listeners

- Single process per SS instance.
- Two TCP listeners (ports configurable; defaults from HLD):
  - SS‑Client listener (default 7200): handles Client data ops and SS→SS sync pulls.
  - SS‑Control listener (default 7201): persistent control channel with NS.
- One acceptor for both listeners; a shared worker pool using epoll.
- Exactly one operation per SS‑Client TCP connection, then SS closes after final response.

## 2) On‑Disk Layout

Root directory: a single directory passed on SS startup (e.g., `/var/ss/data`). Everything the SS owns lives here.

Global files in root
- `files.map` (persistent mapping): file_id → filename. Simple JSON lines or SQLite (implementation choice). Must be durable and updated atomically on create/delete/rename (rename not required by spec — filenames are globally unique and immutable).
- `server.meta` (optional): SS assigned server_id, control and client endpoints, format version.
- `logs/` (optional): text or structured logs if also written to disk.

Per‑file directories (one directory per file): `<root>/<file_id>/`
- `original.txt` — current base text (UTF‑8). Reads always derive from original + append, not append alone.
- `append.txt` — append buffer for edited/new sentences (UTF‑8). Contains only newly written sentence bytes from commits after CREATE or post‑compaction.
- `.metadata` — metadata file for this file_id (owner username, counts, version, timestamps, placements optional). No ACLs stored here.
- `.idx` — linear sentence index persisted to disk. Stores, in order, the sentence piece ranges (buffer=original|append, start_byte, end_byte inclusive/exclusive), and optionally word and char counts per sentence. Acts as serialized leaves of the piece tree. The file is rewritten (or delta‑patched) on flush/eviction/commit.
- `.journal` — latest change journal (WAL): sufficient to revert the last committed change (supports single‑level UNDO per spec). Durable and fsynced on commit/undo.
- `checkpoints/` (optional bonus): snapshot files by tag, e.g., `checkpoints/<tag>.snap` if bonus features are implemented.

Atomicity patterns
- Write to temp (`.tmp`) then rename for `.metadata` and `.idx` updates.
- Append `.journal` synchronously; consider size rotation, but keep the last change available.

## 3) Threading Model & Queues

- One acceptor thread for both listeners; N worker threads with epoll.
- Per worker:
  - InboundQ and OutboundQ (lock‑free MPSC if possible).
  - Outbound rings per FD for backpressure; enable EPOLLOUT when needed.
- Busy metric: atomic counter of active data ops (increment after JWT validation, decrement on final response/close). Included in heartbeats to NS.
- Session routing: Track (fd, CorrId) → write session state. All WRITE_BEGIN/APPLY/COMMIT frames for a given fd must reuse the same CorrId; otherwise respond CONFLICT.

## 4) In‑Memory Structures

4.1 LRU Cache of Piece Trees (PT)
- Global LRU cache keyed by `file_id` → `PieceTree*`. Capacity configurable. Eviction only if the file has no active sentence locks and is not in a write session.
- When a file is first accessed (read or write), if not cached, build PT with an O(N) scan: parse delimiters in original and (if present) append, then build leaves reflecting sentence ranges. PT leaves are also persisted to `.idx` on eviction/flush.
- PT compliance with plan: leaves form a linked list of sentence nodes in order; internal nodes keep counts (subtree sentence count, total words, total chars) for log(n) rank/select.

4.2 Piece Tree Node Types
- Internal node: fields { left*, right*, subtree_sentence_count, subtree_word_count, subtree_char_count, height/balance }. No byte ranges here.
- Leaf node list (in‑order): each leaf stores a linked list of sentence nodes or directly stores one sentence node if normalized to one sentence per leaf.
- Sentence node fields:
  - `buffer_id`: enum { ORIGINAL, APPEND }
  - `start_byte`, `end_byte` (half‑open) in the referenced buffer
  - `word_count`, `char_count`
  - Optional: stable `sent_id` for internal locking if needed
- For simplicity and cache friendliness, we normalize to one sentence per leaf; the leaf list thus equals sentence order. Internal nodes maintain aggregates.

4.3 Lock Table (sentence‑exclusive)
- Key: `(file_id, anchor)` where `anchor` is the PT leaf pointer or stable internal `sent_id` captured at WRITE_BEGIN.
- Public sentence number is resolved at WRITE_BEGIN using PT at the current `version`; this resolves to the anchor (leaf) locked for the session’s duration.
- Map: `LockKey → {fd, CorrId, start_ts, timeout}`. Idle timeout is configurable (to avoid deadlocks on abandoned sessions); on timeout, release lock and abort the session (with FILE_LOCKED/CONFLICT on further use).

4.4 Write Sessions Map
- Key: `(fd, CorrId)` → `{file_id, anchor, expected_version, session_buffer, new_sentences_delta, applied_ops_count}`
- `session_buffer` stores the working copy of the targeted sentence text in RAM. It is replaced linearly on APPLY.
- `new_sentences_delta` tracks how many new sentences were introduced by editing (k≥0) and the starting index of insertion relative to the public index at BEGIN (for UNDO bookkeeping).

## 5) Tokenization & Sentence Indexing

- Sentence delimiter rules per HLD: `.`, `!`, `?` terminate sentences; every such mark is a delimiter, even inside tokens like `e.g.`.
- Tokenization produces sentence boundaries (byte ranges) per buffer.
- Word = ASCII without spaces; used for word‑index edits and word counts.
- Sentence numbers are public 1‑based indices (client‑visible). Internally the anchor pins to the PT leaf.
- Index recomputation occurs on COMMIT; public sentence numbers may change after commit (as per HLD). The client re‑queries if needed.

## 6) Control Plane (NS⇄SS)

Persistent SS‑Control connection to NS with the following handlers:

- OP_SS_REGISTER: on boot, connect and register. Provide SS‑Client and SS‑Control addresses/ports, optional auth_id, and current catalog summary (files from `files.map` plus metadata from `.metadata`). Receive/confirm `server_id`.
- OP_SS_HEARTBEAT: send every 5s: `{server_id, free_bytes, files_count, busy}`. NS will mark down after 3 misses.
- OP_SS_CREATE: create a new per‑file directory named `<file_id>`; initialize:
  - `original.txt` empty; `append.txt` empty; `.metadata` with owner, timestamps, size 0, counts 0, version 1; `.idx` empty; `.journal` empty/rotated.
  - Update `files.map` atomically.
  - Ack success.
- OP_SS_DELETE: remove the `<file_id>/` directory atomically (ensure no active sessions/locks; otherwise fail with FILE_LOCKED or CONFLICT). Update `files.map`. Ack.
- OP_SS_LIST_FILES: return summaries derived from `.metadata` across all `<file_id>/` directories (may be cached in memory).
- OP_SS_FETCH_FILE: stream entire `original+append` materialized text (equivalent to a READ) in chunks, then done.
- OP_SS_FILE_METADATA_REQUEST/RESP: respond with the current `FileSummary` from `.metadata` quickly.
- OP_SS_FILE_UPDATE_NOTIFY (SS→NS): after every write/undo/checkpoint‑revert, send updated summary.
- OP_SS_SYNC_REQUEST (NS→Replica SS): handled as replication orchestration; see §8.

## 7) Data Plane (Client⇄SS)

Ephemeral TCP connection per operation. JWT validation required for all.

7.1 READ (OP_CLIENT_READ)
- Validate JWT (iss, signature, exp, aud=SS:<server_id>, op=READ, file_id matches).
- Locate PT in cache or rebuild from `.idx` or scan `original+append` if `.idx` absent. Materialize stream by iterating PT leaves in order and reading bytes from the referenced buffer ranges, chunking ≤64KiB per frame. Send ReadChunk*, then ReadDone{status=OK, version} and close.

7.2 STREAM (OP_CLIENT_STREAM)
- Validate JWT (op=STREAM).
- Tokenize on the fly from PT (or raw scan) and emit `ClientStreamWord{word}` every 100ms, preserving file order. On completion, send `ClientStreamDone{status=OK, version}` and close. If the process dies mid‑stream, client sees socket close; this maps to STREAM_INTERRUPTED on client side.

7.3 WRITE (BEGIN/APPLY/COMMIT)
- BEGIN (OP_CLIENT_WRITE_BEGIN):
  1) Validate JWT (op=WRITE) and `file_id`. If `expected_version` non‑zero and differs from current `.metadata.version`, respond CONFLICT.
  2) Ensure CorrId discipline: this connection’s CorrId becomes the session CorrId; check not already used for another file op on this fd.
  3) Resolve public `sentence_number` (1‑based) via PT at current version to an anchor leaf; acquire sentence‑exclusive lock `(file_id, anchor)`; on contention, respond FILE_LOCKED.
  4) Load the sentence bytes from buffer (original or append) into `session_buffer` in RAM.
  5) Initialize write session state `{file_id, anchor, expected_version, session_buffer, new_sentences_delta=0}`.
  6) Respond OK.
- APPLY (OP_CLIENT_WRITE_APPLY):
  - Receive `<word_index, content>`; update `session_buffer` with an O(N) algorithm:
    • Split current sentence into words; construct a new buffer by copying words up to `word_index-1`, appending `content`, then remaining words. Do not cross delimiters; treat `.?!` in `content` as delimiters which may split into multiple sentences in the session buffer.
  - Update `new_sentences_delta` bookkeeping if delimiters create k>0 new sentences.
  - Ack OK.
- COMMIT (OP_CLIENT_WRITE_COMMIT):
  1) Serialize commit: append the final `session_buffer`(s) to `append.txt` (one or k sentences), recording `(APPEND, start,end)` ranges for each new sentence.
  2) Update PT in memory: replace the anchor leaf with k new leaves if content produced k sentences (k≥1). Update internal aggregates.
  3) Persist `.idx` delta or full rewrite for robustness.
  4) Update `.journal` with the last change record (old sentence content and index; or the set of replaced sentences plus their indices), fsync.
  5) Update `.metadata`: bump version; recompute counts/timestamps. Atomic write + fsync.
  6) Release sentence lock; clear write session state for (fd, CorrId).
  7) Send OP_SS_FILE_UPDATE_NOTIFY to NS with updated summary.
  8) Respond `{status=OK, new_version}` and close socket.

7.4 UNDO (OP_CLIENT_UNDO)
- Validate JWT (op=UNDO).
- Load `.journal`; if empty or invalid for target file, respond CONFLICT or NOT_FOUND depending on state.
- Apply inverse of the last change:
  - If prior edit replaced 1 sentence with k sentences, revert k→1 by removing k leaves and restoring the prior sentence at the correct index. If 1→1, replace leaf content; if k→1→k patterns arise, handle accordingly based on journal record.
  - Persist append/idx/metadata updates as needed; writes may append restored sentence to `append.txt` (never rewrite original in place).
- Bump version, write `.metadata`, update `.journal` (clear/rotate), notify NS, respond `{new_version}` and close.

7.5 Checkpoints (optional bonus)
- If implemented: CREATE stores a snapshot file under `checkpoints/<tag>.snap`; VIEW streams it; REVERT overwrites `original.txt` atomically from snapshot (clears `append.txt` and `.idx`), bumps version and notifies NS; LIST enumerates tags. JWT ops are `CHECKPOINT_*` per HLD.

## 8) Replication (SS⇄SS) — SYNC_PULL

- On OP_SS_SYNC_REQUEST from NS, Replica SS uses the provided SYNC ticket to open an SS‑Client connection to the Primary and send OP_SS_SYNC_PULL{jwt, file_id}.
- Primary treats SYNC_PULL like a READ and streams full content. Replica writes to a temp tree under `<file_id>/.sync_tmp`, then atomically replaces:
  - `original.txt` with the streamed content,
  - clears `append.txt`, rewrites `.idx` to match the new single‑buffer layout,
  - resets `.journal` (no undo across replication),
  - recomputes `.metadata` and version (to the version reported by Primary in Done).
- Respond to NS with OP_SS_SYNC_RESULT{success, new_version}; send OP_SS_FILE_UPDATE_NOTIFY as needed.
- Any cached PT for this file_id is invalidated/evicted post‑sync.

## 9) Journaling/UNDO & Crash Recovery

Journal (`.journal`) acts as a WAL for the last committed change:
- Record structure (per file): `{ prior_version, new_version, ts, uid (from JWT), public_start_index, replaced_count, inserted_count, old_bytes[], new_bytes[] }`. For 1→k edits: `replaced_count=1`, `inserted_count=k`, `old_bytes` is the original sentence, `new_bytes` concatenation of k sentences delimited by `.?!` markers or length‑prefixed segments.
- On COMMIT: write journal record then fsync, then persist `.idx` and `.metadata`.
- On UNDO: apply inverse using journal; write a new journal record for the revert (or clear), fsync, then persist idx/meta.
- Crash recovery: at boot, scan each file’s `.journal` against `.metadata.version`. If journal shows last change committed but metadata not updated, or vice versa, reconcile by replaying/rolling back to arrive at a consistent state. Prefer idempotent application guided by versions and byte equality checks.

## 10) Compaction/Rebuild

Goal: fold `append.txt` into `original.txt` periodically to keep append from growing unbounded and to keep PT compact.

- Trigger: background timer (e.g., every N minutes) or thresholds (append bytes > X% of original or > Y MB). Skip if file has active sentence locks or write sessions.
- Process:
  1) Build a compaction snapshot by iterating PT leaves in order and streaming bytes to `original.tmp`.
  2) Atomically rename `original.tmp` → `original.txt`.
  3) Truncate `append.txt` to empty.
  4) Recompute `.idx` to a single‑buffer (ORIGINAL) mapping.
  5) Update `.metadata` (timestamps; version may remain the same; version bump is not required by HLD for compaction).
  6) Invalidate/evict the file’s PT from LRU to force a rebuild on next access (as requested).

## 11) Metadata & Versioning

- `.metadata` fields (minimum): `{ file_id, filename, owner, size_bytes, word_count, char_count, created_unix, updated_unix, last_access_unix, version }`.
- Version increments: on WRITE commit and UNDO (and checkpoint revert, if implemented). Compaction does not have to bump version; always notify NS after changes that affect content/user‑visible version.
- Keep `last_access_unix` for reads/streams.

## 12) Logging, Metrics & Heartbeats

- Per request log line: `{ts, role=SS, corr_id, opcode_name/num, uid (if any), file_id (if any), server_id, src_ip:port, dst_ip:port, latency_ms, error_code}`.
- Metrics: bytes in/out, open FDs, queue depths, LRU hits/misses, PT build time, compactions, `.idx` flushes, journal writes, busy counter.
- Heartbeat payload to NS: `{server_id, free_bytes, files, busy}` (uint64). Free bytes via filesystem stat of root.

## 13) Configuration & Limits

- Ports: SS‑Client (7200), SS‑Control (7201).
- Timeouts: socket I/O 30s default; write session idle timeout; replication timeout.
- Max frame payload: 64 KiB.
- LRU capacity: configurable (e.g., 128 PTs) with hard eviction only when no locks/sessions.
- Compaction thresholds: configurable ratio/size.
- `.idx` format: versioned simple binary or JSON lines. Binary preferred for speed; include magic + version.

## 14) Security & Validation

- JWT validation using NS public key; check `iss`, signature, `exp`, `aud=SS:<server_id>`, `uid`, `op` (READ/WRITE/STREAM/UNDO/CHECKPOINT_*), and `file_id` claim.
- Reject with UNAUTHORIZED on any failure (do not parse payload further).
- For WRITE_BEGIN: if `expected_version` != current and non‑zero → CONFLICT.
- Lock violations: FILE_LOCKED. Out‑of‑range indices or malformed frames: BAD_REQUEST.
- SS must gracefully handle unknown error codes received (extensibility principle); when emitting, only use known codes. If a new specific code is warranted (e.g., INDEX_OUT_OF_RANGE), coordinate to add it centrally before use.

## 15) Protocol & Opcode Mapping (reference)

- Client⇄SS data plane:
  - OP_CLIENT_READ, OP_CLIENT_STREAM, OP_CLIENT_WRITE_BEGIN, OP_CLIENT_WRITE_APPLY, OP_CLIENT_WRITE_COMMIT, OP_CLIENT_UNDO
- NS⇄SS control plane:
  - OP_SS_REGISTER, OP_SS_HEARTBEAT, OP_SS_CREATE, OP_SS_DELETE, OP_SS_LIST_FILES, OP_SS_FETCH_FILE, OP_SS_FILE_METADATA_REQUEST/RESP, OP_SS_FILE_UPDATE_NOTIFY, OP_SS_SYNC_REQUEST/SYNC_RESULT
- SS⇄SS replication:
  - OP_SS_SYNC_PULL (Replica→Primary; treated as READ by Primary)

## 16) Detailed Flows (step‑wise)

16.1 Boot
1) Load `files.map` into memory. For each `<file_id>/`, read `.metadata` and minimal checks (existence of original/append). Do not build PTs here.
2) Connect to NS SS‑Control; send OP_SS_REGISTER with initial summaries.
3) Start heartbeat loop (5s cadence). Start background compaction scheduler.

16.2 CREATE (via NS)
1) Receive OP_SS_CREATE{file_id, filename, owner}. If `<file_id>/` exists, respond NAME_EXISTS; otherwise create directory and files as in §2.
2) Write `.metadata` (version=1, empty counts), update `files.map` atomically. Ack.

16.3 READ (data plane)
1) Validate JWT (op=READ).+busy++.
2) Ensure PT exists or reconstruct from `.idx` or scan.
3) Stream chunks per PT order; update `last_access_unix`; send ReadDone{version}; close (busy--).

16.4 STREAM (data plane)
1) Validate JWT (op=STREAM).+busy++.
2) Tokenize by PT or inline; emit word every 100ms; on completion `ClientStreamDone{version}`; close (busy--).

16.5 WRITE (data plane)
BEGIN:
1) Validate JWT (op=WRITE). Check expected_version.
2) Resolve sentence_number→anchor; acquire lock; create session.
APPLY:
3) Apply O(N) edit in RAM to `session_buffer`, update sentence split accounting.
COMMIT:
4) Append to `append.txt`; update PT, `.idx`, `.journal`, `.metadata` (version++);
5) Release lock, clear session; notify NS; respond and close.

16.6 UNDO (data plane)
1) Validate JWT (op=UNDO).+busy++.
2) Load `.journal`, revert in PT, update files, version++.
3) Notify NS; respond and close (busy--).

16.7 DELETE (via NS)
1) If locks/sessions present, respond FILE_LOCKED/CONFLICT.
2) Remove `<file_id>/` atomically; update `files.map`; ack.

16.8 FETCH (via NS)
1) Treat as READ but on the control plane: stream chunks to NS and Done.

16.9 Replication SYNC_PULL
1) Replica: open to Primary SS‑Client with SYNC ticket; send OP_SS_SYNC_PULL.
2) Primary: stream content as chunks + Done{version}.
3) Replica: write to temp, replace `original.txt`, clear append, reset idx/journal, update metadata to version, invalidate PT; reply SYNC_RESULT to NS.

---

This design is implementation‑ready and compliant with HLD and your plan. Any new error code needs will be raised for manual addition before use.

