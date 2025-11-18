
# Storage Server Low-Level Design (SS_LLD)

Scope: This document specifies the Storage Server (SS) design. It is authoritative for the SS implementation and aligns with the HLD and LLD_pointers transport and opcode contracts. There is no ambiguity or optional behavior in this document.

Key compliance anchors
- Transport/wire: 30-byte header (no CRC), protobuf v3, assigned opcodes, CorrId semantics.
- Security: Tickets minted by the Name Server (NS). SS validates ticket fields (file_id, server_id, op, expiry, user).
- Client⇄SS data plane: exactly 1 operation per TCP connection; SS closes on terminal response.
- SS⇄SS replication: exactly 1 operation per TCP connection; SS closes on terminal response.
- Concurrency: sentence-level exclusive locks for writes; reads always allowed.
- Logging: required. Include timestamp, role, corr_id, opcode, user, file_id, server_id, source IP/port, destination IP/port, latency, result. Persist to disk under `logs/` only.
- Error codes: use existing codes. If a new code is needed, add it to error_codes.md as well.

---

## 1) Process Model & Listeners

- Single process per SS instance.
- Two TCP listeners (ports configurable):
  - SS-Client listener (default 7200) handles Client data ops and SS→SS sync pulls.
  - SS-Control listener (default 7201) handles the persistent control channel with NS.
- Client⇄SS: exactly 1 operation per TCP connection; SS closes after final response.
- SS⇄SS: exactly 1 operation per TCP connection; SS closes after final response.

---

## 2) On-Disk Layout

Root directory: `/var/ss/data`.

### 2.1 Global files in root

- `files.json` (JSON): persistent mapping of `file_id` to `filename`.
- `server.meta` (JSON): stores `{ server_id: u64, free_bytes: u64, files_count: u64, busy: u64 }`. Update on startup and every heartbeat.
- `logs/`: directory for structured logs.

### 2.2 Per-file directory

`/var/ss/data/<file_id>/`

- `original.txt`: base content of the file (UTF-8). After compaction or replication, the entire current file lives here.  
- `append.txt`: append-only store for all newly created sentence bodies (UTF-8). Never truncated except by compaction/reset workflows.
- `.metadata`: metadata file for this `file_id` with fields  
  `{ file_id, filename, owner, size_bytes, word_count, char_count, created_unix, updated_unix, last_access_unix, version }`. No ACLs stored here.
- `.journal`: stores at most **one** full-file undo record (see §9). Durable and fsynced on commit and undo.
- `.idx`: compact in-order snapshot of the current **sentence linked list** layout. Each entry describes a sentence node as a slice `(buf, start, end, sentence_id)`; the on-disk order is the in-file order.

  > **Important:** `.idx` is the persisted layout of the sentence linked list. `original.txt` and `append.txt` store the actual bytes; `.idx` tells us which slices form the current logical file.  
  > `.idx` is fully rewritten from the in-memory sentence list after every commit/undo/revert/replication/compaction.  
  > If `.idx` is missing or corrupt at startup, the SS MUST rebuild the sentence list by tokenizing `original.txt` **only**, truncate `append.txt`, then write a fresh `.idx` and continue. In this rare case, edits that had been committed but not yet folded into `original.txt` (via compaction/replication) are lost; this trade-off is acceptable for this project.

- `checkpoints/`: snapshot files by tag, named `checkpoints/<tag>.snap`. Each snapshot is a full materialization of the file state at checkpoint time.


### 2.3 Atomicity & durability

- Normal edits never mutate existing bytes in `original.txt`; new sentence bytes are appended to `append.txt`, and the sentence linked list is updated to point into either `original.txt` or `append.txt`.
- For a commit, the durable order is: write undo snapshot (`.journal`) → apply edits to disk (`append.txt`, `.metadata`, `.idx`) → mark journal committed. Details in §9.
- `.journal` always contains **at most one** undoable change (or is empty). It is overwritten atomically and fsynced on commit and on undo.

---

## 3) Threading Model

- One **Acceptor** thread handles both listeners (SS-Client and SS-Control).
- One dedicated **NS Worker** thread handles the SS-Control listener and the single persistent NS control connection synchronously (blocking I/O with socket timeouts).
- Client connections (SS-Client) use a **1-fd/1-worker** model:
  - Each accepted client fd is assigned to a single Worker thread that exclusively serves that fd until the operation completes and the socket closes.
  - The WorkerPool maintains exactly **10 fixed worker threads** that remain alive (idle if unassigned) for the entire process lifetime; this is in addition to the dedicated NS control thread.
  - If demand temporarily exceeds those 10 workers, the SS spawns additional threads to cover the load, but these extra threads MUST exit as soon as they complete the connection so the system returns to 10 resident workers.
- Workers use blocking I/O with reasonable socket timeouts. Streaming still uses chunked writes; fairness is inherent because each fd has a dedicated thread.
- Busy metric: atomic counter of active client operations on the SS-Client listener (increment after ticket validation and before processing; decrement on terminal response and close). Included in heartbeats to NS and recorded in `server.meta`.
- Session routing: track `(fd, CorrId)` for the lifetime of the connection. All WRITE_BEGIN/APPLY/COMMIT frames for a given fd MUST reuse the same CorrId.

---

## 4) In-Memory Structures (Sentence Linked List)

### 4.1 Per-file state and caches

Each file that is actively accessed has an in-memory `FileState`:

- `file_id: u64`
- `head: *SentenceNode`
- `tail: *SentenceNode`
- `sentence_count: u64` (number of sentences according to our delimiter rules)
- `loaded: bool` (true when the sentence list has been built from `.idx` or from disk)
- `file_guard`: per-file read/write lock for structural changes (see §7)
- Cached derived counts (word_count, char_count) if desired; canonical values are persisted in `.metadata`.

Global structures:

- `locks: map<(file_id, sentence_id_or_special) → { fd, CorrId }` for sentence-exclusive locks.
- `sessions: map<(fd, CorrId) → WriteSession>` for active WRITE operations.

### 4.2 Buffers

- `BufferId`: `ORIG = 0`, `APPEND = 1`.
- Both buffers are treated as immutable byte arrays:
  - `original.txt` is rewritten only by compaction, replication, checkpoint-revert, or undo.
  - `append.txt` only grows (append-only) between compactions or full rewrites.
- Each **sentence node** references a contiguous byte slice in exactly one buffer.

### 4.3 Sentence node (linked-list payload)

A `SentenceNode` represents a single sentence:

- `buf: u8` (0 = ORIG, 1 = APPEND)
- `start: u64` (inclusive byte offset into the chosen buffer)
- `end: u64` (inclusive byte offset into the chosen buffer)
- `sentence_id: u64` (monotonically increasing per file)
- `prev: *SentenceNode`
- `next: *SentenceNode`

The concatenation of `buf[start..end]` across nodes in list order reconstructs the entire file content.

### 4.4 Linked-list invariants

- `head` is the first sentence in the file; `tail` is the last.
- There are no gaps or overlaps between consecutive sentences in logical file order.
- `sentence_count` is the number of nodes in the list.
- `sentence_id` is unique per file for the lifetime of the in-memory list (not persisted). It is stable across edits within a process but not across restarts.

### 4.5 Locking model (sentence-id authoritative)

- `sentence_id` uniquely identifies a sentence in the current process.
- **Lock key**:
  - For an existing sentence: `(file_id, sentence_id)`.
  - For “append new sentence” (`sentence_number = sentence_count + 1`): a special key `(file_id, APPEND_SENTINEL)`.
- At `WRITE_BEGIN`, the SS uses the public `sentence_number` **once** to locate the relevant node (or append sentinel). After that, it only uses `sentence_id`/APPEND_SENTINEL.
- If the lock is already held by another `(fd, CorrId)`, the SS responds with `FILE_LOCKED`.

### 4.6 List core APIs (internal)

All of these are per-file operations:

- `SentenceNode* select_kth(FileState&, u64 k)`  
  Returns the `k`-th node (1-based) via linear traversal (`O(N)`).
- `SentenceNode* find_by_sentence_id(FileState&, u64 id)`  
  Returns the node whose `sentence_id == id` via linear traversal.
- `void replace_node_with_nodes(FileState&, SentenceNode* victim, vector<SentenceNode*>& new_nodes)`  
  Splices `victim` out of the list and inserts `new_nodes` in its place; updates `head`, `tail`, `sentence_count`.
- `void insert_after(FileState&, SentenceNode* prev_or_null, vector<SentenceNode*>& new_nodes)`  
  Inserts `new_nodes` after `prev_or_null` (or at head if null); updates `head`, `tail`, `sentence_count`.

Snapshot APIs:

- `void save_snapshot_to_idx(FileState&, path)`  
  Opens `.idx`, truncates it, then serializes the current sentence list in logical order as `(buf, start, end, sentence_id)` records. This is always a **full rewrite** of `.idx`.
- `void load_snapshot_from_idx(FileState&, path)`  
  Attempts to rebuild the sentence list from `.idx`.  
  If `.idx` is missing or corrupt, **fall back** to rebuilding the sentence list by tokenizing `original.txt` (and, if you choose, applying rules for `append.txt`), then immediately call `save_snapshot_to_idx` to regenerate `.idx`.

### 4.7 Write session state

`WriteSession` stored under `(fd, CorrId)`:

- `file_id: u64`
- `is_append_mode: bool` (true if started on `sentence_number = sentence_count+1`)
- For existing sentence:
  - `anchor_sentence_id: u64`
- For append:
  - `anchor_prev_sentence_id: u64` or 0 if list was empty when BEGIN ran
- `original_sentence_text: string` (content of the sentence at BEGIN; empty string for append BEGIN)
- `words: vector<string>` (current sentence words; built from `original_sentence_text` and updated by APPLY)
- `user_id: u64`
- `expected_version: u64`
- `begin_wall_time: timestamp` (for idle timeout)

The sentence linked list itself is **not** rebuilt while sessions exist for the file. Long-running maintenance jobs (like compaction) run only when there are no active `WriteSession`s or sentence locks for that file.

---

## 5) Tokenization & Sentence Indexing

Delimiter and word rules are:

- A **sentence** is a maximal substring that ends at `.`, `!`, or `?`, delimiter included.  
  Every such character is a delimiter **even inside tokens**, e.g.:

  - `"e.g."` yields sentences `"e."` and `"g."`.
  - `"Umm... ackchually!"` yields four sentences (three `.` and one `!`).

- If the file does **not** end with a delimiter, any trailing text after the last delimiter is treated as the last sentence with a conceptual delimiter `EOF` (0). This matches the examples and allows editing the final text even if the user forgot a trailing `.` / `!` / `?`.

- A **word** is a maximal sequence of non-space ASCII characters. Words are separated by one or more spaces (`' '`); spaces are not part of any word.

Sentence indexing:

- Sentences are indexed 1-based in the order they appear in the linked list.
- At `WRITE_BEGIN`, the public `sentence_number` must satisfy `1 ≤ sentence_number ≤ sentence_count + 1`:
  - `1..sentence_count` → edit an existing sentence.
  - `sentence_count + 1` → “append new sentence” at the end of the file.
- For an empty file, `sentence_count = 0`, so `sentence_number` **must** be `1`, which is treated as “append first sentence”.
- Any other `sentence_number` is rejected with `BAD_REQUEST` or a more specific error.

---

## 6) Control Plane (NS⇄SS)

Control opcodes and behavior follow the HLD:

- **OP_SS_REGISTER**:
  - On boot, SS connects to NS control and sends `{ server_id?, ss_client_addr/port, ss_control_addr/port, initial FileSummary[] }`.
  - If `server_id` is persisted in `server.meta`, include it; otherwise set to `0` and accept the ID assigned by NS.
- **OP_SS_HEARTBEAT**:
  - Sent every 5 seconds with `{server_id, free_bytes, files_count, busy}`.
  - `free_bytes` from `statfs(/var/ss/data)`.
  - Persist to `server.meta` on send.
- **OP_SS_CREATE**:
  - Create new `<file_id>/` directory.
  - Initialize:
    - `original.txt` empty; `append.txt` empty.
    - `.metadata` with initial values and `version = 1`.
    - `.journal` empty.
    - `.idx` empty (no sentences).
    - `checkpoints/` directory.
  - Update `files.json` under a global `files_json_lock` using read-modify-write + fsync.
- **OP_SS_DELETE**:
  - If there are active sessions or locks for the file, respond `FILE_LOCKED` or `CONFLICT`.
  - Otherwise remove `<file_id>/` directory and its contents.
  - Update `files.json` likewise.
- **OP_SS_LIST_FILES**:
  - Build `FileSummary` from `.metadata` across all `<file_id>/` directories and return.
- **OP_SS_FETCH_FILE**:
  - Materialize the file by iterating the sentence linked list and reading `buf[start..end]` slices.
  - Stream chunks up to 65,536 bytes as `SsFetchChunk`, then `SsFetchDone{status, version}`.
- **OP_SS_FILE_METADATA_REQUEST / RESP**:
  - Reply with the current `FileSummary` from `.metadata`.
- **OP_SS_FILE_UPDATE_NOTIFY** (SS→NS):
  - Send after every state-changing operation (write commit, undo, checkpoint revert, checkpoint create if desired).
- **OP_SS_SYNC_REQUEST** (NS→Replica):
  - Handled as described in §8.

---

## 7) Data Plane (Client⇄SS)

All data-plane requests require ticket validation. Each TCP connection handles **one** logical operation.


### 7.1 READ (`OP_CLIENT_READ`)

1. Validate `Ticket`:
   - `operation == "READ"`.
   - `ticket.server_id` matches this SS (if non-zero).
   - `ticket.file_id` exists.
   - `ticket.expires_unix ≥ now`.
2. Acquire `file_guard[file_id]` in **shared** mode.
3. Ensure `FileState` is loaded:
   - If `.idx` exists and is valid: load sentence linked list from it.
   - Otherwise:
     - Rebuild sentence list by tokenizing `original.txt` (only).
     - Truncate `append.txt`.
     - Persist a fresh `.idx`.
     - (In this fallback path, any edits that depended on `append.txt` are lost.)
4. Traverse the list from `head` to `tail`:
   - For each node, read `buf[start..=end]` from the appropriate file (`original.txt` or `append.txt`) and stream it in chunks up to 65,536 bytes as `ReadChunk`.
5. After the last chunk, send `ReadDone{status=OK, version=current_version}` and close the socket.
6. Release `file_guard[file_id]`.

### 7.2 STREAM (`OP_CLIENT_STREAM`)

1. Validate `Ticket`:
   - `operation == "STREAM"`, `ticket.server_id`, `ticket.file_id`, `ticket.expires_unix` as above.
2. Acquire `file_guard[file_id]` in **shared** mode; ensure the sentence list is loaded as in READ.
3. For each sentence node, materialize its text slice and split into words according to §5.
4. Emit each word in order as `ClientStreamWord{word}` with a delay of **100 ms** between words.
5. After all words are sent, emit `ClientStreamDone{status=OK, version}` and close the socket.
6. If the SS process dies mid-stream, the client will see early socket close and treat it as `STREAM_INTERRUPTED`.

### 7.3 WRITE (BEGIN/APPLY/COMMIT)

#### 7.3.1 BEGIN (`OP_CLIENT_WRITE_BEGIN`)

1. Validate `Ticket`:
   - `operation == "WRITE"`.
   - `ticket.server_id` matches this SS (if non-zero).
   - `ticket.file_id` exists.
   - `ticket.expires_unix ≥ now`.
   - `ticket.user_id` non-zero.
2. Load `FileState` and sentence list as in READ, under **shared** `file_guard`.
3. Determine `sentence_count = sentence_count(file_id)`.

   - If `sentence_number < 1`, respond `BAD_REQUEST`.
   - If `sentence_number > sentence_count + 1`, respond `BAD_REQUEST`.
   - If `sentence_number ≤ sentence_count`:
     - `anchor_node = select_kth(file_state, sentence_number)`.
     - `sentence_id = anchor_node.sentence_id`.
     - Check `locks[(file_id, sentence_id)]` not held; if held, respond `FILE_LOCKED`.
     - Acquire lock `(file_id, sentence_id)` for `(fd, CorrId)`.
     - Read `anchor_node` text into `original_sentence_text`.
   - If `sentence_number == sentence_count + 1` (append mode):
     - Check `locks[(file_id, APPEND_SENTINEL)]` not held; if held, respond `FILE_LOCKED`.
     - Acquire lock `(file_id, APPEND_SENTINEL)` for `(fd, CorrId)`.
     - Set `original_sentence_text = ""`.

4. If `expected_version != 0` and `expected_version != current_version` from `.metadata`, respond `CONFLICT`.
5. Build `words` by splitting `original_sentence_text` into words (space-separated) as per §5.
6. Allocate and store a `WriteSession` in `sessions[(fd, CorrId)]` with:
   - `file_id`, `is_append_mode`, `anchor_sentence_id` or `anchor_prev_sentence_id`,
   - `original_sentence_text`, `words`, `user_id = ticket.user_id`, `expected_version`.
7. Respond `ClientWriteBeginResp{status=OK}`.

#### 7.3.2 APPLY (`OP_CLIENT_WRITE_APPLY`)

For each `ClientWriteApplyReq` on the same `(fd, CorrId)`:

1. Lookup `WriteSession` in `sessions[(fd, CorrId)]`. If absent, respond `BAD_REQUEST`.
2. Validate `word_index`:
   - Let `L = words.size()`.
   - If `word_index < 1 || word_index > L + 1`, respond `BAD_REQUEST` (invalid index).
3. Tokenize `content` by splitting on spaces into `tokens` (possibly multiple words).
4. Insert the new tokens **before** the current word at position `word_index` (1-based):

   - If `word_index == L + 1`, append at the end.
   - Otherwise insert at index `word_index - 1` in the `words` vector.

5. Respond `ClientWriteApplyResp{status=OK}`.

> Semantics: each APPLY *inserts* the new words at the given position, shifting existing words to the right. This matches the example where `3 T-T` turns `"I dont like PNS"` into `"I dont T-T like PNS"`.

#### 7.3.3 COMMIT (`OP_CLIENT_WRITE_COMMIT`)

On `ClientWriteCommitReq` for `(fd, CorrId)`:

1. Lookup and remove the `WriteSession` from `sessions[(fd, CorrId)]`. If not found, respond `BAD_REQUEST`.
2. Acquire `file_guard[file_id]` in **exclusive** mode (short window).
   - Re-validate the ticket `expires_unix` if desired.
3. Materialize the **pre-change file content**:

   - Traverse the sentence list and stream all `buf[start..end]` slices into a `string before_bytes`.
   - Keep `prior_version = current_version` from `.metadata`.

4. **Build the new sentence text** for this WRITE:

   - Join `session.words` with single spaces to get `new_sentence_body`.
   - Run the delimiter tokenizer from §5 on `new_sentence_body` to produce `K ≥ 0` new sentences `S1..SK` (each including its delimiter if present; the last may be EOF-terminated).

5. **Prepare new nodes** for the linked list:

   - For each new sentence `Si`, append its bytes to `append.txt` and record `(buf=APPEND, start, end)` offsets.
   - Construct `SentenceNode` instances for each `Si` (buffer id + offsets, fresh `sentence_id`s).

6. **Write the undo journal** in PREPARED state:

   - Overwrite `.journal` with:

     - `magic = "JNL1"`
     - `state = PREPARED`
     - `file_id`
     - `prior_version`
     - `ts_unix = now`
     - `uid = session.user_id`
     - `before_size = before_bytes.length`
     - `before_bytes` payload

   - `fsync(.journal)`.

7. **Apply in-memory and on-disk state changes**:

   - If `session.is_append_mode == false`:
     - Locate `anchor_node = find_by_sentence_id(file_state, session.anchor_sentence_id)`.
     - If not found, respond `CONFLICT` (logical corruption); release locks and return.
     - Use `replace_node_with_nodes(file_state, anchor_node, new_nodes)` to splice in `S1..SK` in place of the original sentence.
   - If `session.is_append_mode == true`:
     - Insert `new_nodes` **after** current `tail` using `insert_after(file_state, tail, new_nodes)`.

   - Update `.metadata` word/char counts and `size_bytes` based on the linked list, increment `version`, update `updated_unix` and `last_access_unix`, and `fsync(.metadata)`.

   - Persist `.idx` snapshot for the new list and `fsync(.idx)`.

8. **Mark journal committed**:

   - Overwrite `.journal.state` to `COMMITTED` (everything else identical) and `fsync(.journal)`.

9. Release `file_guard[file_id]`.

10. Release the sentence lock:

    - If `is_append_mode`: remove lock `(file_id, APPEND_SENTINEL)`.
    - Else: remove lock `(file_id, anchor_sentence_id)`.

11. Asynchronously (or in the same thread) send `OP_SS_FILE_UPDATE_NOTIFY` to the NS with the updated `FileSummary`.

12. Respond `ClientWriteCommitResp{status=OK, new_version}` and close the socket.

If any error occurs after step 6, the operation fails but the journal still contains the `before_bytes` snapshot so a user UNDO can restore the previous state.

---

## 8) Replication (SS⇄SS)

Replication uses the wire protocol from the HLD.

1. On `OP_SS_SYNC_REQUEST` from NS, the Replica SS receives `{file_id, primary_server_id, sync_ticket}` where `sync_ticket.operation == "SYNC"`.
2. Replica opens an **SS-Client** TCP connection to the Primary using `server_addr:server_port` from `sync_ticket`.
3. Replica sends `OP_SS_SYNC_PULL{ticket}`.
4. Primary streams:

   - First: `SsSyncPullMeta{summary}` (`F_RESP|F_MORE`).
   - Zero or more `SsSyncPullChunk{data}` frames (`F_RESP|F_MORE`) containing the full file bytes.
   - Final: `SsSyncPullDone{status, version}` (`F_RESP`).

5. Replica acquires `file_guard[file_id]` in **exclusive** mode and:

   - Writes the streamed bytes into `original.txt` (overwrite and truncate).
   - Truncates `append.txt` to zero length.
   - Resets `.journal` to EMPTY.
   - Writes `.metadata` using `summary` fields, including `version`.
   - Rebuilds the sentence linked list by tokenizing `original.txt`.
   - Persists the new `.idx` snapshot and `fsync`s.

6. Replica releases `file_guard[file_id]`.
7. Replica sends `OP_SS_SYNC_RESULT{file_id, success=true, note="", new_version=summary.version, status=OK}` to NS.
8. Optionally send `OP_SS_FILE_UPDATE_NOTIFY` to NS as well.

---

## 9) Journaling / UNDO & Crash Recovery

### 9.1 Journal record format (full-file snapshot, last change only)

Purpose: enable UNDO of the **last committed change** on a file without depending on the internal linked-list layout or buffer offsets. We store a snapshot of the entire file content *before* the last change.

`.journal` layout:

- Header:
  - `magic` = `"JNL1"` (4 bytes)
  - `state: u8` with values:
    - `0 = EMPTY` (no undo information)
    - `1 = PREPARED` (journal written, change not fully committed)
    - `2 = COMMITTED` (journal describes the last committed change)
  - `reserved: 3 bytes` (padding)
- Body (little-endian):
  - `file_id: u64`
  - `prior_version: u64` (version of the file just before the change)
  - `ts_unix: i64` (timestamp when the change was committed)
  - `uid: u64` (user id who initiated the change)
  - `before_size: u64` (size of `before_bytes` in bytes)
  - `before_bytes: [before_size]` raw UTF-8 content of the entire file prior to the change

The journal holds **only the last change**. Any new commit overwrites the previous journal record.

### 9.2 Commit sequence & fsync ordering

For each WRITE commit, under exclusive `file_guard[file_id]`:

1. Materialize `before_bytes` (the pre-change full file content) from the current sentence linked list and buffers.
2. Write `.journal` with `state=PREPARED` and the body fields in §9.1; `fsync(.journal)`.
3. Append new sentence bytes to `append.txt` (as described in §7.3) and `fsync(append.txt)` if desired.
4. Update the in-memory linked list to reflect the new sentences (`replace` or `append`).
5. Update `.metadata` with new derived counts and `version = prior_version + 1`; `fsync(.metadata)`.
6. Persist `.idx` snapshot of the updated list; `fsync(.idx)`.
7. Overwrite `.journal.state` to `COMMITTED` and `fsync(.journal)`.

This sequence guarantees that:

- The journal always contains a valid snapshot of the last committed version of the file.
- The journal is **not** used for crash recovery; it is only used when a user explicitly invokes UNDO.

### 9.3 Startup behavior

On SS startup:

- For each file:
  - Attempt to load sentence linked list from `.idx`.
  - If `.idx` is missing or corrupt:
    - Tokenize `original.txt` to rebuild the list.
    - Truncate `append.txt`.
    - Persist a fresh `.idx`.
- `.journal.state` is **ignored for automatic recovery**:
  - If `state == PREPARED`, the record is treated as incomplete and ignored.
  - If `state == COMMITTED`, it describes the last committed change but is used only if a user later calls UNDO.
- The canonical in-memory file state is the sentence list reconstructed at startup. Normally this comes from `.idx`; in the rare fallback case above it is derived solely from `original.txt` (with `append.txt` discarded).

### 9.4 UNDO semantics (user command)

`UNDO <filename>` reverts the **last committed change** to that file, if any.

Preconditions:

- Ticket: `operation == "UNDO"`; `ticket.file_id` matches; `ticket.user_id` non-zero.
- No active WRITE sessions or sentence locks for the file:
  - If any exist, respond `FILE_LOCKED`.
- `.journal` for this file has `state == COMMITTED` and `file_id` matches; otherwise respond with `CONFLICT` or a specific “no undo history” error.

Steps under exclusive `file_guard[file_id]`:

1. Read `.journal` and extract `before_bytes` and `prior_version`.
2. Overwrite `original.txt` with `before_bytes`, truncating to `before_size`.
3. Truncate `append.txt` to empty.
4. Rebuild the sentence linked list by tokenizing the new `original.txt` and persist a new `.idx`, `fsync(.idx)`.
5. Update `.metadata`:
   - Recompute `size_bytes`, `word_count`, `char_count`.
   - Set `version = prior_version + 1` (undo is itself a new change).
   - Update `updated_unix` and `last_access_unix`; `fsync(.metadata)`.
6. Clear the journal: overwrite `.journal` with `state = EMPTY` and no body; `fsync(.journal)`.
7. Release `file_guard[file_id]`.
8. Send `OP_SS_FILE_UPDATE_NOTIFY` with the new `FileSummary`.
9. Respond `ClientUndoResp{status=OK, new_version}` and close.

After a successful UNDO, there is no further undo history for that file until a new commit happens (single-step undo).

---

## 10) Compaction / Rebuild

Compaction folds `append.txt` into `original.txt` so `append` and the sentence layout remain bounded. It does **not** break the undo journal because the journal stores pre-change full-file bytes, independent of layout.

Trigger: periodically (e.g., every 180 seconds) or based on `append.txt` size. Compaction MUST NOT run if the file has:

- Active sentence locks, or
- Active write sessions.

Steps:

1. Acquire `file_guard[file_id]` in **exclusive** mode.
2. Materialize the full file by traversing the sentence linked list and buffers.
3. Overwrite `original.txt` with this materialized content; `fsync(original.txt)`.
4. Truncate `append.txt` to empty; `fsync(append.txt)`.
5. Rebuild the sentence linked list by tokenizing the new `original.txt`.
6. Persist `.idx` for the rebuilt linked list and `fsync(.idx)`.
7. Release `file_guard[file_id]`.

`.journal` is left unchanged by compaction. Since compaction preserves the logical file bytes, the `before_bytes` snapshot in `.journal` remains valid for UNDO.

---

## 11) Logging, Metrics & Heartbeats

Per request log line:

```text
{ timestamp, role="SS", corr_id, opcode_name, opcode_number,
  user_id_or_empty, file_id_or_zero, server_id,
  source_ip, source_port, destination_ip, destination_port,
  latency_ms, error_code }
  ```
