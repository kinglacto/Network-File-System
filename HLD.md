# Distributed Text File System — **Interoperable High-Level Design (HLD)**

## 0) Boot & Deployment Assumptions

* **Single NS** is authoritative for users, file catalog, ACLs, and placements.
* **Many SS**. Each SS exposes 2 listeners: **SS-Client** (for data ops from Clients/other SS in replication) and **SS-Control** (for NS commands).
* **Many Clients**.
* **Default ports** (may be overridden via CLI/env):

  * NS for Clients: `0.0.0.0:7000`
  * NS for SS (control): `0.0.0.0:7001`
  * SS-Client: `0.0.0.0:7200`
  * SS-Control: `0.0.0.0:7201`
* **Security model**: Identities are “basic id” (username/user_id for Clients; server_id for SS) plus short-lived **tickets**
  issued by the NS for Client→SS and SS→SS data operations. Tickets embed the destination server, operation, file_id,
  user_id and expiry; they are opaque to Clients but validated by SS.

---

## 1) Global Frame, Flags & Conventions

### 1.1 Transport Frame (binary header + Protobuf payload)

All application messages are framed as:

| Field (little-endian) | Size | Notes                                           |
| --------------------- | ---: | ----------------------------------------------- |
| Magic                 |    4 | ASCII `NFS1` = `0x31 0x53 0x46 0x4E`            |
| Version               |    1 | Protocol version = `0x01`                       |
| HeaderLen             |    1 | **= 30** for this version                       |
| Opcode                |    2 | See §2                                          |
| Flags                 |    2 | Bitfield (below)                                |
| CorrId                |   16 | UUIDv4 (128-bit). End-to-end **Correlation ID** |
| PayloadLen            |    4 | uint32 length in bytes                          |

> **Header size is 30 bytes** exactly.

**Flags (bitmask)**

* `0x0001` = `F_REQ` (request)
* `0x0002` = `F_RESP` (response)
* `0x0004` = `F_ERROR` (non-zero `error_code` in payload)
* `0x0008` = `F_MORE` (chunked continuation)
* `0x0010` = `F_STOP` (graceful end-of-session intent)
* `0x0020` = `F_HEARTBEAT` (ping/pong on control channels)

**Rules**

* Exactly one of `F_REQ` / `F_RESP` must be set.
* One request ⇒ one terminal response with the same **CorrId**.
* Chunking uses `F_MORE` on intermediate frames.

### 1.2 Encoding

* Header is fixed as above.
* Payload is **Protocol Buffers v3** message per opcode.
* Strings are **UTF-8**. File bytes are **UTF-8 text**.

---

## 2) Opcodes (wire-stable)

Opcode space is partitioned:

| Range           | Direction       | Purpose                                                       |
| --------------- | --------------- | ------------------------------------------------------------- |
| `0x0001–0x00FF` | **Client ⇄ NS** | Accounts, catalog, ACLs, tickets, exec                        |
| `0x0100–0x01FF` | **NS ⇄ SS**     | Registration, control, file lifecycle, metadata, replication  |
| `0x0200–0x02FF` | **Client ⇄ SS** | Read/Write/Stream/Undo/Checkpoints data plane                 |
| `0x0300–0x03FF` | **SS ⇄ SS**     | Replication (uses SYNC tickets) over the SS-Client port       |

### 2.1 Assigned opcodes

**Client⇄NS**

* `0x0001` `OP_REGISTER`
* `0x0002` `OP_LOGIN`
* `0x0004` `OP_DISCONNECT`
* `0x0005` `OP_VIEW`
* `0x0006` `OP_INFO`
* `0x0007` `OP_LIST_USERS`
* `0x0008` `OP_ADD_ACCESS`
* `0x0009` `OP_REM_ACCESS`
* `0x000A` `OP_CREATE`
* `0x000B` `OP_DELETE`
* `0x000C` `OP_EXECUTE`
* `0x0021` `OP_READ_TICKET`
* `0x0022` `OP_WRITE_TICKET`
* `0x0023` `OP_STREAM_TICKET`
* `0x0024` `OP_UNDO_TICKET`       
* **Checkpoints (tickets)**

  * `0x0040` `OP_CHECKPOINT_TICKET`
  * `0x0041` `OP_VIEWCHECKPOINT_TICKET`
  * `0x0042` `OP_REVERT_TICKET`
  * `0x0043` `OP_LISTCHECKPOINTS_TICKET`

**NS⇄SS**

* `0x0101` `OP_SS_REGISTER`
* `0x0102` `OP_SS_HEARTBEAT`
* `0x0110` `OP_SS_CREATE`
* `0x0111` `OP_SS_DELETE`
* `0x0112` `OP_SS_LIST_FILES`
* `0x0113` `OP_SS_FETCH_FILE`
* **Per-write metadata reporting**

  * `0x0114` `OP_SS_FILE_UPDATE_NOTIFY`   
  * `0x0115` `OP_SS_FILE_METADATA_REQUEST`
  * `0x0116` `OP_SS_FILE_METADATA_RESP`  
* **Replication control**

  * `0x0120` `OP_SS_SYNC_REQUEST`          (NS→Replica SS)
  * `0x0121` `OP_SS_SYNC_RESULT`           (Replica SS→NS)

**Client⇄SS**

* `0x0201` `OP_CLIENT_READ`
* `0x0202` `OP_CLIENT_WRITE_BEGIN`
* `0x0203` `OP_CLIENT_WRITE_APPLY`
* `0x0204` `OP_CLIENT_WRITE_COMMIT`  (client’s `ETIRW`)
* `0x0205` `OP_CLIENT_STREAM`
* `0x0206` `OP_CLIENT_UNDO`
* **Checkpoints (data)**

  * `0x0240` `OP_CLIENT_CHECKPOINT_CREATE`
  * `0x0241` `OP_CLIENT_CHECKPOINT_VIEW`
  * `0x0242` `OP_CLIENT_CHECKPOINT_REVERT`
  * `0x0243` `OP_CLIENT_CHECKPOINT_LIST`

**SS⇄SS (replication over SS-Client listener)**

* `0x0301` `OP_SS_SYNC_PULL`  (Replica→Primary: “stream me file by ticket”)
---

## 3) Authentication & Session Semantics (Client⇄NS)

### 3.1 Accounts & login (no separate AUTH step)

* **Unique usernames**. On `REGISTER`, NS assigns numeric `user_id`.
* **LOGIN** authenticates the connection as that **user_id**. There is **no session id**.
* **Connection lifetime**: up to **30 minutes** from successful LOGIN. NS will:

  * accept requests until the 30-min window ends; after that, reject new requests,
  * **disconnect after all in-flight correlation IDs complete**, or immediately on `OP_DISCONNECT` / `F_STOP`.

### 3.2 Tickets for data plane & replication

* NS issues **protobuf `Ticket` structs** (no JWT). Fields (all must be populated; use `0` when a numeric value is unknown):

  * `server_addr` / `server_port`: target SS-Client listener for the op (client-facing tickets only).
  * `server_id`: authoritative SS id expected to service the ticket.
  * `file_id`: primary key for the file.
  * `user_id`: who requested the ticket (0 for NS-internal replication).
  * `version`: file version observed when the ticket was issued (used for optimistic locking; `0` if not known).
  * `op`: literal operation string ∈ { `READ`, `WRITE`, `STREAM`, `UNDO`, `CHECKPOINT_*`, `SYNC` }.
  * `expires_unix`: absolute UNIX seconds, NS ensures ≤ 60 s lifetime.
* Clients send the entire serialized `Ticket` to the SS alongside any op-specific parameters.
* SS validates `file_id`, `server_id`, `op`, and `expires_unix` against its own `server_id` and wall clock — no crypto.
* For **SS→SS** sync, the NS hands a `Ticket` with `op=SYNC`, `server_addr` of the **Primary**, and `user_id=0`; the
  Replica uses it to open SS-Client→Primary and stream data.

---

## 4) File Model, Tokenization & Locks (SS-authoritative)

* **File identity**: **`file_id` is primary** in all data plane ops. **Filenames are globally unique** (enforced by NS), but client CLI still uses names; NS resolves to `file_id`.
* **Sentence**: maximal substring ending with `.`, `!`, or `?`. Every such mark is a delimiter **even inside tokens** (e.g., `e.g.`).
* **Word**: ASCII sequence without spaces.
* **Locking**: `WRITE_BEGIN(file_id, sentence_number)` acquires **exclusive lock** for that sentence; reads are concurrent.
* **Reindexing**: on commit, SS re-tokenizes and re-numbers public sentence indices. (No mapping is returned in this rev; clients should re-query if needed.)

---

## 5) Access Control

* Owner always has R/W.
* `ADDACCESS -R` adds read; `-W` adds write (and read). `REMACCESS` removes all.
* NS enforces ACLs for control plane; SS authorizes data plane via ticket fields (`user_id`, `op`, `expires_unix`).

---

## 6) Logging & Error Codes

### 6.1 Structured logs

All components MUST log per-request lines with at least: timestamp, side (NS/SS/Client), `corr_id`, opcode name/number, user (if any), `file_id` (if any), `server_id` (if any), source IP/port, destination IP/port, latency, result.

### 6.2 Error codes (universal and **extensible**)

| Code | Name                |
| ---: | ------------------- |
|    0 | OK                  |
| 1001 | BAD_REQUEST         |
| 1002 | VERSION_UNSUPPORTED |
| 1101 | UNAUTHORIZED        |
| 1102 | SESSION_EXPIRED     |
| 1103 | FORBIDDEN           |
| 1204 | NOT_FOUND           |
| 1205 | NAME_EXISTS         |
| 1210 | FILE_LOCKED         |
| 1211 | CONFLICT            |
| 1301 | SS_UNAVAILABLE      |
| 1302 | STREAM_INTERRUPTED  |
| 1401 | EXECUTION_FAILED    |
| 1500 | INTERNAL_ERROR      |
| 1900 | NOT_IMPLEMENTED     |

**IMPORTANT:** *Error codes are subject to future change.* Any developer may add codes; **all components MUST handle and surface unknown error codes gracefully** (treat as failure, show message, do not crash).

Every response payload includes `{error_code:uint32, error_message:string?}` as `Status`.

---

## 7) Socket Roles & State Machines

> Transport is raw **TCP** (no TLS). Keepalives are supported but not mandated.

### 7.1 Client ⇄ NS (persistent control channel)

States: `CONNECTED → LOGGED_IN → READY → CLOSING`

Transitions:

1. Client connects; it may issue `OP_REGISTER`.
2. `OP_LOGIN{username}` → NS authenticates & binds connection to `user_id`.
3. Client issues control ops: `VIEW/INFO/CREATE/DELETE/ACL/TICKETS/EXEC/…`.
4. Client may send `OP_DISCONNECT` or header with `F_STOP`. NS also ends session when **30 min** have elapsed and all in-flight CorrIds complete.

### 7.2 Client ⇄ SS (ephemeral data channels; **1 operation per TCP**)

* Client obtains relevant **ticket** from NS.
* Open **new TCP** to SS-Client port; send exactly one data operation (READ/WRITE*/STREAM/UNDO/CHECKPOINT*).
* SS processes and **closes** the socket after final response.
* If SS fails mid-stream: socket closes; client surfaces `STREAM_INTERRUPTED`.

### 7.3 NS ⇄ SS (persistent control)

* SS connects to NS’s SS-Control, sends `OP_SS_REGISTER`, then periodic `OP_SS_HEARTBEAT`.
* NS may send `CREATE/DELETE/LIST/ FETCH/ METADATA_REQUEST/ SYNC_REQUEST`.

---

## 8) Protobuf Schemas (authoritative)

> **All fields are required.** Even when a value is “unknown” (e.g., version hints), the field must be present (use
> sentinel values such as `0`). Unknown fields must still be ignored (protobuf v3 forward-compatibility).

### 8.1 Common

```protobuf
syntax = "proto3";
package nfs;

message Empty {}

message Status {
  uint32 error_code = 1;   // 0 = OK
  string error_message = 2;
}

message Ticket {
  string server_addr = 1;   // always provided, even for replica tickets
  uint32 server_port = 2;   // always provided
  uint64 file_id = 3;
  uint64 user_id = 4;
  uint64 server_id = 5;
  uint64 version = 6;       // use 0 if caller has no optimistic-lock hint
  uint64 expires_unix = 7;  // unix seconds, <= 60s lifetime
  string operation = 8;     // literal (READ/WRITE/...)
}

message FileSummary {
  uint64 file_id = 1;
  string filename = 2;          // globally unique name
  string owner = 3;             // owner username
  uint64 size_bytes = 4;
  uint64 word_count = 5;
  uint64 char_count = 6;
  int64 created_unix = 7;
  int64 updated_unix = 8;
  int64 last_access_unix = 9;
  repeated string placements = 10; // "ss:<server_id>"
  uint64 version = 11;
}
```

### 8.2 Client ⇄ NS

```protobuf
message RegisterReq { string username = 1; }
message RegisterResp { Status status = 1; uint64 user_id = 2; }

message LoginReq { string username = 1; }
message LoginResp { Status status = 1; uint64 user_id = 2; int64 expires_unix = 3; } // connection bound to this user

// VIEW flags (bitmask):
// 0x1 = VIEW_ALL   (like -a: show all files on system)
// 0x2 = VIEW_LONG  (like -l: include details/metadata)
// Examples:
// "VIEW"     -> flags = 0
// "VIEW -a"  -> flags = 1
// "VIEW -l"  -> flags = 2
// "VIEW -al" -> flags = 3
message ViewReq { uint32 view_flags = 1; }
message ViewResp { Status status = 1; repeated FileSummary files = 2; }

message InfoReq { string filename = 1; } // NS resolves to file_id
message InfoResp { Status status = 1; FileSummary info = 2;
  repeated string readers = 3; repeated string writers = 4; }

message ListUsersReq {}
message UserSummary { string username = 1; uint64 user_id = 2; }
message ListUsersResp { Status status = 1; repeated UserSummary users = 2; }

enum AccessMode { READ = 0; WRITE = 1; }
message AddAccessReq { string filename = 1; string target_user = 2; AccessMode mode = 3; }
message RemAccessReq { string filename = 1; string target_user = 2; }
message MutateAccessResp { Status status = 1; }

message CreateReq { string filename = 1; }
message CreateResp { Status status = 1; uint64 file_id = 2; } // no server_id here

message DeleteReq { string filename = 1; }
message DeleteResp { Status status = 1; }

// Tickets (NS resolves filename → file_id and placement)
message ReadTicketReq { string filename = 1; }
message WriteTicketReq { string filename = 1; uint32 sentence_number = 2; }
message StreamTicketReq { string filename = 1; }
message UndoTicketReq { string filename = 1; } // added

message TicketResp { Status status = 1; Ticket ticket = 2; }

// Exec still runs on NS; NS fetches file by file_id
message ExecReq { string filename = 1; }
message ExecResp { Status status = 1; bytes stdout = 2; bytes stderr = 3; sint32 exit_code = 4; }

// Checkpoint tickets
message CheckpointTicketReq { string filename = 1; string tag = 2; }         // for CREATE/VIEW/REVERT
message ListCheckpointsTicketReq { string filename = 1; }
message CheckpointTicketResp { Status status = 1; Ticket ticket = 2; }
```

### 8.3 NS ⇄ SS

```protobuf
message SsRegisterReq {
  uint64 server_id = 1;               // set to 0 if requesting a new assignment
  string ss_client_addr = 2;          // host/IP for clients or replicas
  uint32 ss_client_port = 3;
  string ss_control_addr = 4;         // host/IP for NS control
  uint32 ss_control_port = 5;
  repeated FileSummary files = 6;     // initial catalog
}
message SsRegisterResp { Status status = 1; uint64 assigned_server_id = 2; }

// Heartbeat includes utilization for load-balancing
message SsHeartbeat {
  uint64 server_id = 1;
  uint64 free_bytes = 2;
  uint64 files = 3;
  uint64 busy = 4;   // number of active client ops (UINT64 used; "uint65" not supported in protobuf)
}
message SsHeartbeatResp { Status status = 1; }

// Lifecycle
message SsCreateReq { uint64 server_id = 1; uint64 file_id = 2; string filename = 3; string owner = 4; }
message SsCreateResp { Status status = 1; }

message SsDeleteReq { uint64 server_id = 1; uint64 file_id = 2; string filename = 3; }
message SsDeleteResp { Status status = 1; }

message SsListFilesReq { uint64 server_id = 1; }
message SsListFilesResp { Status status = 1; repeated FileSummary files = 2; }

message SsFetchFileReq { uint64 server_id = 1; uint64 file_id = 2; }
message SsFetchChunk { bytes data = 1; }
message SsFetchDone { Status status = 1; uint64 version = 2; }

// SS → NS metadata notify after every write/undo/change
message SsFileUpdateNotify {
  uint64 server_id = 1;
  uint64 file_id = 2;
  FileSummary summary = 3;   // updated counts/version/timestamps
}
message SsFileUpdateNotifyResp { Status status = 1; }

// NS → SS on-demand metadata request
message SsFileMetadataRequest { uint64 server_id = 1; uint64 file_id = 2; }
message SsFileMetadataResp { Status status = 1; FileSummary summary = 2; }

// Replication orchestration: NS tells Replica SS to sync from Primary
message SsSyncRequest {
  uint64 file_id = 1;
  uint64 primary_server_id = 2;
  Ticket sync_ticket = 3;    // op=SYNC, aud=primary SS, grants read
}
message SsSyncResult {
  uint64 file_id = 1;
  bool success = 2;
  string note = 3;
  uint64 new_version = 4;
  Status status = 5;
}
```

### 8.4 Client ⇄ SS (data plane; **ticket-driven**)

```protobuf
message ClientReadReq { Ticket ticket = 1; }
message ReadChunk { bytes data = 1; }
message ReadDone { Status status = 1; uint64 version = 2; }

message ClientWriteBeginReq {
  Ticket ticket = 1;
  uint32 sentence_number = 2;
  uint64 expected_version = 3; // may be 0 if client doesn't care
}
message ClientWriteBeginResp { Status status = 1; } // no write_session_id

// IMPORTANT: For write flows, client MUST reuse the SAME header CorrId across
// Begin → Apply* → Commit on this TCP connection. SS keys the in-flight write
// session by (fd, CorrId). This replaces any write_session_id.
message ClientWriteApplyReq { uint32 word_index = 1; string content = 2; }
message ClientWriteApplyResp { Status status = 1; }

message ClientWriteCommitReq {} // same CorrId as Begin/Apply
message ClientWriteCommitResp { Status status = 1; uint64 new_version = 2; } // no reindex_map

message ClientStreamReq { Ticket ticket = 1; }
message ClientStreamWord { string word = 1; }  // one every 100 ms
message ClientStreamDone { Status status = 1; uint64 version = 2; }

message ClientUndoReq { Ticket ticket = 1; }
message ClientUndoResp { Status status = 1; uint64 new_version = 2; }

// Checkpoints
message ClientCheckpointCreateReq { Ticket ticket = 1; string tag = 2; }
message ClientCheckpointCreateResp { Status status = 1; uint64 version = 2; }

message ClientCheckpointViewReq { Ticket ticket = 1; string tag = 2; }
message ClientCheckpointViewChunk { bytes data = 1; }
message ClientCheckpointViewDone { Status status = 1; uint64 version = 2; }

message ClientCheckpointRevertReq { Ticket ticket = 1; string tag = 2; }
message ClientCheckpointRevertResp { Status status = 1; uint64 new_version = 2; }

message ClientCheckpointListReq { Ticket ticket = 1; }
message ClientCheckpointListResp { Status status = 1; repeated string tags = 2; }
```

### 8.5 SS ⇄ SS (replication over SS-Client)

```protobuf
// Replica SS uses the sync ticket to pull from Primary SS.
// The Primary SS treats this exactly like a READ by another "client SS".
message SsSyncPullReq { Ticket ticket = 1; }
// First response frame (F_RESP|F_MORE) carries metadata for the file
message SsSyncPullMeta { FileSummary summary = 1; }
// Zero or more chunk frames (F_RESP|F_MORE) carry file bytes
message SsSyncPullChunk { bytes data = 1; }
// Final response frame (F_RESP) terminates the stream
message SsSyncPullDone { Status status = 1; uint64 version = 2; }
```

---

## 9) CLI → Wire Mapping (Client behavior)

### 9.1 Session

* `REGISTER <username>` → `OP_REGISTER`
* `LOGIN <username>` → `OP_LOGIN` (connection becomes authenticated as `<user_id>` for 30 minutes maximum)
* Optional end: `OP_DISCONNECT` or send a frame with `F_STOP`.

### 9.2 Discovery & metadata

* `VIEW` flags map to `ViewReq.view_flags`:

  * `VIEW` → `0`
  * `VIEW -a` → `1` (VIEW_ALL)
  * `VIEW -l` → `2` (VIEW_LONG)
  * `VIEW -al` → `3` (both)
* `INFO <filename>` → `OP_INFO` (NS resolves to `file_id`).
* `LIST` → `OP_LIST_USERS`.

### 9.3 Lifecycle

* `CREATE <filename>` → `OP_CREATE` → returns `file_id` (no `server_id`).
* `DELETE <filename>` → `OP_DELETE`.

### 9.4 Read

1. Client→NS `OP_READ_TICKET{filename}`
2. NS→Client `Ticket{file_id, operation=READ, server_addr, server_port, version}`
3. Client→SS `OP_CLIENT_READ{ticket}` on a **new TCP**
4. SS streams `ReadChunk*` then `ReadDone` and **closes**.

### 9.5 Stream

Same as READ but opcode `OP_CLIENT_STREAM`; SS sends `ClientStreamWord` every **100 ms**; finish with `ClientStreamDone`.

### 9.6 Write (sentence-locked; word-level updates; **CorrId drives the session**)

1. Client→NS `OP_WRITE_TICKET{filename, sentence_number}`
2. Client→SS: **new TCP**, send `OP_CLIENT_WRITE_BEGIN{ticket, sentence_number, expected_version}`
3. For each CLI line `"<word_index> <content>"` send `OP_CLIENT_WRITE_APPLY`

   * **Use the SAME header CorrId** for Begin, all Apply, and Commit frames.
   * `content` may contain `.?!` which split into sentences within the session buffer.
4. On `ETIRW`, send `OP_CLIENT_WRITE_COMMIT` and receive `new_version`; SS **closes**.

### 9.7 Undo

* `UNDO <filename>` → Client→NS `OP_UNDO_TICKET`; Client→SS `OP_CLIENT_UNDO{ticket}` → `new_version`.

### 9.8 Access

* `ADDACCESS -R <file> <user>` → `OP_ADD_ACCESS` (READ).
* `ADDACCESS -W <file> <user>` → `OP_ADD_ACCESS` (WRITE).
* `REMACCESS <file> <user>` → `OP_REM_ACCESS`.

### 9.9 Checkpoints

* `CHECKPOINT <file> <tag>`
  Client→NS `OP_CHECKPOINT_TICKET{filename, tag}` → Client→SS `OP_CLIENT_CHECKPOINT_CREATE{ticket, tag}`
* `VIEWCHECKPOINT <file> <tag>`
  Ticket then `OP_CLIENT_CHECKPOINT_VIEW` (stream chunks + done)
* `REVERT <file> <tag>`
  Ticket then `OP_CLIENT_CHECKPOINT_REVERT`
* `LISTCHECKPOINTS <file>`
  Ticket then `OP_CLIENT_CHECKPOINT_LIST`

### 9.10 Exec

* `EXEC <filename>` → `OP_EXECUTE` (NS fetches via control channel and executes; output returned verbatim).

---

## 10) NS Functional Contract

1. **User registry**: unique usernames → `user_id`.
2. **Login**: binds TCP connection to `user_id` for **≤ 30 min**.
3. **Catalog & search**: enforce **unique filenames**, maintain filename index, support `VIEW` flags bitmask and `INFO`.
4. **ACLs**: enforce for control ops; reflect granted permissions by stamping `user_id`/`op` into tickets.
5. **Tickets**: mint protobuf `Ticket` payloads (`server_addr`, `server_port`, `file_id`, `user_id`, `server_id`, `operation`,
   `version`, `expires_unix`). Issue **UNDO** and **Checkpoint** tickets as separate opcodes.
6. **Placement**: on `CREATE`, select a hosting SS; keep the mapping `file_id → server_id(s)`.
7. **Proxy** to SS for control: `CREATE/DELETE/LIST/FETCH`.
8. **Exec**: fetch file by `file_id` from SS; run sandboxed; stream back stdout/stderr.
9. **NS⇄SS management**:

   * Accept `OP_SS_REGISTER`, track `server_id`.
   * Handle `OP_SS_HEARTBEAT` with `{free_bytes, files, busy}` for load-balancing.
   * Receive `OP_SS_FILE_UPDATE_NOTIFY` after every write/undo/change and update catalog counts/versions.
   * Serve `OP_SS_FILE_METADATA_REQUEST` to refresh info on demand.
10. **Replication orchestration**:

* For each replica target: send `OP_SS_SYNC_REQUEST{file_id, primary_server_id, sync_ticket}` (ticket has `op=SYNC` and `aud=primary`).
* Accept `OP_SS_SYNC_RESULT` upon completion.
* NS MUST only issue `OP_SS_SYNC_REQUEST` when the Primary SS is healthy (recent heartbeat within the configured miss threshold). Otherwise, queue or retry later.

---

## 11) SS Functional Contract

1. **Persistent store** per `file_id`: UTF-8 text, metadata, and WAL enabling crash recovery & `UNDO`.
2. **Registration**: on boot, connect to NS control; send `OP_SS_REGISTER` incl. SS-Client and SS-Control addresses/ports, and initial catalog.
3. **Heartbeat**: periodically send `OP_SS_HEARTBEAT{free_bytes, files, busy}`.
4. **Data ops (Client/Replica as “client”)**:

   * **READ**: stream `ReadChunk*` then `ReadDone{version}`; close.
   * **STREAM**: send `ClientStreamWord` every **100 ms**; end with `ClientStreamDone`; close.
  * **WRITE**: honor ticket (op=WRITE), take sentence lock on `WRITE_BEGIN`; during Apply, mutate session buffer; on Commit, append to WAL, apply, bump `version`, **no reindex map**, release lock; close.
   * **UNDO**: revert last committed change; bump `version`; close.
   * **Checkpoints**: create, view (stream), revert, list tags; close.
5. **Post-change metadata**: immediately send `OP_SS_FILE_UPDATE_NOTIFY` with updated `FileSummary` after **every write/undo/change** (including checkpoint-revert).
6. **Control from NS**: perform `CREATE/DELETE`, respond to `LIST_FILES`, fulfill `FETCH_FILE`, and serve `FILE_METADATA_REQUEST`.
7. **Replication (as Replica SS)**:

   * On `OP_SS_SYNC_REQUEST`: use `sync_ticket` to open **SS-Client→Primary** connection and send `OP_SS_SYNC_PULL{ticket}`.
   * Read full content stream; **overwrite** local file entirely; update metadata/version; send `OP_SS_SYNC_RESULT` to NS (and notify the Primary if policy demands).
   * Close all sockets on completion.

---

## 12) Storage Semantics (normative)

* **Tokenization**:

  * A sentence ends at `.`, `!`, or `?`, delimiter included in that sentence.
  * Words split on spaces (`0x20`).
* **Locking**: sentence-exclusive during write; other sentences can be written by others concurrently; reads always allowed.
* **Versioning**: monotonic `version` increments on each commit/undo/revert/checkpoint create (implementation choice: create may or may not bump; but notify NS with current version).
* **Index renumbering**: done at commit; **no mapping** returned to client.

---

## 13) Replication Workflow (normative)
0. Precondition: Primary SS is healthy with a recent heartbeat (within configured tolerance). If not, NS defers issuing sync.
1. **NS** decides to sync `file_id` from **Primary** to **Replica**.
2. NS issues `SYNC` ticket (equivalent to READ ticket) with `aud=Primary SS`.
3. NS sends `OP_SS_SYNC_REQUEST{file_id, primary_server_id, sync_ticket}` to **Replica SS**.
4. Replica opens **new TCP** to **Primary SS-Client**, sends `OP_SS_SYNC_PULL{ticket}`.
5. Primary responds with one metadata frame `SsSyncPullMeta{summary}` (F_RESP|F_MORE), then zero or more `SsSyncPullChunk{data}` frames (F_RESP|F_MORE), then terminal `SsSyncPullDone{status, version}` (F_RESP).
6. Replica writes a fresh `original.txt` from chunks, clears `append.txt`, rewrites `.idx`, resets `.journal`, and writes `.metadata` using `summary` fields (including `version`).
7. Replica replies to NS with `OP_SS_SYNC_RESULT{success, new_version}`; NS updates placement state.

---

## 14) Concurrency & Queues (informative but consistent)

* Each side uses one **acceptor** thread and **N worker** threads with `epoll`.
* NS uses your **threshold-doubling** FD assignment across workers.
* Each worker maintains `(fd, CorrId) → state` and per-thread inbound/outbound queues for inter-worker routing (NS client-side workers <→ SS-side workers).
* For **WRITE** flows on SS, the in-flight write is bound to `(fd, CorrId)`—**no `write_session_id` exists**.

---

## 15) End-to-End Flows (normative)

### 15.1 READ

1. Client→NS: `OP_READ_TICKET{filename}`
2. NS→Client: `Ticket{file_id, operation, server_addr, server_port, version}`
3. Client→SS: `OP_CLIENT_READ{ticket}` (new TCP)
4. SS→Client: `ReadChunk*` → `ReadDone` → close.

### 15.2 WRITE

1. Client→NS: `OP_WRITE_TICKET{filename, sentence_number}`
2. Client→SS: `OP_CLIENT_WRITE_BEGIN{ticket, sentence_number, expected_version}`
3. Client→SS: `OP_CLIENT_WRITE_APPLY{word_index, content}` repeated; **reuse same CorrId** as Begin.
4. Client→SS: `OP_CLIENT_WRITE_COMMIT{}` (same CorrId) → `new_version`; SS closes.

### 15.3 STREAM

* Ticket, then `OP_CLIENT_STREAM{ticket}`; words at **100 ms**; done; close.

### 15.4 UNDO

* Client→NS: `OP_UNDO_TICKET{filename}`
* Client→SS: `OP_CLIENT_UNDO{ticket}` → `new_version`; close.

### 15.5 CHECKPOINTS

* `CHECKPOINT` → ticket → `OP_CLIENT_CHECKPOINT_CREATE{ticket, tag}` → `version`
* `VIEWCHECKPOINT` → ticket → `OP_CLIENT_CHECKPOINT_VIEW` (stream + done)
* `REVERT` → ticket → `OP_CLIENT_CHECKPOINT_REVERT` → `new_version`
* `LISTCHECKPOINTS` → ticket → `OP_CLIENT_CHECKPOINT_LIST` → `tags[]`

### 15.6 CREATE / DELETE

* `CREATE`: Client→NS; NS selects SS; NS→SS `OP_SS_CREATE`; SS→NS ack; NS→Client `file_id`.
* `DELETE`: similar with `OP_SS_DELETE`.

### 15.7 EXEC

* `EXEC <filename>` → NS fetches `file_id` from SS using `OP_SS_FETCH_FILE` (chunks) and executes; returns output verbatim.

### 15.8 METADATA AFTER CHANGE

* After any write/undo/revert/checkpoint-create, SS → NS: `OP_SS_FILE_UPDATE_NOTIFY{file_id, summary}`.

---

## 16) Wire Example (byte-level)

**Header** for a `OP_LOGIN` request with 24-byte payload:

```
Magic      : 4E 46 53 31        # 'NFS1'
Version    : 01
HeaderLen  : 1E                 # decimal 30
Opcode     : 02 00              # OP_LOGIN
Flags      : 01 00              # F_REQ
CorrId     : <16 bytes UUID>
PayloadLen : 18 00 00 00        # 24
```

Payload is protobuf‐encoded `LoginReq{ username: "alice" }`.

---

## 17) Compliance Checklists

**Client**

* [ ] Implement REGISTER/LOGIN, keep TCP open ≤ 30 min, send `F_STOP`/`OP_DISCONNECT` when done.
* [ ] Map CLI to opcodes (§9).
* [ ] Always propagate **CorrId**; for WRITE, reuse CorrId across Begin/Apply/Commit.
* [ ] For data ops, obtain ticket then open **new** TCP to SS; close after op.

**Name Server**

* [ ] Enforce unique usernames & filenames; map to `user_id` / `file_id`.
* [ ] Issue tickets (READ/WRITE/STREAM/UNDO/CHECKPOINT*/SYNC) with claims in §3.2.
* [ ] Maintain catalog, placements, ACLs; implement `VIEW` flags bitmask.
* [ ] Orchestrate create/delete; handle SS register/heartbeat (`busy` considered for load balancing).
* [ ] Receive `OP_SS_FILE_UPDATE_NOTIFY` and serve `FILE_METADATA_REQUEST`.
* [ ] Orchestrate replication via `OP_SS_SYNC_REQUEST` / track `OP_SS_SYNC_RESULT`.
* [ ] Provide `EXEC`.

**Storage Server**

* [ ] Register/heartbeat (`free_bytes`, `files`, `busy`).
* [ ] Validate ticket; 1 op per TCP; close afterwards.
* [ ] Implement sentence tokenization, sentence lock, word-level updates with `.?!` splits.
* [ ] WAL & version; `UNDO`; checkpoints (create/view/revert/list).
* [ ] After every change, send `OP_SS_FILE_UPDATE_NOTIFY`.
* [ ] Serve `FILE_METADATA_REQUEST`, `FETCH_FILE`.
* [ ] As Replica, perform `SYNC_PULL` from Primary using ticket; overwrite file; send `SYNC_RESULT`.

---
