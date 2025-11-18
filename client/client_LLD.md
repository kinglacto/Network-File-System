# Client Low-Level Design

This document captures how the client CLI will talk to the existing Name Server (NS) and Storage Server (SS) implementations, based on the HLD and the current runtime code.

## 1) What the servers expect (observed from runtime code)
- **Framing:** Both NS and SS use the 30‑byte `NFS1` header (`version=0x01`, little‑endian fields). `flags` uses `REQ/RESP/ERROR/MORE/STOP/HEARTBEAT` as in the HLD.
- **Correlation:** Every request/response pair shares a 16‑byte CorrId (UUIDv4 in server code). SS rejects write sub-frames when CorrId mismatches.
- **NS control plane:** No handshake; client must send protobuf messages framed above. Session is per TCP connection. `LOGIN` binds `user_id` for 30 minutes; anything else before login returns `UNAUTHORIZED/SESSION_EXPIRED`. `VIEW` accepts `view_flags` where bit `0x1` means “view all”; `-l` is purely client-side formatting.
- **Tickets:** `*_TICKET` ops return a `Ticket` carrying `server_addr`, `server_port`, `server_id`, `file_id`, `user_id`, `version`, `op`, `expires_unix`. NS enforces ACL preconditions; SS validates `operation`, `server_id`, expiry, and file existence.
- **SS data plane entrypoints:**
  - `OP_CLIENT_READ`: Request = `ClientReadReq{ticket}`. Response stream = zero or more `READ_CHUNK` frames (`RESP|MORE`) followed by `READ_DONE` (`RESP`, `ERROR` set when `status.error_code != 0`).
  - `OP_CLIENT_STREAM`: Same idea but payload = `ClientStreamWord` frames (`word` strings) with `MORE`, then `ClientStreamDone`.
  - `OP_CLIENT_WRITE_BEGIN`: Request = `ClientWriteBeginReq{ticket, sentence_number, expected_version}`. On OK, SS holds the sentence lock and reads more frames with the **same CorrId**:
    * `OP_CLIENT_WRITE_APPLY` requests (`word_index`, `content`), each acked with a status response.
    * Finish with `OP_CLIENT_WRITE_COMMIT` (empty payload ok); response includes `new_version`. Any error unlocks/ends the session.
  - `OP_CLIENT_UNDO`: Request = `ClientUndoReq{ticket}` → single response with `new_version`.
  - **Checkpoints:** `CHECKPOINT_*` use the same ticket validation and emit either streaming chunks (`VIEW`) or single responses (`CREATE/REVERT/LIST`).
- **SS control channel:** Irrelevant for client; SS connects to NS using `OP_SS_REGISTER` etc.

## 2) Process & threading model
- Single-threaded, synchronous CLI loop. One persistent TCP connection to the NS; ephemeral connections to SS per ticketed operation.
- No concurrent in-flight CorrIds on the NS channel (simplifies matching). SS sub-flows keep a fixed CorrId across WRITE begin/apply/commit.
- Blocking sockets with short read timeouts for streaming to surface mid-stream failures.

## 3) Modules
- `logging`: ISO8601 UTC with millis (`YYYY-MM-DDTHH:MM:SS.mmmZ [LEVEL] msg`), mirrored to stderr. Helper for CorrId pretty-print.
- `transport`: Frame encode/decode helpers (send proto, recv frame) shared across NS and SS; validates header magic/version/len and caps payload.
- `config`: Parse CLI flags/env for `--ns-host`, `--ns-port`, optional log file path. Defaults from HLD (host `127.0.0.1`, port `7000`).
- `session`: Holds NS socket, username, `user_id`, `expires_unix`, last CorrId, and helpers to ensure login (prompt user for username on start, optionally register then login).
- `ns_client`: Synchronous wrappers for each NS opcode:
  - `register_user(username)`, `login(username)`
  - `view(view_all)`, `info(filename)`, `list_users()`
  - `add_access/rem_access`, `create/delete`, `execute`
  - `ticket_*` (`read/write/stream/undo/checkpoints`) returning `Ticket`.
- `ss_client`: Helpers that take a `Ticket` and run the data-plane RPC:
  - `read_file(ticket) -> text`, `stream_file(ticket) -> prints words with 100ms delay`
  - `write_file(ticket, sentence_number) -> interactive apply/commit`
  - `undo(ticket)`, `checkpoint_create/view/revert/list`.
- `cli`: REPL parser that maps user commands to the above. Supports spec verbs: `VIEW [-a|-al|-l]`, `READ <file>`, `CREATE <file>`, `WRITE <file> <sentence_no>`, `UNDO <file>`, `INFO <file>`, `DELETE <file>`, `STREAM <file>`, `LIST`, `ADDACCESS -R/-W <file> <user>`, `REMACCESS <file> <user>`, `EXEC <file>`, checkpoint bonus commands, plus `REGISTER <user>`, `LOGIN <user>`, `EXIT/QUIT`.

## 4) Data handling & formatting
- **FileSummary rendering:** For `VIEW -l` and `INFO`, show filename, owner, size_bytes, word/char counts, created/updated/last_access (formatted UTC), version, placements list.
- **Error surfacing:** Every response carries `Status`; if `error_code != 0` log at `[ERROR]` and print a concise user-facing message.
- **WRITE input loop:** Lines of `"<word_index> <content>"`; `ETIRW` sends `WRITE_COMMIT`. Numeric parsing is strict; content may include punctuation and is sent verbatim.
- **Streaming robustness:** If `recv` fails mid-stream, print an “interrupted” message and log the socket error.

## 5) Build & layout
- All code under `client/`: `include/` for headers, `src/` for C files, `Makefile` linking against `../proto/libnfsproto.a` and `-lprotobuf-c`.
- No dependency on NS/SS internal headers; re-declare opcodes and error codes locally to avoid coupling.

## 6) Logging checklist
- Log each TX/RX frame with opcode, flags, length, CorrId, peer.
- Log higher-level events: connect/disconnect to NS/SS, login success/expiry, ticket issuance, stream completion, write apply/commit outcomes.
- Match sample style, e.g.  
  `2025-11-15T16:48:18.871Z [INFO] TX fd=19 peer=127.0.0.1:53046 opcode=0x0101 flags=0x0002 len=4 corr=e8df1345...`

