# Name Server LLD — Features and Flows (APIs + Threading)

Scope: End‑to‑end flows for every Name Server (NS) feature, the internal sub‑APIs they use (inputs/outputs/processing), required data structures (names + prototypes only), and how threads interact per flow. This builds on ns_lld/epoll_and_threading.md and strictly follows HLD.md.

Conventions:
- All sockets are owned by exactly one worker (see epoll_and_threading.md). Cross‑thread handoffs use `worker_msg_t` via MPSC queues + eventfd.
- Each client request increments `ns_conn.inflight`; terminal response decrements it. STOP/expiry logic and rearm semantics are per the epoll/threading LLD.
- Every response payload begins with `Status{error_code, error_message}`; non‑zero codes set `F_ERROR`.

## 0) Internal Modules and Sub‑APIs (C‑style signatures)

Only signatures and brief purpose; exact DS implementations are deferred to the dedicated data‑structures LLD.

### 0.1 Core services (thread‑safe; module-oriented names)

```c
// Users
int user_register(const char *username, /*out*/ uint64_t *user_id); // Create a new user; returns assigned user_id.
int user_login(const char *username, /*out*/ uint64_t *user_id); // Look up/authenticate user; returns user_id.
int user_list(/*out*/ UserSummary **arr, /*out*/ size_t *n); // Return heap-allocated array of users and count; caller frees.
int user_lookup_id(const char *username, /*out*/ uint64_t *user_id); // Resolve username → user_id; NOT_FOUND if absent.
int user_get_name(uint64_t user_id, /*out*/ char **username_out); // Resolve user_id → username (heap-alloc); caller frees.

// File catalog and ACL
int file_catalog_create(const char *filename, uint64_t owner_uid, /*out*/ uint64_t *file_id); // Insert file metadata record; returns new file_id.
int file_catalog_delete(uint64_t file_id); // Remove file metadata record (no SS bytes touched).
int file_catalog_by_name(const char *filename, /*out*/ uint64_t *file_id); // Resolve filename to file_id or NOT_FOUND.
int file_catalog_summary(uint64_t file_id, /*out*/ FileSummary *sum); // Fetch stored summary/metadata for file_id.
int acl_grant(uint64_t file_id, uint64_t target_uid, bool write); // Add ACL; write=true grants W (and implicitly R).
int acl_revoke(uint64_t file_id, uint64_t target_uid); // Remove all ACL permissions for target on file.
int acl_lists(uint64_t file_id, /*out*/ char ***readers, /*out*/ size_t *nr, /*out*/ char ***writers, /*out*/ size_t *nw); // Return readers/writers lists; caller frees arrays.
int acl_is_owner(uint64_t file_id, uint64_t uid, /*out*/ bool *yes); // Set yes=true if uid owns file_id.
int acl_check_access(uint64_t file_id, uint64_t uid, bool for_write, /*out*/ bool *yes); // Check ACL for read/write access.

// Placement (replica-aware)
// Configure max replicas K for the NS at build time.
#define NS_MAX_REPLICAS 2u
typedef struct PlacementPlan { uint64_t primary; uint64_t replicas[NS_MAX_REPLICAS]; uint32_t n_replicas; } PlacementPlan; // Simple plan; NS_MAX_REPLICAS configurable.
int placement_select_plan(uint64_t file_id, uint32_t desired_replicas, /*out*/ PlacementPlan *plan); // Choose primary + up to desired_replicas replica targets.
int placement_bind_plan(uint64_t file_id, const PlacementPlan *plan); // Persist binding: primary + replicas for file_id.
int placement_get_plan(uint64_t file_id, /*out*/ PlacementPlan *plan); // Fetch current primary and replicas for a file.
int placement_add_replica(uint64_t file_id, uint64_t server_id); // Add a replica mapping (after successful sync).
int placement_remove_replica(uint64_t file_id, uint64_t server_id); // Remove a replica mapping.
int placement_set_primary(uint64_t file_id, uint64_t new_primary); // Atomically switch primary for file_id.
int placement_mark_need_sync(uint64_t file_id, uint64_t server_id, bool need); // Mark/clear that this server’s copy must be resynced.
int placement_need_sync(uint64_t file_id, uint64_t server_id, /*out*/ bool *need); // Check if server’s copy requires resync.
int placement_index_files_by_primary(uint64_t server_id, /*out*/ uint64_t **file_ids, /*out*/ size_t *n); // Reverse index: files where server_id is primary.
int placement_index_files_by_replica(uint64_t server_id, /*out*/ uint64_t **file_ids, /*out*/ size_t *n); // Reverse index: files where server_id is a replica.
int placement_expected_for_server(uint64_t server_id, /*out*/ uint64_t **file_ids, /*out*/ size_t *n); // Files this server should host (primary+replica).
int placement_role_of_server(uint64_t file_id, uint64_t server_id, /*out*/ int *role); // 0=none, 1=primary, 2=replica.
int catalog_file_exists(uint64_t file_id, /*out*/ bool *yes); // Does the file exist in NS metadata.
int placement_replica_count(uint64_t file_id, /*out*/ uint32_t *count); // Number of replicas assigned (excluding primary).

// SS registry and liveness
int ss_registry_register(uint64_t requested_server_id, const char *ss_client_addr, uint32_t ss_client_port, const char *ss_control_addr, uint32_t ss_control_port, const FileSummary *files, size_t nfiles, /*out*/ uint64_t *assigned_server_id); // Register/update SS and its catalog; assign/return server_id.
int ss_registry_update_heartbeat(uint64_t server_id, uint64_t free_bytes, uint64_t files, uint64_t busy, int64_t now_unix); // Update SS liveness/utilization.
int ss_registry_mark_unavailable(uint64_t server_id); // Mark SS unavailable in placement metadata.
int ss_registry_is_healthy(uint64_t server_id, /*out*/ bool *healthy); // Read current health evaluated from recent heartbeat.

// View and search
int catalog_view(uint64_t requester_uid, uint32_t view_flags, /*out*/ FileSummary **arr, /*out*/ size_t *n); // Build file list for requester per flags; return array+count.
```

### 0.2 Tickets and JWT (pure NS)

```c
int ticket_issue_read(uint64_t uid, uint64_t file_id, uint64_t server_id, /*out*/ Ticket *t); // Issue short‑lived READ ticket (JWT) for file on SS.
int ticket_issue_write(uint64_t uid, uint64_t file_id, uint64_t server_id, uint32_t sentence_number, /*out*/ Ticket *t); // Issue WRITE ticket scoped to sentence_number.
int ticket_issue_stream(uint64_t uid, uint64_t file_id, uint64_t server_id, /*out*/ Ticket *t); // Issue STREAM ticket to stream words.
int ticket_issue_undo(uint64_t uid, uint64_t file_id, uint64_t server_id, /*out*/ Ticket *t); // Issue UNDO ticket for latest change.
int ticket_issue_checkpoint(uint64_t uid, uint64_t file_id, uint64_t server_id, const char *tag, /*out*/ Ticket *t); // [Bonus] Issue CHECKPOINT ticket tagged with label.
```

### 0.3 Bridging NS→SS (cross‑thread)

```c
uint64_t ns_bridge_submit(uint64_t server_id, uint16_t opcode, const uint8_t *payload, uint32_t payload_len, uint32_t origin_client_worker, int origin_fd, const uint8_t origin_corr_id[16]); // Enqueue NS→SS control call; return NS‑unique call_id or 0 on failure.
// Client‑NS worker keeps pending_calls[call_id] = {origin_fd, origin_corr_id, deadline_ms, op_tag}; on MSG_SS_CALL_RESULT(call_id, ...), it completes the client flow.

// Serialization helpers (conceptual; build protobuf payloads)
int build_ss_create_req(uint64_t file_id, const char *filename, const char *owner_username, /*out*/ uint8_t **out_pb, /*out*/ uint32_t *out_len);
```

### 0.4 Exec runner (NS‑local)

```c
int exec_run_bytes(const uint8_t *data, size_t len, /*out*/ uint8_t **stdout_buf, size_t *stdout_len, /*out*/ uint8_t **stderr_buf, size_t *stderr_len, /*out*/ int *exit_code); // Execute bytes as shell under limits; return stdout/stderr/exit_code.
```

### 0.5 Caching (search + recent placement)

```c
int cache_lookup_file_id(const char *name, /*out*/ uint64_t *file_id); // Lookup name→file_id cache; returns cached value if present.
int cache_put_file(const char *name, uint64_t file_id); // Insert/update name→file_id cache entry.
int cache_lookup_servers(uint64_t file_id, /*out*/ PlacementPlan *plan); // Lookup cached primary+replicas for file_id.
int cache_put_servers(uint64_t file_id, const PlacementPlan *plan); // Insert/update cached placement plan.
```

## 1) Client ⇄ NS Features

All client‑facing flows run entirely on a Client‑NS worker unless stated otherwise. Inter‑thread messages and bridging follow ns_lld/epoll_and_threading.md.

Common worker template for pure‑NS ops (C‑like pseudocode)
```c
int handle_op(ns_worker_t *client_worker,
              ns_conn_t  *client_conn,
              const Header *request_header,
              const uint8_t *payload_bytes,
              size_t payload_length) {
  // Preconditions
  if (!(request_header->flags & F_REQ)) return send_bad_request(client_conn, request_header->corr_id);
  atomic_fetch_add(&client_conn->inflight, 1);
  // decode payload per opcode using payload_bytes/payload_length
  // call module APIs (user_*, catalog_*, acl_*, placement_*), build response PB
  // respond via ns_queue_tx() with F_RESP (and F_ERROR if status.error_code != 0)
  // rearm EPOLLONESHOT for client_conn
  atomic_fetch_sub(&client_conn->inflight, 1);
  return 0;
}
```

Header invariants
- Request header: `{Magic=NFS1, Version=0x01, Flags includes F_REQ, Opcode, CorrId, PayloadLen, CRC32C}`
- Response header: `{… Flags includes F_RESP (and F_ERROR on non‑zero error_code), same CorrId}`
- One terminal response per request.

Threading
- Exactly one Client‑NS worker owns `fd`; it parses, calls module functions, enqueues reply via `ns_queue_tx`, and rearms EPOLLONESHOT. No cross‑thread bridging for these ops.

### 1.1 REGISTER (OP_REGISTER)

Wire
- Opcode: `0x0001`
- Req: `RegisterReq{ string username }`
- Resp: `RegisterResp{ Status status; uint64 user_id }`

Worker flow (code‑level)
```c
int on_register(ns_worker_t *client_worker,
                ns_conn_t  *client_conn,
                const Header *request_header,
                const RegisterReq *register_request) {
  uint64_t out_user_id = 0; Status register_status = (Status){0};
  int register_rc = user_register(register_request->username, &out_user_id);
  if (register_rc != 0) { register_status.error_code = (register_rc == EEXIST ? NAME_EXISTS : INTERNAL_ERROR); }
  RegisterResp register_resp = { .status = register_status, .user_id = out_user_id };
  return send_resp(client_conn, request_header, OP_REGISTER, &register_resp);
}
```

### 1.2 LOGIN (OP_LOGIN)

Wire
- Opcode: `0x0002`
- Req: `LoginReq{ string username }`
- Resp: `LoginResp{ Status status; uint64 user_id; int64 expires_unix }`

Worker flow
```c
int on_login(ns_worker_t *client_worker,
             ns_conn_t  *client_conn,
             const Header *request_header,
             const LoginReq *login_request) {
  uint64_t authenticated_user_id = 0; Status login_status = (Status){0}; int64_t session_expiry_unix = 0;
  int login_rc = user_login(login_request->username, &authenticated_user_id);
  if (login_rc==0) { client_conn->user_id=authenticated_user_id; client_conn->state=ST_LOGGED_IN; client_conn->login_expires_unix=now()+1800; session_expiry_unix=client_conn->login_expires_unix; }
  else { login_status.error_code = (login_rc==ENOENT ? NOT_FOUND : INTERNAL_ERROR); }
  LoginResp login_resp={ .status=login_status, .user_id=authenticated_user_id, .expires_unix=session_expiry_unix };
  return send_resp(client_conn, request_header, OP_LOGIN, &login_resp);
}
```

### 1.3 DISCONNECT (OP_DISCONNECT) or header `F_STOP`

Wire
- Opcode: `0x0004` or any opcode with header `F_STOP` set by client as intent.
- Req: empty; Resp: `Status`

Worker flow
```c
int on_disconnect(ns_worker_t *client_worker, ns_conn_t *client_conn, const Header *request_header) {
  client_conn->stop_requested = 1; Status status_ok={ .error_code = OK };
  StatusResp disconnect_resp = { .status = status_ok };
  return send_resp(client_conn, request_header, OP_DISCONNECT, &disconnect_resp);
  // event loop will close fd once (inflight==0 && outq empty)
}
```

### 1.4 VIEW (OP_VIEW)

Wire
- Opcode: `0x0005`
- Req: `ViewReq{ uint32 view_flags }` // 1=VIEW_ALL, 2=VIEW_LONG
- Resp: `ViewResp{ Status status; repeated FileSummary files }`

Worker flow
```c
int on_view(ns_worker_t *client_worker, ns_conn_t *client_conn, const Header *request_header, const ViewReq *view_request) {
  if (client_conn->state < ST_LOGGED_IN) return send_err(client_conn,request_header,OP_VIEW,UNAUTHORIZED,"login required");
  FileSummary *visible_files=NULL; size_t visible_files_count=0; Status view_status={0};
  int view_rc = catalog_view(client_conn->user_id, view_request->view_flags, &visible_files, &visible_files_count);
  if (view_rc!=0) view_status.error_code=INTERNAL_ERROR;
  ViewResp view_resp={ .status=view_status, .files=visible_files, .files_count=(uint32_t)visible_files_count };
  int send_rc = send_resp(client_conn,request_header,OP_VIEW,&view_resp);
  free(visible_files); return send_rc;
}
```

### 1.5 INFO (OP_INFO)

Wire
- Opcode: `0x0006`
- Req: `InfoReq{ string filename }`
- Resp: `InfoResp{ Status status; FileSummary info; repeated string readers; repeated string writers }`

Worker flow
```c
int on_info(ns_worker_t *client_worker,
            ns_conn_t *client_conn,
            const Header *request_header,
            const InfoReq *info_request) {
  if (client_conn->state < ST_LOGGED_IN) {
    return send_err(client_conn, request_header, OP_INFO, UNAUTHORIZED, "login required");
  }

  uint64_t file_id = 0;
  bool found_in_cache = cache_lookup_file_id(info_request->filename, &file_id);
  if (!found_in_cache) {
    int name_lookup_rc = file_catalog_by_name(info_request->filename, &file_id);
    if (name_lookup_rc != 0) {
      return send_err(client_conn, request_header, OP_INFO, NOT_FOUND, "not found");
    }
  }

  FileSummary file_summary = (FileSummary){0};
  int summary_rc = file_catalog_summary(file_id, &file_summary);
  if (summary_rc != 0) {
    return send_err(client_conn, request_header, OP_INFO, INTERNAL_ERROR, "summary fail");
  }

  char **reader_usernames = NULL;
  char **writer_usernames = NULL;
  size_t num_readers = 0;
  size_t num_writers = 0;

  int acl_rc = acl_lists(file_id,
                         &reader_usernames,
                         &num_readers,
                         &writer_usernames,
                         &num_writers);
  if (acl_rc != 0) {
    return send_err(client_conn, request_header, OP_INFO, INTERNAL_ERROR, "acl fail");
  }

  InfoResp info_resp = {
    .status = {0},
    .info = file_summary,
    .readers = reader_usernames,
    .readers_count = (uint32_t)num_readers,
    .writers = writer_usernames,
    .writers_count = (uint32_t)num_writers
  };

  int send_rc = send_resp(client_conn, request_header, OP_INFO, &info_resp);

  free_lists(reader_usernames, num_readers);
  free_lists(writer_usernames, num_writers);

  return send_rc;
}
```

### 1.6 LIST_USERS (OP_LIST_USERS)

Wire
- Opcode: `0x0007`
- Req: `ListUsersReq{}`
- Resp: `ListUsersResp{ Status status; repeated UserSummary users }`

Worker flow
```c
int on_list_users(ns_worker_t *client_worker, ns_conn_t *client_conn, const Header *request_header) {
  UserSummary *users_array=NULL; size_t users_count=0; Status list_status={0};
  int list_rc = user_list(&users_array,&users_count); if (list_rc!=0) list_status.error_code=INTERNAL_ERROR;
  ListUsersResp list_resp={ .status=list_status, .users=users_array, .users_count=(uint32_t)users_count };
  int send_rc=send_resp(client_conn,request_header,OP_LIST_USERS,&list_resp); free(users_array); return send_rc;
}
```

### 1.7 ADDACCESS (OP_ADD_ACCESS)

Wire
- Opcode: `0x0008`
- Req: `AddAccessReq{ string filename; string target_user; AccessMode mode }` // mode: READ=0, WRITE=1
- Resp: `MutateAccessResp{ Status status }`

Worker flow (code‑level)
```c
int on_add_access(ns_worker_t *client_worker,
                  ns_conn_t  *client_conn,
                  const Header *request_header,
                  const AddAccessReq *add_req) {
  if (client_conn->state < ST_LOGGED_IN) {
    return send_err(client_conn, request_header, OP_ADD_ACCESS, UNAUTHORIZED, "login required");
  }

  uint64_t file_id = 0;
  bool cached = cache_lookup_file_id(add_req->filename, &file_id);
  if (!cached) {
    int rc_name = file_catalog_by_name(add_req->filename, &file_id);
    if (rc_name != 0) {
      return send_err(client_conn, request_header, OP_ADD_ACCESS, NOT_FOUND, "file not found");
    }
  }

  bool is_owner = false;
  int rc_owner = acl_is_owner(file_id, client_conn->user_id, &is_owner);
  if (rc_owner != 0 || !is_owner) {
    return send_err(client_conn, request_header, OP_ADD_ACCESS, FORBIDDEN, "only owner can grant access");
  }

  uint64_t target_user_id = 0;
  int rc_uid = user_lookup_id(add_req->target_user, &target_user_id);
  if (rc_uid != 0) {
    return send_err(client_conn, request_header, OP_ADD_ACCESS, NOT_FOUND, "target user not found");
  }

  bool write_flag = (add_req->mode == WRITE);
  int rc_grant = acl_grant(file_id, target_user_id, write_flag);
  Status st = { .error_code = (rc_grant == 0 ? OK : INTERNAL_ERROR) };
  MutateAccessResp resp = { .status = st };
  return send_resp(client_conn, request_header, OP_ADD_ACCESS, &resp);
}
```

### 1.8 REMACCESS (OP_REM_ACCESS)

Wire
- Opcode: `0x0009`
- Req: `RemAccessReq{ string filename; string target_user }`
- Resp: `MutateAccessResp{ Status status }`

Worker flow (code‑level)
```c
int on_rem_access(ns_worker_t *client_worker,
                  ns_conn_t  *client_conn,
                  const Header *request_header,
                  const RemAccessReq *rem_req) {
  if (client_conn->state < ST_LOGGED_IN) {
    return send_err(client_conn, request_header, OP_REM_ACCESS, UNAUTHORIZED, "login required");
  }

  uint64_t file_id = 0;
  bool cached = cache_lookup_file_id(rem_req->filename, &file_id);
  if (!cached) {
    int rc_name = file_catalog_by_name(rem_req->filename, &file_id);
    if (rc_name != 0) {
      return send_err(client_conn, request_header, OP_REM_ACCESS, NOT_FOUND, "file not found");
    }
  }

  bool is_owner = false;
  int rc_owner = acl_is_owner(file_id, client_conn->user_id, &is_owner);
  if (rc_owner != 0 || !is_owner) {
    return send_err(client_conn, request_header, OP_REM_ACCESS, FORBIDDEN, "only owner can remove access");
  }

  uint64_t target_user_id = 0;
  int rc_uid = user_lookup_id(rem_req->target_user, &target_user_id);
  if (rc_uid != 0) {
    return send_err(client_conn, request_header, OP_REM_ACCESS, NOT_FOUND, "target user not found");
  }

  int rc_revoke = acl_revoke(file_id, target_user_id);
  Status st = { .error_code = (rc_revoke == 0 ? OK : INTERNAL_ERROR) };
  MutateAccessResp resp = { .status = st };
  return send_resp(client_conn, request_header, OP_REM_ACCESS, &resp);
}
```

### 1.9 CREATE (OP_CREATE) — bridged (replica-aware)

- Input: `CreateReq{filename}`
- Output: `CreateResp{Status, file_id}`
- Processing (Client‑NS worker, code‑level):
```c
int on_create(ns_worker_t *client_worker,
              ns_conn_t  *client_conn,
              const Header *request_header,
              const CreateReq *create_req) {
  if (client_conn->state < ST_LOGGED_IN) {
    return send_err(client_conn, request_header, OP_CREATE, UNAUTHORIZED, "login required");
  }

  // 1) Catalog: create record
  uint64_t new_file_id = 0;
  int rc_create = file_catalog_create(create_req->filename, client_conn->user_id, &new_file_id);
  if (rc_create != 0) {
    Status st = { .error_code = (rc_create == EEXIST ? NAME_EXISTS : INTERNAL_ERROR) };
    CreateResp resp = { .status = st, .file_id = 0 };
    return send_resp(client_conn, request_header, OP_CREATE, &resp);
  }

  // 2) Placement: plan primary + replicas
  PlacementPlan plan = {0};
  int rc_plan = placement_select_plan(new_file_id, NS_REPL_FACTOR-1, &plan);
  if (rc_plan != 0 || plan.primary == 0) {
    file_catalog_delete(new_file_id);
    return send_err(client_conn, request_header, OP_CREATE, SS_UNAVAILABLE, "no viable servers");
  }

  // 3) Persist placement and cache
  placement_bind_plan(new_file_id, &plan);
  cache_put_servers(new_file_id, &plan);

  // 4) Bridge: issue OP_SS_CREATE to primary and replicas
  char *owner_username = NULL; user_get_name(client_conn->user_id, &owner_username);
  uint8_t *create_pb = NULL; uint32_t create_pb_len = 0;
  build_ss_create_req(new_file_id, create_req->filename, owner_username, &create_pb, &create_pb_len);

  // Primary create — track for client response
  uint64_t call_id_primary = ns_bridge_submit(plan.primary,
                                             OP_SS_CREATE,
                                             create_pb, create_pb_len,
                                             client_worker->id,
                                             client_conn->fd,
                                             request_header->corr_id);
  pending_calls_insert(call_id_primary, (pending_call_t){
    .origin_fd = client_conn->fd,
    .origin_corr_id = request_header->corr_id,
    .deadline_ms = now_ms() + 3000,
    .op_tag = CREATE_PRIMARY,
    .file_id = new_file_id
  });

  // Fire-and-forget replicas (no client wait)
  for (uint32_t i = 0; i < plan.n_replicas; ++i) {
    uint64_t r = plan.replicas[i];
    ns_bridge_submit(r, OP_SS_CREATE, create_pb, create_pb_len,
                     client_worker->id, client_conn->fd, request_header->corr_id);
  }

  free(owner_username);
  free(create_pb);

  // Return 0 here; actual client response is sent in on_ss_call_result when primary ACK arrives
  return 0;
}

// Primary create result handler (on Client‑NS worker upon MSG_SS_CALL_RESULT)
int on_ss_call_result(ns_worker_t *client_worker, const SsCallResult *msg) {
  pending_call_t *p = pending_calls_lookup(msg->call_id);
  if (!p) return 0; // late or timed out
  if (p->op_tag == CREATE_PRIMARY) {
    CreateResp resp = {
      .status = { .error_code = (msg->status.error_code == 0 ? OK : SS_UNAVAILABLE) },
      .file_id = (msg->status.error_code == 0 ? p->file_id : 0)
    };
    send_resp(fd_to_conn(p->origin_fd),
              &(Header){ .corr_id = p->origin_corr_id, .flags = F_RESP },
              OP_CREATE,
              &resp);
    pending_calls_erase(msg->call_id);
  } else if (p->op_tag == EXEC_FETCH) {
    uint8_t *stdout_buf = NULL, *stderr_buf = NULL;
    size_t stdout_len = 0, stderr_len = 0;
    int exit_code = 0;
    Status st = { .error_code = OK };
    int run_rc = exec_run_bytes(msg->payload, msg->payload_len,
                                &stdout_buf, &stdout_len,
                                &stderr_buf, &stderr_len,
                                &exit_code);
    if (run_rc != 0) st.error_code = EXECUTION_FAILED;
    ExecResp resp = { .status = st, .stdout = stdout_buf, .stderr = stderr_buf, .exit_code = exit_code };
    send_resp(fd_to_conn(p->origin_fd),
              &(Header){ .corr_id = p->origin_corr_id, .flags = F_RESP },
              OP_EXECUTE,
              &resp);
    free(stdout_buf);
    free(stderr_buf);
    pending_calls_erase(msg->call_id);
  }
  return 0;
}
```

- Threading: Client‑NS worker submits bridge via `ns_bridge_submit` (MSG_SS_CALL_BEGIN) to NS‑SS worker that owns each SS fd; NS‑SS writes to SS; result (for primary) is routed back as `MSG_SS_CALL_RESULT` and handled in `on_ss_call_result` to respond to the client.

### 1.10 DELETE (OP_DELETE) — bridged (replica-aware)

- Wire
  - Opcode: `0x000B`
  - Req: `DeleteReq{ string filename }`
  - Resp: `DeleteResp{ Status status }`

- Processing (Client‑NS worker, code‑level)
```c
int on_delete(ns_worker_t *client_worker,
              ns_conn_t  *client_conn,
              const Header *request_header,
              const DeleteReq *delete_req) {
  if (client_conn->state < ST_LOGGED_IN) {
    return send_err(client_conn, request_header, OP_DELETE, UNAUTHORIZED, "login required");
  }
  uint64_t file_id = 0;
  if (!cache_lookup_file_id(delete_req->filename, &file_id)) {
    if (file_catalog_by_name(delete_req->filename, &file_id) != 0) {
      return send_err(client_conn, request_header, OP_DELETE, NOT_FOUND, "file not found");
    }
  }
  bool is_owner = false;
  if (acl_is_owner(file_id, client_conn->user_id, &is_owner) != 0 || !is_owner) {
    return send_err(client_conn, request_header, OP_DELETE, FORBIDDEN, "only owner can delete");
  }
  PlacementPlan plan = {0};
  placement_get_plan(file_id, &plan);
  bool primary_healthy = false;
  ss_registry_is_healthy(plan.primary, &primary_healthy);
  if (!primary_healthy) {
    if (ns_promote_primary_if_needed(file_id) != 0) {
      return send_err(client_conn, request_header, OP_DELETE, SS_UNAVAILABLE, "no healthy copy");
    }
    placement_get_plan(file_id, &plan);
  }
  uint8_t *del_pb = NULL; uint32_t del_pb_len = 0;
  build_ss_delete_req(file_id, delete_req->filename, &del_pb, &del_pb_len);
  uint64_t call_id_primary = ns_bridge_submit(plan.primary, OP_SS_DELETE,
                                              del_pb, del_pb_len,
                                              client_worker->id,
                                              client_conn->fd,
                                              request_header->corr_id);
  pending_calls_insert(call_id_primary, (pending_call_t){
    .origin_fd = client_conn->fd,
    .origin_corr_id = request_header->corr_id,
    .deadline_ms = now_ms() + 3000,
    .op_tag = DELETE_PRIMARY,
    .file_id = file_id
  });
  for (uint32_t i = 0; i < plan.n_replicas; ++i) {
    ns_bridge_submit(plan.replicas[i], OP_SS_DELETE,
                     del_pb, del_pb_len,
                     client_worker->id,
                     client_conn->fd,
                     request_header->corr_id);
  }
  free(del_pb);
  return 0; // respond when primary result arrives
}
```

### 1.11 READ_TICKET (OP_READ_TICKET)

- Wire
  - Opcode: `0x0021`
  - Req: `ReadTicketReq{ string filename }`
  - Resp: `TicketResp{ Status status; Ticket ticket }`

- Processing (Client‑NS worker, code‑level)
```c
int on_read_ticket(ns_worker_t *client_worker,
                   ns_conn_t  *client_conn,
                   const Header *request_header,
                   const ReadTicketReq *req) {
  if (client_conn->state < ST_LOGGED_IN) {
    return send_err(client_conn, request_header, OP_READ_TICKET, UNAUTHORIZED, "login required");
  }

  uint64_t file_id = 0;
  if (!cache_lookup_file_id(req->filename, &file_id)) {
    if (file_catalog_by_name(req->filename, &file_id) != 0) {
      return send_err(client_conn, request_header, OP_READ_TICKET, NOT_FOUND, "file not found");
    }
  }

  bool allowed = false;
  if (acl_check_access(file_id, client_conn->user_id, false, &allowed) != 0 || !allowed) {
    return send_err(client_conn, request_header, OP_READ_TICKET, FORBIDDEN, "no read access");
  }

  uint64_t server_id = 0;
  if (ns_select_read_server(file_id, &server_id) != 0) {
    return send_err(client_conn, request_header, OP_READ_TICKET, SS_UNAVAILABLE, "no healthy server");
  }

  Ticket t = (Ticket){0};
  if (ticket_issue_read(client_conn->user_id, file_id, server_id, &t) != 0) {
    return send_err(client_conn, request_header, OP_READ_TICKET, INTERNAL_ERROR, "ticket issue failed");
  }

  TicketResp resp = { .status = { .error_code = OK }, .ticket = t };
  return send_resp(client_conn, request_header, OP_READ_TICKET, &resp);
}
```

### 1.12 WRITE_TICKET (OP_WRITE_TICKET)

- Wire
  - Opcode: `0x0022`
  - Req: `WriteTicketReq{ string filename; uint32 sentence_number }`
  - Resp: `TicketResp{ Status status; Ticket ticket }`

- Processing (Client‑NS worker, code‑level)
```c
int on_write_ticket(ns_worker_t *client_worker,
                    ns_conn_t  *client_conn,
                    const Header *request_header,
                    const WriteTicketReq *req) {
  if (client_conn->state < ST_LOGGED_IN) {
    return send_err(client_conn, request_header, OP_WRITE_TICKET, UNAUTHORIZED, "login required");
  }

  uint64_t file_id = 0;
  if (!cache_lookup_file_id(req->filename, &file_id)) {
    if (file_catalog_by_name(req->filename, &file_id) != 0) {
      return send_err(client_conn, request_header, OP_WRITE_TICKET, NOT_FOUND, "file not found");
    }
  }

  bool allowed = false;
  if (acl_check_access(file_id, client_conn->user_id, true, &allowed) != 0 || !allowed) {
    return send_err(client_conn, request_header, OP_WRITE_TICKET, FORBIDDEN, "no write access");
  }

  PlacementPlan plan = (PlacementPlan){0};
  placement_get_plan(file_id, &plan);
  bool healthy = false;
  ss_registry_is_healthy(plan.primary, &healthy);
  if (!healthy) {
    if (ns_promote_primary_if_needed(file_id) != 0) {
      return send_err(client_conn, request_header, OP_WRITE_TICKET, SS_UNAVAILABLE, "no healthy primary");
    }
    placement_get_plan(file_id, &plan);
  }

  Ticket t = (Ticket){0};
  if (ticket_issue_write(client_conn->user_id, file_id, plan.primary, req->sentence_number, &t) != 0) {
    return send_err(client_conn, request_header, OP_WRITE_TICKET, INTERNAL_ERROR, "ticket issue failed");
  }

  TicketResp resp = { .status = { .error_code = OK }, .ticket = t };
  return send_resp(client_conn, request_header, OP_WRITE_TICKET, &resp);
}
```

### 1.13 STREAM_TICKET (OP_STREAM_TICKET)

- Wire
  - Opcode: `0x0023`
  - Req: `StreamTicketReq{ string filename }`
  - Resp: `TicketResp{ Status status; Ticket ticket }`

- Processing (Client‑NS worker, code‑level)
```c
int on_stream_ticket(ns_worker_t *client_worker,
                     ns_conn_t  *client_conn,
                     const Header *request_header,
                     const StreamTicketReq *req) {
  if (client_conn->state < ST_LOGGED_IN) {
    return send_err(client_conn, request_header, OP_STREAM_TICKET, UNAUTHORIZED, "login required");
  }

  uint64_t file_id = 0;
  if (!cache_lookup_file_id(req->filename, &file_id)) {
    if (file_catalog_by_name(req->filename, &file_id) != 0) {
      return send_err(client_conn, request_header, OP_STREAM_TICKET, NOT_FOUND, "file not found");
    }
  }

  bool allowed = false;
  if (acl_check_access(file_id, client_conn->user_id, false, &allowed) != 0 || !allowed) {
    return send_err(client_conn, request_header, OP_STREAM_TICKET, FORBIDDEN, "no read access");
  }

  uint64_t server_id = 0;
  if (ns_select_read_server(file_id, &server_id) != 0) {
    return send_err(client_conn, request_header, OP_STREAM_TICKET, SS_UNAVAILABLE, "no healthy server");
  }

  Ticket t = (Ticket){0};
  if (ticket_issue_stream(client_conn->user_id, file_id, server_id, &t) != 0) {
    return send_err(client_conn, request_header, OP_STREAM_TICKET, INTERNAL_ERROR, "ticket issue failed");
  }

  TicketResp resp = { .status = { .error_code = OK }, .ticket = t };
  return send_resp(client_conn, request_header, OP_STREAM_TICKET, &resp);
}
```

### 1.14 UNDO_TICKET (OP_UNDO_TICKET)

- Wire
  - Opcode: `0x0024`
  - Req: `UndoTicketReq{ string filename }`
  - Resp: `TicketResp{ Status status; Ticket ticket }`

- Processing (Client‑NS worker, code‑level)
```c
int on_undo_ticket(ns_worker_t *client_worker,
                   ns_conn_t  *client_conn,
                   const Header *request_header,
                   const UndoTicketReq *req) {
  if (client_conn->state < ST_LOGGED_IN) {
    return send_err(client_conn, request_header, OP_UNDO_TICKET, UNAUTHORIZED, "login required");
  }

  uint64_t file_id = 0;
  if (!cache_lookup_file_id(req->filename, &file_id)) {
    if (file_catalog_by_name(req->filename, &file_id) != 0) {
      return send_err(client_conn, request_header, OP_UNDO_TICKET, NOT_FOUND, "file not found");
    }
  }

  bool allowed = false;
  if (acl_check_access(file_id, client_conn->user_id, true, &allowed) != 0 || !allowed) {
    return send_err(client_conn, request_header, OP_UNDO_TICKET, FORBIDDEN, "no write access");
  }

  PlacementPlan plan = (PlacementPlan){0};
  placement_get_plan(file_id, &plan);
  bool healthy = false;
  ss_registry_is_healthy(plan.primary, &healthy);
  if (!healthy) {
    if (ns_promote_primary_if_needed(file_id) != 0) {
      return send_err(client_conn, request_header, OP_UNDO_TICKET, SS_UNAVAILABLE, "no healthy primary");
    }
    placement_get_plan(file_id, &plan);
  }

  Ticket t = (Ticket){0};
  if (ticket_issue_undo(client_conn->user_id, file_id, plan.primary, &t) != 0) {
    return send_err(client_conn, request_header, OP_UNDO_TICKET, INTERNAL_ERROR, "ticket issue failed");
  }

  TicketResp resp = { .status = { .error_code = OK }, .ticket = t };
  return send_resp(client_conn, request_header, OP_UNDO_TICKET, &resp);
}
```

### 1.15 EXECUTE (OP_EXECUTE) — mixed (bridged fetch + local run)

- Wire
  - Opcode: `0x000C`
  - Req: `ExecReq{ string filename }`
  - Resp: `ExecResp{ Status status; bytes stdout; bytes stderr; sint32 exit_code }`

- Processing (Client‑NS worker, code‑level)
```c
int on_exec(ns_worker_t *client_worker,
            ns_conn_t  *client_conn,
            const Header *request_header,
            const ExecReq *req) {
  if (client_conn->state < ST_LOGGED_IN) {
    return send_err(client_conn, request_header, OP_EXECUTE, UNAUTHORIZED, "login required");
  }

  uint64_t file_id = 0;
  if (!cache_lookup_file_id(req->filename, &file_id)) {
    if (file_catalog_by_name(req->filename, &file_id) != 0) {
      return send_err(client_conn, request_header, OP_EXECUTE, NOT_FOUND, "file not found");
    }
  }

  uint64_t server_id = 0;
  if (ns_select_read_server(file_id, &server_id) != 0) {
    return send_err(client_conn, request_header, OP_EXECUTE, SS_UNAVAILABLE, "no healthy server");
  }

  // Build SS fetch request protobuf
  uint8_t *fetch_pb = NULL; uint32_t fetch_pb_len = 0;
  build_ss_fetch_req(server_id, file_id, &fetch_pb, &fetch_pb_len);
  if (!fetch_pb || fetch_pb_len == 0) {
    return send_err(client_conn, request_header, OP_EXECUTE, INTERNAL_ERROR, "fetch req build failed");
  }

  // Bridge to SS; completion handled by the generic on_ss_call_result (EXEC_FETCH branch)
  uint64_t call_id = ns_bridge_submit(server_id, OP_SS_FETCH_FILE,
                                      fetch_pb, fetch_pb_len,
                                      client_worker->id,
                                      client_conn->fd,
                                      request_header->corr_id);
  pending_calls_insert(call_id, (pending_call_t){
    .origin_fd = client_conn->fd,
    .origin_corr_id = request_header->corr_id,
    .deadline_ms = now_ms() + 5000,
    .op_tag = EXEC_FETCH,
    .file_id = file_id
  });
  free(fetch_pb);
  return 0;
}
```

### 1.16 Checkpoint tickets (optional bonus)

- Input: `CheckpointTicketReq{filename, tag}` (or list‑only without tag)
- Output: `CheckpointTicketResp{Status, Ticket}` or list variant
- Processing: identical to READ_TICKET with appropriate op claim (CHECKPOINT_*).
- Threading: no bridging.

Wire
- Opcodes:
  - `0x0040` `OP_CHECKPOINT_TICKET`
  - `0x0041` `OP_VIEWCHECKPOINT_TICKET`
  - `0x0042` `OP_REVERT_TICKET`
  - `0x0043` `OP_LISTCHECKPOINTS_TICKET`

Processing (Client‑NS worker, code‑level)
```c
// CREATE checkpoint — requires WRITE; target = primary
int on_checkpoint_ticket_create(ns_worker_t *client_worker,
                                ns_conn_t  *client_conn,
                                const Header *request_header,
                                const CheckpointTicketReq *req) {
  if (client_conn->state < ST_LOGGED_IN)
    return send_err(client_conn, request_header, OP_CHECKPOINT_TICKET, UNAUTHORIZED, "login required");

  uint64_t file_id = 0;
  if (!cache_lookup_file_id(req->filename, &file_id))
    if (file_catalog_by_name(req->filename, &file_id) != 0)
      return send_err(client_conn, request_header, OP_CHECKPOINT_TICKET, NOT_FOUND, "file not found");

  bool allowed = false;
  if (acl_check_access(file_id, client_conn->user_id, true, &allowed) != 0 || !allowed)
    return send_err(client_conn, request_header, OP_CHECKPOINT_TICKET, FORBIDDEN, "no write access");

  PlacementPlan plan = {0};
  placement_get_plan(file_id, &plan);
  bool healthy = false;
  ss_registry_is_healthy(plan.primary, &healthy);
  if (!healthy) {
    if (ns_promote_primary_if_needed(file_id) != 0)
      return send_err(client_conn, request_header, OP_CHECKPOINT_TICKET, SS_UNAVAILABLE, "no healthy primary");
    placement_get_plan(file_id, &plan);
  }

  Ticket t = {0};
  if (ticket_issue_checkpoint_create(client_conn->user_id, file_id, plan.primary, req->tag, &t) != 0)
    return send_err(client_conn, request_header, OP_CHECKPOINT_TICKET, INTERNAL_ERROR, "ticket issue failed");

  CheckpointTicketResp resp = { .status = { .error_code = OK }, .ticket = t };
  return send_resp(client_conn, request_header, OP_CHECKPOINT_TICKET, &resp);
}

// VIEW checkpoint — requires READ; target = any healthy server (prefer primary)
int on_viewcheckpoint_ticket(ns_worker_t *client_worker,
                             ns_conn_t  *client_conn,
                             const Header *request_header,
                             const CheckpointTicketReq *req) {
  if (client_conn->state < ST_LOGGED_IN)
    return send_err(client_conn, request_header, OP_VIEWCHECKPOINT_TICKET, UNAUTHORIZED, "login required");

  uint64_t file_id = 0;
  if (!cache_lookup_file_id(req->filename, &file_id))
    if (file_catalog_by_name(req->filename, &file_id) != 0)
      return send_err(client_conn, request_header, OP_VIEWCHECKPOINT_TICKET, NOT_FOUND, "file not found");

  bool allowed = false;
  if (acl_check_access(file_id, client_conn->user_id, false, &allowed) != 0 || !allowed)
    return send_err(client_conn, request_header, OP_VIEWCHECKPOINT_TICKET, FORBIDDEN, "no read access");

  uint64_t server_id = 0;
  if (ns_select_read_server(file_id, &server_id) != 0)
    return send_err(client_conn, request_header, OP_VIEWCHECKPOINT_TICKET, SS_UNAVAILABLE, "no healthy server");

  Ticket t = {0};
  if (ticket_issue_checkpoint_view(client_conn->user_id, file_id, server_id, req->tag, &t) != 0)
    return send_err(client_conn, request_header, OP_VIEWCHECKPOINT_TICKET, INTERNAL_ERROR, "ticket issue failed");

  CheckpointTicketResp resp = { .status = { .error_code = OK }, .ticket = t };
  return send_resp(client_conn, request_header, OP_VIEWCHECKPOINT_TICKET, &resp);
}

// REVERT to checkpoint — requires WRITE; target = primary
int on_revert_ticket(ns_worker_t *client_worker,
                     ns_conn_t  *client_conn,
                     const Header *request_header,
                     const CheckpointTicketReq *req) {
  if (client_conn->state < ST_LOGGED_IN)
    return send_err(client_conn, request_header, OP_REVERT_TICKET, UNAUTHORIZED, "login required");

  uint64_t file_id = 0;
  if (!cache_lookup_file_id(req->filename, &file_id))
    if (file_catalog_by_name(req->filename, &file_id) != 0)
      return send_err(client_conn, request_header, OP_REVERT_TICKET, NOT_FOUND, "file not found");

  bool allowed = false;
  if (acl_check_access(file_id, client_conn->user_id, true, &allowed) != 0 || !allowed)
    return send_err(client_conn, request_header, OP_REVERT_TICKET, FORBIDDEN, "no write access");

  PlacementPlan plan = {0};
  placement_get_plan(file_id, &plan);
  bool healthy = false;
  ss_registry_is_healthy(plan.primary, &healthy);
  if (!healthy) {
    if (ns_promote_primary_if_needed(file_id) != 0)
      return send_err(client_conn, request_header, OP_REVERT_TICKET, SS_UNAVAILABLE, "no healthy primary");
    placement_get_plan(file_id, &plan);
  }

  Ticket t = {0};
  if (ticket_issue_checkpoint_revert(client_conn->user_id, file_id, plan.primary, req->tag, &t) != 0)
    return send_err(client_conn, request_header, OP_REVERT_TICKET, INTERNAL_ERROR, "ticket issue failed");

  CheckpointTicketResp resp = { .status = { .error_code = OK }, .ticket = t };
  return send_resp(client_conn, request_header, OP_REVERT_TICKET, &resp);
}

// LIST checkpoints — requires READ; target = any healthy server
int on_listcheckpoints_ticket(ns_worker_t *client_worker,
                              ns_conn_t  *client_conn,
                              const Header *request_header,
                              const ListCheckpointsTicketReq *req) {
  if (client_conn->state < ST_LOGGED_IN)
    return send_err(client_conn, request_header, OP_LISTCHECKPOINTS_TICKET, UNAUTHORIZED, "login required");

  uint64_t file_id = 0;
  if (!cache_lookup_file_id(req->filename, &file_id))
    if (file_catalog_by_name(req->filename, &file_id) != 0)
      return send_err(client_conn, request_header, OP_LISTCHECKPOINTS_TICKET, NOT_FOUND, "file not found");

  bool allowed = false;
  if (acl_check_access(file_id, client_conn->user_id, false, &allowed) != 0 || !allowed)
    return send_err(client_conn, request_header, OP_LISTCHECKPOINTS_TICKET, FORBIDDEN, "no read access");

  uint64_t server_id = 0;
  if (ns_select_read_server(file_id, &server_id) != 0)
    return send_err(client_conn, request_header, OP_LISTCHECKPOINTS_TICKET, SS_UNAVAILABLE, "no healthy server");

  Ticket t = {0};
  if (ticket_issue_checkpoint_list(client_conn->user_id, file_id, server_id, &t) != 0)
    return send_err(client_conn, request_header, OP_LISTCHECKPOINTS_TICKET, INTERNAL_ERROR, "ticket issue failed");

  CheckpointTicketResp resp = { .status = { .error_code = OK }, .ticket = t };
  return send_resp(client_conn, request_header, OP_LISTCHECKPOINTS_TICKET, &resp);
}
```

## 2) NS ⇄ SS Control Flows (handled on NS‑SS workers)

### 2.1 SS_REGISTER (OP_SS_REGISTER)

- Input: `SsRegisterReq{server_id?, ss_client_addr, ss_client_port, ss_control_addr, ss_control_port, files[], auth_id}`
- Output: `SsRegisterResp{Status, assigned_server_id}`
- Processing (NS‑SS worker):
  1) Assign or validate `server_id`; `ss_registry_register(...)` with initial catalog.
  2) Set `ns_conn.last_seen_unix = now`.
  3) Kick off reconciliation asynchronously: `ns_reconcile_ss_register(server_id, files, nfiles)` (see Replica Policy §7.3). Do not block `OP_SS_REGISTER` response on reconciliation.
  4) Reply OK with `assigned_server_id`.
- Threading: no bridging; socket owner is the NS‑SS worker.

Worker flow (code‑level)
```c
int on_ss_register(ns_worker_t *ss_worker,
                   ns_conn_t  *ss_conn,
                   const Header *request_header,
                   const SsRegisterReq *req) {
  uint64_t assigned = 0;
  Status st = {0};
  int rc = ss_registry_register(req->server_id,
                                req->ss_client_addr,
                                req->ss_client_port,
                                req->ss_control_addr,
                                req->ss_control_port,
                                req->files,
                                req->files_count,
                                &assigned);
  if (rc != 0) st.error_code = INTERNAL_ERROR;
  ss_conn->last_seen_unix = now();

  // Fire-and-forget: reconcile in the background (enqueue tasks on this NS-SS worker)
  if (rc == 0) ns_reconcile_ss_register(assigned, req->files, req->files_count);

  SsRegisterResp resp = { .status = st, .assigned_server_id = assigned };
  return send_resp(ss_conn, request_header, OP_SS_REGISTER, &resp);
}
```

### 2.2 SS_HEARTBEAT (OP_SS_HEARTBEAT)

- Input: `SsHeartbeat{server_id, free_bytes, files, busy}`
- Output: `SsHeartbeatResp{Status}`
- Processing: `ss_registry_update_heartbeat(...)`; `last_seen_unix=now`.
- Liveness handling (timer on NS‑SS worker): if `now - last_seen` exceeds threshold, mark SS unavailable via `ss_registry_mark_unavailable` and trigger promotion/healing per Replica Policy (§7.2):
  - Enumerate affected files via `placement_index_files_by_primary(server_id)` and `placement_index_files_by_replica(server_id)`.
  - For primary files:
    1) Pick `new_primary` among healthy replicas.
    2) `placement_set_primary(file_id, new_primary)`.
    3) Ensure old primary remains assigned as replica: `placement_add_replica(file_id, server_id)` (if not already) and mark it requiring resync: `placement_mark_need_sync(file_id, server_id, true)`.
    4) Fan-out `OP_SS_SYNC_REQUEST` from `new_primary` to remaining replicas to align.
  - For replica files: mark replica as degraded; lazy replacement based on time‑since‑down policy.

Worker flow (code‑level)
```c
int on_ss_heartbeat(ns_worker_t *ss_worker,
                    ns_conn_t  *ss_conn,
                    const Header *request_header,
                    const SsHeartbeat *hb) {
  Status st = {0};
  int rc = ss_registry_update_heartbeat(hb->server_id, hb->free_bytes, hb->files, hb->busy, now());
  if (rc != 0) st.error_code = INTERNAL_ERROR;
  ss_conn->last_seen_unix = now();
  SsHeartbeatResp resp = { .status = st };
  return send_resp(ss_conn, request_header, OP_SS_HEARTBEAT, &resp);
}
```

### 2.3 SS_FILE_UPDATE_NOTIFY (OP_SS_FILE_UPDATE_NOTIFY)

- Input: `SsFileUpdateNotify{server_id, file_id, summary}`
- Output: `SsFileUpdateNotifyResp{Status}`
- Processing: `catalog_apply_file_update(server_id, summary)`; update caches (file counts, version).
- Replication trigger: If `server_id` is the file's primary, NS issues `OP_SS_SYNC_REQUEST{file_id, primary_server_id, sync_ticket}` to each replica in placement (that is healthy), asynchronously. Do not wait for results to respond to clients; track `OP_SS_SYNC_RESULT` to update placement health.

Worker flow (code‑level)
```c
int on_ss_file_update_notify(ns_worker_t *ss_worker,
                             ns_conn_t  *ss_conn,
                             const Header *request_header,
                             const SsFileUpdateNotify *note) {
  Status st = {0};
  int rc = catalog_apply_file_update(note->server_id, &note->summary);
  if (rc != 0) st.error_code = INTERNAL_ERROR;

  // Trigger replication if this SS is primary for the file
  PlacementPlan plan = {0};
  placement_get_plan(note->file_id, &plan);
  if (plan.primary == note->server_id) {
    for (uint32_t i = 0; i < plan.n_replicas; ++i) {
      uint64_t replica = plan.replicas[i];
      bool healthy = false;
      ss_registry_is_healthy(replica, &healthy);
      if (healthy) ns_enqueue_sync_from_primary(replica, note->file_id);
    }
  }

  SsFileUpdateNotifyResp resp = { .status = st };
  return send_resp(ss_conn, request_header, OP_SS_FILE_UPDATE_NOTIFY, &resp);
}
```

### 2.4 SS_CREATE/DELETE (OP_SS_CREATE/OP_SS_DELETE)

- Triggered via bridged Client ops (CREATE/DELETE). NS‑SS worker serializes request to SS, correlates by `(ss_fd, corr_id_ss)` to `call_id`, then returns `MSG_SS_CALL_RESULT` to the origin Client‑NS worker.

Worker flow (bridging send/complete, code‑level)
```c
// NS‑SS worker side: send a bridged control call to a specific SS
int ss_worker_handle_call_begin(ns_worker_t *ss_worker, const worker_msg_t *m) {
  ns_conn_t *ss_conn = find_ss_conn_by_server_id(m->u.ss_call_begin.server_id);
  if (!ss_conn) return -1;

  uint8_t corr_id_ss[16]; uuid4_random(corr_id_ss);
  bridge_entry_t be = {
    .call_id = m->u.ss_call_begin.call_id,
    .origin_client_worker = m->u.ss_call_begin.origin_client_worker,
    .origin_fd = m->u.ss_call_begin.origin_fd,
  };
  memcpy(be.origin_corr_id, m->u.ss_call_begin.origin_corr_id, 16);
  bridge_map_insert(ss_conn->fd, corr_id_ss, &be);

  // Build NS→SS frame and enqueue to SS socket
  uint32_t frame_len = NS_HDR_LEN + m->u.ss_call_begin.payload_len;
  uint8_t *frame = (uint8_t*)malloc(frame_len);
  ns_make_header(frame,
                 m->u.ss_call_begin.opcode,
                 F_REQ,
                 corr_id_ss,
                 m->u.ss_call_begin.payload_len,
                 crc32c(m->u.ss_call_begin.payload, m->u.ss_call_begin.payload_len));
  memcpy(frame + NS_HDR_LEN, m->u.ss_call_begin.payload, m->u.ss_call_begin.payload_len);
  ns_queue_tx(ss_conn, frame, frame_len);
  free(frame);
  return 0;
}

// NS‑SS worker side: on SS response frame, complete the bridge
int ss_worker_on_ss_response(ns_worker_t *ss_worker,
                             ns_conn_t *ss_conn,
                             const Header *resp_header,
                             const uint8_t *payload,
                             uint32_t payload_len,
                             uint32_t error_code) {
  bridge_entry_t be;
  if (!bridge_map_remove(ss_conn->fd, resp_header->corr_id, &be)) return 0; // unknown/late
  worker_msg_t out = {0};
  out.type = MSG_SS_CALL_RESULT;
  out.u.ss_call_result.call_id = be.call_id;
  out.u.ss_call_result.status.error_code = error_code;
  out.u.ss_call_result.payload = copy_buf(payload, payload_len);
  out.u.ss_call_result.payload_len = payload_len;
  out.u.ss_call_result.origin_fd = be.origin_fd;
  memcpy(out.u.ss_call_result.origin_corr_id, be.origin_corr_id, 16);
  mpscq_enqueue(&workers[be.origin_client_worker]->inbound, &out);
  eventfd_write(workers[be.origin_client_worker]->eventfd, 1);
  return 0;
}
```

### 2.5 SS_LIST_FILES (OP_SS_LIST_FILES)

- Used during registration or reconciliation. Same bridging pattern; result feeds metadata reconciliation.

Helper to issue list (used by reconcile)
```c
uint64_t ns_request_ss_list_files(uint64_t server_id,
                                  uint32_t origin_client_worker,
                                  int origin_fd,
                                  const uint8_t origin_corr_id[16]) {
  SsListFilesReq req = { .server_id = server_id };
  uint8_t *pb = NULL; uint32_t pb_len = 0; serialize_ss_list_files_req(&req, &pb, &pb_len);
  uint64_t call_id = ns_bridge_submit(server_id, OP_SS_LIST_FILES, pb, pb_len,
                                      origin_client_worker, origin_fd, origin_corr_id);
  free(pb);
  return call_id;
}
```

### 2.6 SS_FETCH_FILE (OP_SS_FETCH_FILE)

- Used by EXEC. NS‑SS worker buffers `SsFetchChunk*` until `SsFetchDone` then emits `MSG_SS_CALL_RESULT` with the concatenated buffer as payload.

Worker flow (response aggregation, code‑level)
```c
typedef struct fetch_accum {
  uint8_t *buf; uint32_t len; uint32_t cap;
} fetch_accum_t;

// Map (ss_fd, corr_id_ss) → fetch_accum_t during in-flight fetch
int on_ss_fetch_chunk(ns_worker_t *ss_worker, ns_conn_t *ss_conn,
                      const Header *hdr, const SsFetchChunk *chunk) {
  fetch_accum_t *acc = fetch_accum_lookup_or_create(ss_conn->fd, hdr->corr_id);
  append_bytes(&acc->buf, &acc->len, &acc->cap, chunk->data.bytes, chunk->data.len);
  return 0;
}

int on_ss_fetch_done(ns_worker_t *ss_worker, ns_conn_t *ss_conn,
                     const Header *hdr, const SsFetchDone *done) {
  bridge_entry_t be; fetch_accum_t *acc = NULL;
  if (!bridge_map_peek(ss_conn->fd, hdr->corr_id, &be)) return 0;
  acc = fetch_accum_take(ss_conn->fd, hdr->corr_id); // also removes from map

  worker_msg_t out = {0};
  out.type = MSG_SS_CALL_RESULT;
  out.u.ss_call_result.call_id = be.call_id;
  out.u.ss_call_result.status.error_code = done->status.error_code;
  out.u.ss_call_result.payload = acc ? acc->buf : NULL;
  out.u.ss_call_result.payload_len = acc ? acc->len : 0;
  out.u.ss_call_result.origin_fd = be.origin_fd;
  memcpy(out.u.ss_call_result.origin_corr_id, be.origin_corr_id, 16);
  mpscq_enqueue(&workers[be.origin_client_worker]->inbound, &out);
  eventfd_write(workers[be.origin_client_worker]->eventfd, 1);
  if (acc) free(acc); // note: acc->buf ownership moved
  bridge_map_remove(ss_conn->fd, hdr->corr_id, &be);
  return 0;
}
```

### 2.7 Replication control (optional bonus) — OP_SS_SYNC_REQUEST/RESULT

- Initiation: On CREATE (post-primary), on UPDATE_NOTIFY from primary, and on SS reconnection events for planned replicas, NS‑SS worker sends `OP_SS_SYNC_REQUEST{file_id, primary_server_id, sync_ticket}` to each replica target.
- Replica behavior (per HLD): the Replica SS opens SS-Client → Primary and sends `OP_SS_SYNC_PULL{jwt, file_id}`, streams full content, overwrites locally, updates version, then replies `OP_SS_SYNC_RESULT{success, new_version}`.
- NS handling: on `OP_SS_SYNC_RESULT`, mark replica up-to-date; on failures, schedule retry/backoff. Do not block client flows on these results.

Worker flow (issue + result, code‑level)
```c
// Issue a sync to a replica SS (called by policy triggers)
int ns_issue_sync_request(uint64_t replica_server_id, uint64_t file_id, uint64_t primary_server_id) {
  Ticket t = {0};
  if (ticket_issue_sync(/*uid=*/0, file_id, primary_server_id, &t) != 0) return -1; // uid 0 = system
  SsSyncRequest req = { .file_id = file_id, .primary_server_id = primary_server_id, .sync_ticket = t };
  uint8_t *pb = NULL; uint32_t pb_len = 0; serialize_ss_sync_request(&req, &pb, &pb_len);
  uint8_t dummy_corr[16] = {0};
  uint64_t call_id = ns_bridge_submit(replica_server_id, OP_SS_SYNC_REQUEST, pb, pb_len,
                                      /*origin_worker*/0, /*origin_fd*/-1, dummy_corr);
  // No client to notify; optionally track call_id for logging/retries
  free(pb);
  return call_id ? 0 : -1;
}

// Handle sync result from a replica SS
int on_ss_sync_result(ns_worker_t *ss_worker,
                      ns_conn_t  *ss_conn,
                      const Header *request_header,
                      const SsSyncResult *res) {
  Status st = res->status;
  if (st.error_code == 0 && res->success) {
    // Mark replica healthy/up-to-date
    placement_mark_need_sync(res->file_id, /*server_id=*/get_server_id_from_conn(ss_conn), false);
    catalog_update_version(res->file_id, res->new_version);
  } else {
    // Backoff/retry policy can enqueue another sync later
    schedule_sync_retry(get_server_id_from_conn(ss_conn), res->file_id);
  }
  // Respond with Status only per control-plane convention
  return send_resp(ss_conn, request_header, OP_SS_SYNC_RESULT, &st);
}
```

## 3) Caching and Efficient Search (Name → file_id)

- On CREATE/DELETE, update the name cache: `cache_put_file(name, file_id)` / remove on delete.
- On VIEW/INFO/any name resolution: `cache_lookup_file_id(name)` first; miss → `file_catalog_by_name(name)` then populate cache.
- Placement cache: on CREATE (post-primary bind) and on UPDATE_NOTIFY/heartbeat, refresh `cache_put_servers(file_id, &plan)` to reflect primary and replicas.
- Search algorithms (tries/hash/LRU) are defined in the data‑structures LLD; interfaces above are stable.

## 4) Threading References per Flow

- Pure NS features (REGISTER, LOGIN, DISCONNECT, VIEW, INFO, LIST_USERS, ADDACCESS, REMACCESS, ticket issuance): handled entirely on the Client‑NS worker owning the client fd; no cross‑thread writes; follow inflight/STOP rules.
- Bridged features (CREATE, DELETE, EXEC fetch, reconciliation):
  - Client‑NS worker builds protobuf and calls `ns_bridge_submit(...)` producing `MSG_SS_CALL_BEGIN` → NS‑SS worker.
  - NS‑SS worker sends to SS, maps `(ss_fd, corr_id_ss)` → `call_id` (bridge_entry), and upon SS response sends `MSG_SS_CALL_RESULT` → origin client worker.
  - Client‑NS worker finishes the client request and decrements `inflight`.
- SS control features (REGISTER, HEARTBEAT, UPDATE): NS‑SS worker only.

## 5) Error Handling and Codes (mapping)

- BAD_REQUEST (1001): framing/protobuf decode/invalid args.
- VERSION_UNSUPPORTED (1002): bad header version.
- UNAUTHORIZED (1101): not logged in for a protected op.
- SESSION_EXPIRED (1102): STOP/expiry semantics when new request arrives.
- FORBIDDEN (1103): ACL/ownership check fails.
- NOT_FOUND (1204): user/file absent.
- NAME_EXISTS (1205): create duplicate.
- FILE_LOCKED (1210): surfaced to client via SS on data plane; NS may return only if it has auxiliary checks.
- CONFLICT (1211): placement/meta races.
- SS_UNAVAILABLE (1301): bridged SS down/timeout.
  - For tickets: WRITE/UNDO fail if primary unhealthy; READ/STREAM may pick a healthy replica.
- STREAM_INTERRUPTED (1302): not used on NS control plane.
- EXECUTION_FAILED (1401): local exec failure/timeouts.
- INTERNAL_ERROR (1500), NOT_IMPLEMENTED (1900): catch‑all and gaps.

## 6) Logging (per flow)

- Every client request: on receipt, on terminal response; include worker_id, corr_id, opcode, uid, file_id if known, latency, error_code.
- Bridged calls: log `call_id` on submit and result; NS‑SS worker logs `(ss_fd, corr_id_ss, call_id)` pair for correlation.

## 7) Replica Policy (NS)

- Replication factor: `NS_REPL_FACTOR` (default 3 = 1 primary + 2 replicas). Configurable; capped by available SS.
- Create:
  - Plan placement (primary + replicas). Issue OP_SS_CREATE to primary and all replicas concurrently (multi-bridged). Respond to client after primary ACK; retry/repair replicas lazily.
- Writes/Undo/Checkpoint-Revert:
  - Data-plane modifies primary. Primary sends `OP_SS_FILE_UPDATE_NOTIFY` with new version.
  - NS triggers `OP_SS_SYNC_REQUEST` to all replicas to bring them up-to-date. NS does not wait for sync completion before replying to the client.
- Reads/Streams:
  - Prefer primary if healthy; otherwise choose any healthy replica. Version may lag transiently but will converge via sync.
- Primary health:
  - Determined by recent heartbeat within `NS_HEARTBEAT_TIMEOUT_SECS`. If unhealthy, immediately promote a healthy replica per §7.2; if none exist, data ops return `SS_UNAVAILABLE` until a copy returns.
- Replica health and recovery:
  - On replica heartbeat recovery or re-registration, NS schedules `OP_SS_SYNC_REQUEST` from primary to that replica for all files it should host (policy can be batched/coalesced).
- Delete:
  - NS issues `OP_SS_DELETE` to all placements (primary and replicas). Return success to client if primary delete succeeds; log and retry replica deletions on failure (tombstone policy optional).
### 7.2 Immediate primary promotion; lazy replica healing

- Primary down (missed heartbeat threshold):
  - Immediately promote a healthy replica to primary for each affected file (promotion is per‑file), and demote the old primary into the replica set marked need_sync.
  - Selection: prefer replica with most recent `FileSummary.version`; tie‑break by lowest `busy`, highest `free_bytes`.
  - Steps:
    1) Enumerate files where the down SS is primary: `placement_index_files_by_primary(server_id) → file_ids[]`.
    2) For each `file_id`, pick `new_primary` from placement replicas that are healthy.
    3) `placement_set_primary(file_id, new_primary)`; update caches.
    4) Ensure the old primary remains in the replica set and is flagged for resync: `placement_add_replica(file_id, old_server_id)` (idempotent), then `placement_mark_need_sync(file_id, old_server_id, true)`.
    5) Issue `OP_SS_SYNC_REQUEST` from `new_primary` to all remaining replicas to ensure convergence.
    6) Immediately resume WRITE/UNDO ticket issuance against the new primary.
  - The old primary, when it returns, will be treated as a replica candidate (see reconnect).

  - Replica down:
  - Do not replace immediately; mark as degraded with `down_since=now` in metadata.
  - On each file operation (or periodic background), if `now - down_since > NS_REPL_EVICT_AFTER_SECS`, select a new replacement SS and add as a replica:
    1) Choose candidate SS (least‑busy among healthy with sufficient space).
    2) Issue `OP_SS_SYNC_REQUEST{file_id, primary_server_id, sync_ticket}` to candidate.
    3) On success, `placement_add_replica(file_id, candidate)` and `placement_remove_replica(file_id, old_server_id)`.
  - This yields lazy, workload‑coupled healing while avoiding churn on brief flaps.

Code-level flows

- Promote primary on heartbeat miss (per file):
  1) `placement_index_files_by_primary(down_ss, &files, &n)`
  2) loop `for i in [0..n)`:
     - `placement_get_plan(files[i], &plan)`
     - select `new_primary = choose_healthy(plan.replicas, plan.n_replicas)` (using `ss_registry_is_healthy`)
     - `placement_set_primary(files[i], new_primary)`
     - `placement_add_replica(files[i], down_ss)`
     - `placement_mark_need_sync(files[i], down_ss, true)`
     - for each `r in plan.replicas`: `ns_enqueue_sync_from_primary(r, files[i])`

### 7.3 Reconciliation on SS Register (LLD)

APIs
```c
// Reconcile a server's reported catalog with NS placement after OP_SS_REGISTER.
int ns_reconcile_ss_register(uint64_t server_id, const FileSummary *files, size_t nfiles);

// Internal task enqueue helpers (run on NS‑SS worker that owns server_id)
int ns_enqueue_sync_from_primary(uint64_t target_server_id, uint64_t file_id);
int ns_enqueue_delete_on_server(uint64_t target_server_id, uint64_t file_id);

// Helpers to perform targeted phases of reconcile
int ns_reconcile_sync_assigned(uint64_t server_id, const uint64_t *file_ids, size_t n);
int ns_reconcile_delete_unassigned(uint64_t server_id, const uint64_t *file_ids, size_t n);
```

Algorithm: `ns_reconcile_ss_register(server_id, files[], n)`
 - Invariant: after immediate promotion (§7.2), a reconnecting SS must not be primary for any file. If metadata shows otherwise, fix first by promoting a healthy replica via `placement_set_primary` before proceeding.
- Build sets:
  - `E = placement_expected_for_server(server_id)` (files this SS must host as replica now; after promotion rules, never primary)
  - `R = { f.file_id | f ∈ files[] }` (reported by SS)
- Compute diffs:
  - `missing_assigned = E − R` (assigned replicas missing locally)
  - `unassigned_present = R − E` (files present locally but not assigned)
- Sync assigned:
  - For each `file_id ∈ missing_assigned`:
    - `plan = placement_get_plan(file_id)`; require `ss_registry_is_healthy(plan.primary)`.
    - `ns_enqueue_sync_from_primary(server_id, file_id)`.
    - If this server was the old primary and flagged need_sync: `placement_mark_need_sync(file_id, server_id, false)` after successful sync.
- Delete unassigned:
  - For each `file_id ∈ unassigned_present`: `ns_enqueue_delete_on_server(server_id, file_id)`.

No quarantine/adoption
- We do not quarantine or adopt. Assigned replicas are synced; all other files on the reconnecting SS are deleted immediately. This keeps behavior simple and deterministic.

Threading
- `ns_reconcile_ss_register` is dispatched on the NS‑SS worker that owns `server_id` and uses that worker’s MPSC to enqueue per‑file sync/delete tasks. It does not block `OP_SS_REGISTER` response.

### 7.4 Multi‑failure scenarios (code‑level)

Case A) Sole copy offline (single host)

- Detection: heartbeat miss → `ss_registry_mark_unavailable(host)`; placement has no healthy copies.
- Tickets: READ/STREAM/EXEC → `SS_UNAVAILABLE`; WRITE/UNDO → `SS_UNAVAILABLE`.
- On return (healthy heartbeat + `OP_SS_REGISTER`):
  1) `ns_reconcile_ss_register(host, files[], n)`
  2) Tickets resume immediately (primary healthy again).
  3) Heal to target factor: choose up to `NS_REPL_FACTOR-1` targets and enqueue syncs: for each `target` → `ns_enqueue_sync_from_primary(target, file_id)`; on success `placement_add_replica(file_id, target)`.

Case B) ss1 primary, ss2 replica; ss1 down → promote ss2; ss2 down; ss1 returns

- t1 ss1 down:
  1) `placement_index_files_by_primary(ss1, &files, &n)`
  2) For each `f`: `placement_set_primary(f, ss2)`; `placement_add_replica(f, ss1)`; `placement_mark_need_sync(f, ss1, true)`
- t2 ss2 down: no healthy copies → data tickets return `SS_UNAVAILABLE`.
- t3 ss1 returns:
  1) `ns_reconcile_ss_register(ss1, files[], n)`
  2) For each `f`: `placement_set_primary(f, ss1)`; `placement_remove_replica(f, ss1)`; `placement_mark_need_sync(f, ss1, false)`
  3) When other replicas return or are added: `ns_enqueue_sync_from_primary(replica, f)`


### 7.1 Edge Cases & Procedures (production-minded)

1) SS disconnects (control channel lost):
   - Mark SS as unavailable (`ss_registry_mark_unavailable`).
   - Files where SS is Primary:
     - Immediate per‑file promotion of a healthy replica to primary (see §7.2). Update placement and caches.
     - Resume WRITE/UNDO tickets against the new primary; READ/STREAM unaffected (may use any healthy placement).
     - Trigger `OP_SS_SYNC_REQUEST` from the new primary to remaining replicas for convergence.
   - Files where SS is a Replica:
     - READ/STREAM continue using primary or other replicas.
     - Healing: if offline duration exceeds `NS_REPL_HEAL_TIMEOUT` and primary is healthy, NS may select a new server as replacement replica and issue `OP_SS_SYNC_REQUEST` to it; update placement (`placement_remove_replica` for the offline SS, `placement_add_replica` for the new one). If the original replica later returns, reconcile per §7.3: sync assigned replicas, delete all other files on that SS.

2) SS reconnects (OP_SS_REGISTER with file list):
   - Reconcile catalog by comparing reported files with NS placement for that `server_id` via `ns_reconcile_ss_register(server_id, files, nfiles)` (see §7.3 for exact algorithm).
   - Note: After immediate promotion (see §7.2), a returning SS is never the primary in placement. It is either an assigned replica or a replica candidate.
   - For files where placement assigns this SS as Replica: if missing, issue `OP_SS_SYNC_REQUEST` from the current primary to this SS; upon success, mark replica healthy.
   - For files reported by SS but not assigned in placement: delete them on that SS per §7.3; never serve tickets until reconcile completes.

3) Unassigned files on SS (not owned by placement):
   - Never use for tickets. Delete immediately via `OP_SS_DELETE` during reconcile (§7.3).

4) Primary promotion (default: ON):
   - Candidate selection: healthy replica with highest version; tie‑break by `busy`/`free_bytes`.
   - Steps: enumerate files via reverse index, set new primary, fan‑out sync, resume tickets immediately (see §7.2).

5) Replication factor drift:
   - If replicas drop below `NS_REPL_FACTOR-1` and the primary is healthy, select replacement replicas and sync them from the primary; update placement and caches.
   - If primary is unhealthy, defer healing until primary recovers or promotion is performed.

6) Concurrent writes vs. sync fan‑out:
   - NS triggers sync on every `OP_SS_FILE_UPDATE_NOTIFY`. Multiple syncs may queue; replicas should always pull the latest from primary at request time, so NS can coalesce pending syncs per (file_id, replica_id) to reduce churn.

7) Delete with primary down:
   - Perform promotion first; then issue delete to the new primary and all replicas; clear metadata.

8) Version conflicts (theoretical):
   - Because NS mints write/undo tickets only for the designated primary, replicas cannot get ahead. If metadata disagreement is detected, NS treats the primary’s version as authoritative and re-syncs replicas.

9) NS restart semantics:
   - Out of scope per project spec. On restart, NS rebuilds placement and liveness from SS `OP_SS_REGISTER` payloads and resumes health checks and replication orchestration.

---

This document defines the feature flows and sub‑APIs. Data structure internals (hashes, tries, LRU, maps) are left to the dedicated data‑structures LLD. All flows adhere to the epoll/threading ownership and cross‑thread messaging defined in ns_lld/epoll_and_threading.md and the op semantics in HLD.md.
