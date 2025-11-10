# NS Core APIs — Logical Flows Using the Data Structures

Scope: For every core API declared in `ns_lld/features_and_flows.md` §0.1, this file explains the logical flow of how it is implemented using the data structures defined in `ns_lld/ns_datastructures_lld.md`. It references the exact DS APIs (map/set/sharded) and outlines steps and error handling. No code here — just precise, implementation‑ready guidance.

References
- DS doc: `ns_lld/ns_datastructures_lld.md`
  - Hash sets: `u64set_*`
  - Hash maps: `map_str_u64_*`, `map_u64_ptr_*`, `map_u64_obj_*`
  - Sharded wrappers (thread‑safe): pattern shown for `shmap_u64_ptr_*`; same pattern applies to other maps.

Concurrency & cache notes
- Each operation uses a sharded wrapper (`shmap_*`) to acquire the shard RW lock exactly once, then calls the base `map_*`/`set_*` functions. The names below reference base APIs; in code, invoke them through the sharded wrappers (DS §6).
- Where relevant, update caches (name cache, placement cache) alongside authoritative maps to keep read paths fast.

---

## 1) Users

### user_register(username → user_id)
- DS used
  - `map_str_u64_get/put` for `username → user_id`.
  - `map_u64_ptr_put` for `user_id → username (char*)`.
- Flow
  1) Check existence: `map_str_u64_get(users_by_name, username, &uid)`.
  2) If found → return NAME_EXISTS/EEXIST.
  3) Allocate fresh `user_id` (monotonic counter outside DS).
  4) Insert name→id: `map_str_u64_put(users_by_name, username, user_id)`.
  5) Insert id→name: `map_u64_ptr_put(users_by_id, user_id, strdup(username))`.
  6) Return `user_id`.

### user_login(username)
- DS used: `map_str_u64_get`.
- Flow
  1) Resolve `username → user_id` via `map_str_u64_get`.
  2) If not found → ENOENT.
  3) Return `user_id`.

### user_list()
- DS used: iterate all shards of `map_u64_ptr` (id→name) under read locks.
- Flow
  1) For each shard, enumerate slots where `keys[j] != 0` and collect `(user_id, username)` from `vals[j]`.
  2) Materialize `UserSummary[]` from gathered pairs.

### user_lookup_id(username)
- DS used: `map_str_u64_get`.
- Flow: same as login (read only).

### user_get_name(user_id)
- DS used: `map_u64_ptr_get`.
- Flow
  1) Lookup `user_id → username`.
  2) If found, return an owned copy for the caller (duplicate the char* as needed).

---

## 2) Catalog and ACL

### file_catalog_create(filename, owner_uid → file_id)
- DS used
  - `map_str_u64_get/put` for `filename → file_id`.
  - `map_u64_ptr_put` for `file_id → file_meta*`.
  - In `file_meta`, readers/writers are `u64set_t`.
- Flow
  1) Ensure unique name: `map_str_u64_get(filenames, name, &id)` → if found return NAME_EXISTS/EEXIST.
  2) Allocate new `file_id` and `file_meta*` (heap): init `summary`, init ACL sets via `u64set_init`.
  3) Insert name→id: `map_str_u64_put(filenames, name, file_id)`.
  4) Insert id→meta: `map_u64_ptr_put(files_by_id, file_id, meta)`.
  5) Update name cache: `map_str_u64_put(name_cache, name, file_id)`.

### file_catalog_delete(file_id)
- DS used: `map_u64_ptr_get/del`, `map_str_u64_del`; name cache update.
- Flow
  1) Lookup `file_id → file_meta*` via `map_u64_ptr_get(files_by_id, file_id, &meta)`.
     - If not found → return ENOENT/NOT_FOUND.
  2) Remove `filename → file_id`: `map_str_u64_del(filenames, meta->filename)`.
     - Also remove from name cache: `map_str_u64_del(name_cache, meta->filename)`.
  3) Remove `file_id → meta`: `map_u64_ptr_del(files_by_id, file_id)`.
  4) Free `file_meta*` and its ACL sets (the API’s caller owns the lifetime of `meta`).
  5) Note: Deleting placement entries and reverse indices is handled by placement APIs; invoke them from the higher‑level DELETE control flow as needed.

### file_catalog_by_name(filename)
- DS used: `map_str_u64_get` (authoritative) with optional name cache read‑through.
- Flow
  1) Try cache: `map_str_u64_get(name_cache, filename, &file_id)`; if hit → return `file_id`.
  2) Authoritative lookup: `map_str_u64_get(filenames, filename, &file_id)`.
     - If not found → return ENOENT/NOT_FOUND.
  3) Populate cache: `map_str_u64_put(name_cache, filename, file_id)` and return `file_id`.
  4) Note: This API returns only `file_id`. To retrieve metadata, chain `file_catalog_summary(file_id)`.

### file_catalog_summary(file_id)
- DS used: `map_u64_ptr_get`.
- Flow
  1) Get `file_meta*` by id via `map_u64_ptr_get(files_by_id, file_id, &meta)`; if missing → ENOENT.
  2) Copy or reference `meta->summary` to output.

### acl_grant(file_id, target_uid, write)
- DS used: `map_u64_ptr_get` → `meta->acl.readers/writers` (u64set).
- Flow
  1) Get file meta via `map_u64_ptr_get(files_by_id, file_id, &meta)`; if missing → ENOENT.
  2) If `write == true`: `u64set_add(&meta->acl.writers, target_uid)` (no‑op if already present).
  3) Always `u64set_add(&meta->acl.readers, target_uid)`.

### acl_revoke(file_id, target_uid)
- DS used: `u64set_del` on both readers and writers.
- Flow
  1) Get file meta; if missing → ENOENT.
  2) `u64set_del(meta->acl.writers, target_uid)` and `u64set_del(meta->acl.readers, target_uid)` (no‑op if absent).

### acl_lists(file_id)
- DS used: read both ACL `u64set_t` and materialize usernames.
- Flow
  1) Get file meta; if missing → ENOENT.
  2) Iterate readers’ set and for each `uid`, fetch name via `map_u64_ptr_get(users_by_id, uid, &name)`; append to readers list.
  3) Same for writers.

### acl_is_owner(file_id, uid)
- DS used: field compare on `file_meta->acl.owner_uid`.
- Flow
  1) Fetch meta; if missing → ENOENT.
  2) Compare `meta->acl.owner_uid == uid` and return boolean.

### acl_check_access(file_id, uid, for_write)
- DS used: `u64set_has`.
- Flow
  1) Fetch meta; if missing → ENOENT.
  2) If `owner_uid == uid` → allow.
  3) Else if `for_write == false` and `u64set_has(readers, uid)` → allow.
  4) Else if `for_write == true` and `u64set_has(writers, uid)` → allow.
  5) Else deny.

---

## 3) Placement (Primary/Replicas + Reverse Indices)

Data structures
- `map_u64_obj` for `file_id → placement_entry` (inline struct: primary, replicas[], need_sync[]).
- Reverse indices
  - `map_u64_ptr` for `server_id → u64set*` of file_ids (two maps: primary_index, replica_index).

### placement_select_plan(file_id, desired_replicas → plan)
- DS used: SS registry’s `map_u64_ptr` (server_id → ss_info*), plus a round‑robin cursor and the process‑wide `ss_live_vec` of healthy `server_id`s (maintained on REGISTER/HEARTBEAT).
- Production‑grade Flow (O(K), no per‑create sorting)
  1) Snapshot `ss_live_vec` (lockless or short read‑lock). If empty → SS_UNAVAILABLE/ENOENT.
  2) Choose primary by round‑robin: advance `rr_primary` (atomic) and scan forward (wrap) until a server passes:
     - Health: `now - last_seen_unix ≤ timeout` (via `map_u64_ptr_get(servers, server_id, &info)`).
     - Capacity: `info.free_bytes ≥ MIN_FILE_BYTES` and `info.busy ≤ BUSY_MAX`.
     If none pass after a full loop → SS_UNAVAILABLE/ENOENT.
  3) Choose replicas: continue scanning forward from the primary’s index, skipping already selected servers, applying the same health/capacity checks, until picking `min(desired_replicas, NS_MAX_REPLICAS)` or exhausting the ring.
  4) Optional improvement (still O(K)): Power‑of‑Two Choices for primary/replicas — probe two candidates derived from RR (e.g., `i` and `i+rand()`), select the one with lower `busy`/higher `free_bytes`.

### placement_bind_plan(file_id, plan)
- DS used: `map_u64_obj_put` (file→placement) and reverse indices.
- Flow
  1) Read previous entry (if any) via `map_u64_obj_get` into a temp buffer.
  2) Write new entry via `map_u64_obj_put`.
  3) Update reverse indices:
     - For old entry: for each old `primary`/`replicas[i]`, get its set via `map_u64_ptr_get(index, server_id, (void**)&set)` and `u64set_del(set, file_id)`.
     - For new entry: ensure a set for each server (create if missing), then `u64set_add(set, file_id)`.
  4) Refresh placement cache: `map_u64_obj_put(placement_cache, file_id, plan)`.

### placement_get_plan(file_id)
- DS used: `map_u64_obj_get`.
- Flow: copy current placement entry (by value) out.

### placement_add_replica(file_id, server_id)
- DS used: `map_u64_obj_get/put` and replica reverse index.
- Flow
  1) Fetch entry; if missing → ENOENT. Check not already present and capacity `< NS_MAX_REPLICAS`.
  2) Append replica; set `need_sync[i]=1`.
  3) `map_u64_obj_put` updated entry.
  4) In replica_index: ensure `u64set` for `server_id`, then `u64set_add(file_id)`.
  5) Update placement cache.

### placement_remove_replica(file_id, server_id)
- DS used: `map_u64_obj_get/put`; remove; update replica_index `u64set_del`; update cache.

### placement_set_primary(file_id, new_primary)
- DS used: `map_u64_obj_get/put`; update primary_index sets accordingly (old primary `u64set_del`, new `u64set_add`); update cache.

### placement_mark_need_sync(file_id, server_id, need)
- DS used: `map_u64_obj_get/put` -> toggle `need_sync[i]` for that replica; update cache if stored by value.

### placement_need_sync(file_id, server_id)
- DS used: `map_u64_obj_get` -> read `need_sync[i]` for that replica; return boolean.

### placement_index_files_by_primary(server_id)
- DS used: primary_index `map_u64_ptr_get(primary_index, server_id, (void**)&set)`.
- Flow: If set exists, iterate the `u64set` and return file_ids; else return empty list.

### placement_index_files_by_replica(server_id)
- DS used: same as above on `replica_index`; empty list if set missing/empty.

### placement_expected_for_server(server_id)
- DS used: union of results from both reverse indices.
- Flow: gather both sets; merge into an output list (deduplicate if needed to avoid double entries).

### placement_role_of_server(file_id, server_id)
- DS used: `map_u64_obj_get`. Flow: fetch entry; if missing → ENOENT; compare against primary and replicas[]; return role {0,1,2}.

### catalog_file_exists(file_id)
- DS used: catalog `map_u64_ptr_get(files_by_id, file_id, &meta)`; return true if found, else false.

### placement_replica_count(file_id)
- DS used: `map_u64_obj_get`; if found, return `entry.n_replicas`; else ENOENT.

---

## 4) SS Registry and Liveness

Data structures
- `map_u64_ptr` for `server_id → ss_info*`.

### ss_registry_register(requested_server_id, .. → assigned_server_id)
- DS used: `map_u64_ptr_get/put`.
- Flow
  1) If `requested_server_id == 0` or not present in `map_u64_ptr`, assign new id (counter); else use requested.
  2) Upsert `server_id → ss_info*` with client/control addresses/ports and `last_seen_unix = now` (update existing or insert new).

### ss_registry_update_heartbeat(server_id, free_bytes, files, busy, now_unix)
- DS used: `map_u64_ptr_get/put`.
- Flow
  1) Get `server_id → ss_info*`; if missing → ENOENT.
  2) Update `free_bytes`, `files`, `busy`, and `last_seen_unix`.

### ss_registry_mark_unavailable(server_id)
- DS used: `map_u64_ptr_get/put`.
- Flow: get record; if present set `ss_info.healthy = 0`; idempotent if already 0.

### ss_registry_is_healthy(server_id)
- DS used: `map_u64_ptr_get`; simple time check.
- Flow: get record; compute `healthy = (rec.healthy == 1 && now - last_seen_unix ≤ timeout)`; return boolean.

---

## 5) Caches (Optional but Recommended)

### Name cache (name → file_id)
- DS used: `map_str_u64_get/put/del`.
- Flow: on miss, populate after authoritative lookup; invalidate on DELETE/RENAME; used opportunistically by VIEW/INFO; authoritative source remains the catalog map.

### Placement cache (file_id → PlacementPlan)
- DS used: `map_u64_obj_get/put` (by‑value).
- Flow: refresh after CREATE/UPDATE/HEARTBEAT/PLACEMENT_MUTATE; read by ticket issuers; overwrite on refresh (no eviction policy needed initially).

---

## 6) Error Handling (Mapping)

- If `map_*_get` fails → surface NOT_FOUND / ENOENT class errors.
- If capacity constraints hit (e.g., replicas ≥ `NS_MAX_REPLICAS`) → ENOSPC/CONFLICT.
- `u64set_add` on existing element is a no‑op.
- All operations are wrapped in sharded locks (reader/writer) as described in DS §6 to ensure thread safety.

---

## 7) Ticketing (Client ⇄ NS Issuance)

All ticket issuers follow a shared pattern: resolve filename → file_id, check ACLs, select a healthy SS (primary or replica per op), then mint a JWT. Use name cache opportunistically and refresh placement cache where appropriate.

Common DS used
- Names: `map_str_u64_get(name_cache, name, &file_id)` with fallback to `map_str_u64_get(filenames, ...)` and cache fill via `map_str_u64_put(name_cache, ...)`.
- ACLs/Meta: `map_u64_ptr_get(files_by_id, file_id, &meta)` for owner and ACL sets.
- Placement: `map_u64_obj_get(placement_by_file, file_id, &entry)`; or `map_u64_obj_get(placement_cache, file_id, &plan)` if cache present.
- SS health: `map_u64_ptr_get(servers, server_id, &ss_info)` + liveness check.

### read_ticket(filename)
- Flow
  1) Resolve name→file_id using name cache then catalog.
  2) Check read ACL: fetch `meta` and test owner/`u64set_has(meta->acl.readers, uid)`.
  3) Select SS for read: prefer primary if healthy else any healthy replica using placement entry and SS registry.
  4) Mint JWT READ ticket (no DS change).

### stream_ticket(filename)
- Identical to read_ticket but op = STREAM; SS selection same as READ.

### write_ticket(filename, sentence_number)
- Flow
  1) Resolve name→file_id.
  2) Check write ACL: owner or `u64set_has(meta->acl.writers, uid)`.
  3) Ensure primary exists and is healthy; if not, attempt promotion (see §10) then refresh entry; if still none → SS_UNAVAILABLE.
  4) Mint JWT WRITE with target = primary.

### undo_ticket(filename)
- Flow
  1) Resolve name→file_id.
  2) Check write privilege (owner/writer).
  3) Ensure healthy primary (promotion if needed).
  4) Mint JWT UNDO with target = primary.

### Checkpoint tickets
- Common prechecks: resolve name→file_id; ACL checks (WRITE for create/revert; READ for view/list); primary health for mutating ops.

#### checkpoint_create_ticket(filename, tag)
- Flow: WRITE ACL; healthy primary; mint CHECKPOINT_CREATE for primary.

#### checkpoint_view_ticket(filename, tag)
- Flow: READ ACL; select any healthy SS (like READ); mint CHECKPOINT_VIEW.

#### checkpoint_revert_ticket(filename, tag)
- Flow: WRITE ACL; healthy primary; mint CHECKPOINT_REVERT.

#### checkpoint_list_ticket(filename)
- Flow: READ ACL; select any healthy SS; mint CHECKPOINT_LIST.

Note: JWT minting itself is outside DS; DS is used to resolve/authorize and pick target SS.

---

## 8) Bridging (NS ⇄ SS Control via NS Workers)

Concepts
- Pending client call table (by `call_id`): `map_u64_obj` storing `{origin_fd, origin_corr_id, op_tag, file_id, deadline_ms}`.
- SS correlation map (per SS worker): `map_u64_ptr` keyed by a 64‑bit hash of `corr_id_ss` → pending record pointer. Use a stable 64‑bit hash (e.g., FNV‑1a over 16 bytes) to reuse DS APIs.
- Backpressure and timeouts (prod‑grade):
  - If `pending_calls.len` exceeds threshold, reject new bridges with RETRY/BUSY to avoid memory blow‑up.
  - On `deadline_ms` expiry, remove from `pending_calls` and surface SS_UNAVAILABLE.
  - Corr hash collisions: verify full 16‑byte `corr_id_ss` before accepting; if mismatch, continue probing or treat as missing.
  - Cancellation: on client disconnect, purge that client’s pending entries (scan per‑shard bounded by table size; optionally maintain an auxiliary `map_u64_set` per client fd for O(1) purge in production).

### ns_bridge_submit(server_id, opcode, payload, origin_info)
- DS used: `map_u64_obj_put(pending_calls, call_id, pending_call)` and per‑SS worker `map_u64_ptr_put(corr_map, corr_id_hash, pending_ref)`.
- Flow
  1) Allocate `call_id` and compose pending record (origin info, op_tag, deadlines); `map_u64_obj_put(pending_calls, call_id, &rec)`.
  2) Send frame to SS with fresh `corr_id_ss`.
  3) Insert correlation in per‑SS map: `map_u64_ptr_put(corr_map, hash64(corr_id_ss), rec_ptr)`.

### on_ss_response(ss_fd, corr_id_ss, status, payload)
- DS used: `map_u64_ptr_get/del(corr_map, corr_id_hash, &rec)` then `map_u64_obj_get/ del(pending_calls, call_id, &rec)`.
- Flow
  1) Look up correlation by `hash64(corr_id_ss)`; fetch pending record pointer; remove from corr_map.
  2) Look up and remove the pending entry by `call_id` from `pending_calls`.
  3) Route the result to the origin client worker using `origin_fd` and `origin_corr_id` from the record.

---

## 9) Execution (OP_EXECUTE)

- Flow
  1) Resolve name→file_id (with cache), confirm READ ACL.
  2) Select a healthy SS (prefer primary, else replica) for fetch.
  3) Bridge `OP_SS_FETCH_FILE` using ns_bridge_submit; store pending record with `op_tag=EXEC_FETCH`.
  4) On response: match via corr_map → pending_calls; forward file bytes into local exec stage (outside DS scope).

---

## 10) Replication Triggers & Placement Updates

### On SS file update notify (OP_SS_FILE_UPDATE_NOTIFY)
- DS used: `map_u64_ptr_get/put(files_by_id, file_id, &meta)` to update `summary`; `map_u64_obj_put(placement_cache, file_id, plan)`.
- Flow
  1) Update catalog summary for `file_id`.
  2) Fetch placement entry; for each replica server_id, if healthy, enqueue sync (outside DS). Optionally coalesce per (file_id, replica_id).
  3) Refresh placement cache with latest plan (if maintained).

### Immediate primary promotion on SS down
- DS used: `placement_index_files_by_primary(down_ss)`, `map_u64_obj_get/put(entry)`, reverse index updates via u64sets, `ss_registry_is_healthy`.
- Flow
  1) Enumerate files where down SS is primary.
  2) For each file: select a healthy replica; `placement_set_primary(file_id, new_primary)` and `placement_mark_need_sync(file_id, old_primary, true)`.
  3) Update reverse indices and placement cache per mutation.

### Lazy replica healing
- DS used: placement entry get/put, reverse index; SS health.
- Flow: after time threshold, choose replacement SS and schedule `OP_SS_SYNC_REQUEST`; on success, `placement_add_replica(file_id, new_replica)` and remove the old.

---

## 11) Reconciliation on SS Register

- DS used: `placement_expected_for_server(server_id)` and reverse indices; `map_u64_ptr` servers; `map_u64_obj` placements.
- Flow
  1) Compute expected set E from placement (primary+replica assignments) for this `server_id`.
  2) Obtain reported set R from SS (external input).
  3) Diff: `missing_assigned = E − R` and `unassigned_present = R − E`.
  4) For each in `missing_assigned`: enqueue sync from the current primary (outside DS).
  5) For each in `unassigned_present`: enqueue delete on this server.

---

## 12) Metadata Requests (On‑Demand)

### NS → SS metadata request (OP_SS_FILE_METADATA_REQUEST)
- DS used: placement plan to target primary or specific SS; pending_calls map.
- Flow
  1) Decide target SS based on plan.
  2) `ns_bridge_submit` to send request; record pending.
  3) On response, update catalog summary and placement cache.

---

## 13) Notes on Caching & Idempotency

- Name cache writes on CREATE; invalidates on DELETE; never authoritative.
- Placement cache refreshed on CREATE/update/promotions; overwritten rather than evicted.
- All set/map mutations are idempotent: adding existing element or removing absent element is a no‑op.
