# NS Core Data Structures and API Implementations

Scope: Concrete, thread-safe implementations for the NS “Core services” APIs defined in features_and_flows.md §0.1. The top section specifies the data structures (structs, indices, sharding, locking) used by each module with brief code sketches. The second section provides clean, consistent C-style implementations of every API function referenced by features_and_flows.md, including helpers that prior flows rely on (selection, caching, tickets, protobuf builders).

All code below is implementation-oriented LLD: it shows representative structs and algorithmic steps with real code outlines designed to be practical in C.

---

## 1) Data Structures (Thread-Safe, Sharded)

### 1.1 Concurrency and hashing

```c
// Shard count drives concurrency (one RW lock per shard) and reduces contention.
// Default to 1024 shards (power-of-two) which scales well across many cores.
// In production, make this runtime-configurable (e.g., shards = clamp(next_pow2(cpus*32), 1024, 16384)).
#define NS_SHARDS 1024u
// Configure maximum number of replicas per file (K). Default 2 (primary + up to 2 replicas total factor 3).
#ifndef NS_MAX_REPLICAS
#define NS_MAX_REPLICAS 2u
#endif

typedef pthread_rwlock_t rwlock_t; // POSIX RW lock; per-shard

static inline uint64_t fnv1a64(const void *buf, size_t len) {
  const uint8_t *p = (const uint8_t*)buf;
  uint64_t h = 1469598103934665603ull;
  while (len--) {
    h ^= *p++;
    h *= 1099511628211ull;
  }
  return h;
}

static inline uint32_t shard_for_u64(uint64_t k) {
  return (uint32_t)(k % NS_SHARDS);
}

static inline uint32_t shard_for_str(const char *s) {
  return (uint32_t)(fnv1a64(s, strlen(s)) % NS_SHARDS);
}
```

This design uses lock sharding (64 shards) with RW locks. It is simple, robust, and common in systems written in C/C++ where lock-free maps are not readily available. Sharding reduces contention significantly versus a single global lock (industry-standard pattern: sharded hash maps + RW locks).

### 1.2 Users module

Data structures:

```c
typedef struct user_rec {
  uint64_t user_id;
  char    *username;   // interned/canonicalized
} user_rec_t;

typedef struct user_shard {
  rwlock_t   lock;
  // name → id map (closed addressing)
  char     **name_keys;
  uint64_t  *name_vals;
  size_t     name_cap;
  size_t     name_len;
  // id → name map
  uint64_t  *id_keys;
  char     **id_vals;
  size_t     id_cap;
  size_t     id_len;
} user_shard_t;

typedef struct user_table {
  _Atomic uint64_t next_user_id; // starts at 1
  user_shard_t     shard[NS_SHARDS];
} user_table_t;

static user_table_t g_users;
```

Implementation notes:
- Username uniqueness enforced in name→id map. Ids are monotonically increasing (`next_user_id`).
- String keys are stored as heap-allocated copies (interned for stable pointers if desired).
- Both indices kept in sync on writes.

### 1.3 File catalog and ACLs

```c
typedef struct acl_sets {
  uint64_t owner_uid;
  // Readers/writers as unordered sets (open addressed arrays)
  uint64_t *readers;
  size_t    readers_cap;
  size_t    readers_len;
  uint64_t *writers;
  size_t    writers_cap;
  size_t    writers_len;
} acl_sets_t;

typedef struct file_meta {
  uint64_t     file_id;
  char        *filename;   // canonical name (globally unique)
  FileSummary  summary;    // per HLD (version, counts, timestamps, owner, placements etc.)
  acl_sets_t   acl;        // owner/readers/writers
} file_meta_t;

typedef struct catalog_shard {
  rwlock_t lock;
  // name → id
  char        **name_keys;
  uint64_t     *name_vals;
  size_t        name_cap;
  size_t        name_len;
  // id → file_meta*
  uint64_t      *id_keys;
  file_meta_t  **id_vals;
  size_t         id_cap;
  size_t         id_len;
} catalog_shard_t;

typedef struct catalog_table {
  _Atomic uint64_t next_file_id; // starts at 1
  catalog_shard_t  shard[NS_SHARDS];
} catalog_table_t;

static catalog_table_t g_catalog;
```

Implementation notes:
- `FileSummary.owner` holds username for wire; internally we track `owner_uid` in ACL. Keep both updated.
- On create/delete, update both `name→id` and `id→meta` maps.
- ACL sets are per-file arrays with open addressing. Operations: contains/insert/erase by user_id.

### 1.4 Placement (primary/replicas + reverse indices)

```c
typedef struct placement_entry {
  uint64_t primary;
  // Replicas and need_sync flags track each replica’s resync requirement
  uint64_t replicas[NS_MAX_REPLICAS];        // cap configurable via NS_MAX_REPLICAS
  uint8_t  need_sync[NS_MAX_REPLICAS];       // 0/1 aligned with replicas[]
  uint32_t n_replicas;
} placement_entry_t;

// Generic hash map and hash set (double-hash, open addressing) for u64 keys.
typedef struct u64set {
  uint64_t *keys;
  size_t    cap;
  size_t    len;
} u64set_t;

typedef struct u64map  {
  uint64_t *keys;
  void    **vals;
  size_t    cap;
  size_t    len;
} u64map_t;

typedef struct placement_shard {
  rwlock_t  lock;
  // file_id → placement_entry (value stored by value for cache locality)
  uint64_t         *file_keys;
  placement_entry_t *file_vals;
  size_t            file_cap;
  size_t            file_len;
  // reverse indices: server_id → set(file_id)
  u64map_t  primary_index;    // key: server_id, val: u64set_t*
  u64map_t  replica_index;    // key: server_id, val: u64set_t*
} placement_shard_t;

typedef struct placement_table {
  placement_shard_t shard[NS_SHARDS];
} placement_table_t;

static placement_table_t g_place;
```

Implementation notes:
- Reverse indices allow fast “files by primary” and “files by replica” lookups.
- `placement_expected_for_server` is union(primary_index[s], replica_index[s]).

### 1.5 SS registry and liveness

```c
typedef struct ss_info {
  uint64_t server_id;
  char    *ss_client_addr;
  uint32_t ss_client_port;
  char    *ss_control_addr;
  uint32_t ss_control_port;
  uint64_t free_bytes;
  uint64_t files;
  uint64_t busy;         // active ops (see HLD)
  int64_t  last_seen_unix;
  uint8_t  healthy;      // derived from last_seen within timeout
} ss_info_t;

typedef struct ss_shard {
  rwlock_t lock;
  uint64_t   *id_keys;
  ss_info_t **id_vals;
  size_t      id_cap;
  size_t      id_len;
  _Atomic uint64_t next_server_id; // for assignments
} ss_shard_t;

typedef struct ss_registry {
  ss_shard_t shard[NS_SHARDS];
  _Atomic int64_t heartbeat_timeout_secs; // e.g., NS_HEARTBEAT_TIMEOUT_SECS
} ss_registry_t;

static ss_registry_t g_ss;
```

Implementation notes:
- Health is computed at read time from `now - last_seen_unix <= heartbeat_timeout`.
- Assign new server_id when requested=0 or unknown.

### 1.6 Pending bridged calls (NS↔SS)

```c
typedef enum { CREATE_PRIMARY=1, DELETE_PRIMARY=2, EXEC_FETCH=3 } op_tag_e;

typedef struct pending_call {
  uint64_t call_id;
  int      origin_fd;
  uint8_t  origin_corr_id[16];
  uint64_t deadline_ms;
  op_tag_e op_tag;
  uint64_t file_id; // for CREATE/EXEC flows
} pending_call_t;

typedef struct pending_shard {
  rwlock_t lock;
  uint64_t       *id_keys;
  pending_call_t *vals;
  size_t          cap;
  size_t          len;
} pending_shard_t;

typedef struct pending_table {
  pending_shard_t shard[NS_SHARDS];
} pending_table_t;

static pending_table_t g_pending;
```

Operations: insert(call_id, rec), lookup(call_id), erase(call_id). Sharded hash map with RW locks.

### 1.7 Caches

```c
// Name → file_id (read-mostly); Placement cache file_id → PlacementPlan
typedef struct namecache_shard {
  rwlock_t  lock;
  char    **keys;
  uint64_t *vals;
  size_t    cap;
  size_t    len;
} namecache_shard_t;

typedef struct srvcache_shard  {
  rwlock_t      lock;
  uint64_t     *keys;
  PlacementPlan *vals;
  size_t        cap;
  size_t        len;
} srvcache_shard_t;

typedef struct name_cache {
  namecache_shard_t shard[NS_SHARDS];
} name_cache_t;

typedef struct srv_cache  {
  srvcache_shard_t  shard[NS_SHARDS];
} srv_cache_t;

static name_cache_t g_namecache;
static srv_cache_t  g_srvcache;
```

Notes: simple caches with RW locks; no eviction required for scope of project. Writes on CREATE/DELETE and placement updates keep them fresh (industry practice: keep caches simple when dataset is small and update cost is well controlled).

---

## 2) Core API Implementations

These are the concrete definitions for all functions listed in features_and_flows.md §0.1. Error codes map to the HLD table. All functions are thread-safe via per-module sharding + RW locks.

### 2.1 Users

```c
int user_register(const char *username, uint64_t *user_id_out) {
  if (!username || !*username || !user_id_out) return EINVAL;
  uint32_t sh = shard_for_str(username);
  user_shard_t *s = &g_users.shard[sh];

  pthread_rwlock_wrlock(&s->lock);
  // if exists, fail
  uint64_t existing = 0;
  if (map_get_str_u64(s->name_keys, s->name_vals, s->name_cap, s->name_len, username, &existing)) {
    pthread_rwlock_unlock(&s->lock);
    return EEXIST;
  }
  uint64_t id = __atomic_add_fetch(&g_users.next_user_id, 1, __ATOMIC_RELAXED);
  char *name_copy = strdup(username);
  map_put_str_u64(&s->name_keys, &s->name_vals, &s->name_cap, &s->name_len, name_copy, id);
  map_put_u64_str(&s->id_keys, &s->id_vals, &s->id_cap, &s->id_len, id, name_copy);
  pthread_rwlock_unlock(&s->lock);
  *user_id_out = id;
  return 0;
}

int user_login(const char *username, uint64_t *user_id_out) {
  return user_lookup_id(username, user_id_out);
}

int user_list(UserSummary **arr, size_t *n) {
  if (!arr || !n) {
    return EINVAL;
  }
  *arr = NULL;
  *n = 0;

  // Collect from all shards under read locks; upper bound = sum of shard.id_len
  size_t total = 0;
  for (uint32_t i = 0; i < NS_SHARDS; ++i) {
    total += g_users.shard[i].id_len;
  }

  UserSummary *out = (UserSummary*)calloc(total ? total : 1, sizeof(UserSummary));
  size_t pos = 0;

  for (uint32_t i = 0; i < NS_SHARDS; ++i) {
    user_shard_t *s = &g_users.shard[i];
    pthread_rwlock_rdlock(&s->lock);
    for (size_t j = 0; j < s->id_len; ++j) {
      if (!s->id_keys[j]) {
        continue; // skip empty
      }
      out[pos].user_id = s->id_keys[j];
      out[pos].username = strdup(s->id_vals[j]);
      ++pos;
    }
    pthread_rwlock_unlock(&s->lock);
  }
  *arr = out;
  *n = pos;
  return 0;
}

int user_lookup_id(const char *username, uint64_t *user_id_out) {
  if (!username || !user_id_out) {
    return EINVAL;
  }
  *user_id_out = 0;

  uint32_t sh = shard_for_str(username);
  user_shard_t *s = &g_users.shard[sh];
  pthread_rwlock_rdlock(&s->lock);
  uint64_t id = 0;
  bool ok = map_get_str_u64(s->name_keys, s->name_vals, s->name_cap, s->name_len, username, &id);
  pthread_rwlock_unlock(&s->lock);

  if (!ok) {
    return ENOENT;
  }
  *user_id_out = id;
  return 0;
}

int user_get_name(uint64_t user_id, char **username_out) {
  if (!username_out) {
    return EINVAL;
  }
  *username_out = NULL;

  uint32_t sh = shard_for_u64(user_id);
  user_shard_t *s = &g_users.shard[sh];
  pthread_rwlock_rdlock(&s->lock);
  char *name = NULL;
  bool ok = map_get_u64_str(s->id_keys, s->id_vals, s->id_cap, s->id_len, user_id, &name);
  pthread_rwlock_unlock(&s->lock);

  if (!ok) {
    return ENOENT;
  }
  *username_out = strdup(name);
  return 0;
}
```

### 2.2 Catalog and ACLs

Helpers:

```c
static inline bool set_has_u64(const uint64_t *keys, size_t cap, size_t len, uint64_t v);
static inline void set_add_u64(uint64_t **keys, size_t *cap, size_t *len, uint64_t v);
static inline void set_del_u64(uint64_t *keys, size_t cap, size_t len, uint64_t v);
```

Implementations:

```c
int file_catalog_create(const char *filename, uint64_t owner_uid, uint64_t *file_id_out) {
  if (!filename || !*filename || !file_id_out) {
    return EINVAL;
  }
  uint32_t sh = shard_for_str(filename);
  catalog_shard_t *s = &g_catalog.shard[sh];
  pthread_rwlock_wrlock(&s->lock);
  uint64_t existing = 0;
  if (map_get_str_u64(s->name_keys, s->name_vals, s->name_cap, s->name_len, filename, &existing)) {
    pthread_rwlock_unlock(&s->lock);
    return EEXIST;
  }
  uint64_t fid = __atomic_add_fetch(&g_catalog.next_file_id, 1, __ATOMIC_RELAXED);
  file_meta_t *m = (file_meta_t*)calloc(1, sizeof(file_meta_t));
  m->file_id = fid;
  m->filename = strdup(filename);
  m->summary.file_id = fid;
  m->summary.filename = m->filename;
  m->summary.version = 1;
  char *owner_name = NULL;
  user_get_name(owner_uid, &owner_name);
  m->summary.owner = owner_name ? owner_name : strdup("unknown");
  time_t nowts = time(NULL);
  m->summary.created_unix = nowts;
  m->summary.updated_unix = nowts;
  m->summary.last_access_unix = nowts;
  m->acl.owner_uid = owner_uid;

  map_put_str_u64(&s->name_keys, &s->name_vals, &s->name_cap, &s->name_len, m->filename, fid);
  map_put_u64_ptr(&s->id_keys, (void***)&s->id_vals, &s->id_cap, &s->id_len, fid, m);
  pthread_rwlock_unlock(&s->lock);
  *file_id_out = fid;
  return 0;
}

int file_catalog_delete(uint64_t file_id) {
  uint32_t sh = shard_for_u64(file_id);
  catalog_shard_t *s = &g_catalog.shard[sh];
  pthread_rwlock_wrlock(&s->lock);
  file_meta_t *m = NULL;
  if (!map_get_u64_ptr(s->id_keys, (void**)s->id_vals, s->id_cap, s->id_len, file_id, (void**)&m)) {
    pthread_rwlock_unlock(&s->lock);
    return ENOENT;
  }
  // remove maps
  map_del_str(&s->name_keys, &s->name_vals, &s->name_cap, &s->name_len, m->filename);
  map_del_u64(&s->id_keys, (void***)&s->id_vals, &s->id_cap, &s->id_len, file_id);
  pthread_rwlock_unlock(&s->lock);

  // Free meta (including ACL sets)
  free(m->summary.owner);
  free(m->acl.readers);
  free(m->acl.writers);
  free(m->filename);
  free(m);
  return 0;
}

int file_catalog_by_name(const char *filename, uint64_t *file_id_out) {
  if (!filename || !file_id_out) {
    return EINVAL;
  }
  *file_id_out = 0;
  uint32_t sh = shard_for_str(filename);
  catalog_shard_t *s = &g_catalog.shard[sh];
  pthread_rwlock_rdlock(&s->lock);
  uint64_t fid = 0;
  bool ok = map_get_str_u64(s->name_keys, s->name_vals, s->name_cap, s->name_len, filename, &fid);
  pthread_rwlock_unlock(&s->lock);
  if (!ok) {
    return ENOENT;
  }
  *file_id_out = fid;
  return 0;
}

int file_catalog_summary(uint64_t file_id, FileSummary *sum) {
  if (!sum) {
    return EINVAL;
  }
  memset(sum, 0, sizeof(*sum));
  uint32_t sh = shard_for_u64(file_id);
  catalog_shard_t *s = &g_catalog.shard[sh];
  pthread_rwlock_rdlock(&s->lock);
  file_meta_t *m = NULL;
  bool ok = map_get_u64_ptr(s->id_keys, (void**)s->id_vals, s->id_cap, s->id_len, file_id, (void**)&m);
  if (ok) {
    *sum = m->summary; // shallow copy; strings are borrowed
  }
  pthread_rwlock_unlock(&s->lock);
  return ok ? 0 : ENOENT;
}

int acl_grant(uint64_t file_id, uint64_t target_uid, bool write) {
  uint32_t sh = shard_for_u64(file_id);
  catalog_shard_t *s = &g_catalog.shard[sh];
  pthread_rwlock_wrlock(&s->lock);
  file_meta_t *m = NULL;
  if (!map_get_u64_ptr(s->id_keys, (void**)s->id_vals, s->id_cap, s->id_len, file_id, (void**)&m)) {
    pthread_rwlock_unlock(&s->lock);
    return ENOENT;
  }
  if (write) {
    set_add_u64(&m->acl.writers, &m->acl.writers_cap, &m->acl.writers_len, target_uid);
  }
  set_add_u64(&m->acl.readers, &m->acl.readers_cap, &m->acl.readers_len, target_uid);
  pthread_rwlock_unlock(&s->lock);
  return 0;
}

int acl_revoke(uint64_t file_id, uint64_t target_uid) {
  uint32_t sh = shard_for_u64(file_id);
  catalog_shard_t *s = &g_catalog.shard[sh];
  pthread_rwlock_wrlock(&s->lock);
  file_meta_t *m = NULL;
  if (!map_get_u64_ptr(s->id_keys, (void**)s->id_vals, s->id_cap, s->id_len, file_id, (void**)&m)) {
    pthread_rwlock_unlock(&s->lock);
    return ENOENT;
  }
  set_del_u64(m->acl.writers, m->acl.writers_cap, m->acl.writers_len, target_uid);
  set_del_u64(m->acl.readers, m->acl.readers_cap, m->acl.readers_len, target_uid);
  pthread_rwlock_unlock(&s->lock);
  return 0;
}

int acl_lists(uint64_t file_id, char ***readers, size_t *nr, char ***writers, size_t *nw) {
  if (!readers || !writers || !nr || !nw) {
    return EINVAL;
  }
  *readers = NULL;
  *writers = NULL;
  *nr = 0;
  *nw = 0;
  uint32_t sh = shard_for_u64(file_id);
  catalog_shard_t *s = &g_catalog.shard[sh];
  pthread_rwlock_rdlock(&s->lock);
  file_meta_t *m = NULL;
  if (!map_get_u64_ptr(s->id_keys, (void**)s->id_vals, s->id_cap, s->id_len, file_id, (void**)&m)) {
    pthread_rwlock_unlock(&s->lock);
    return ENOENT;
  }
  // Materialize usernames (caller frees)
  size_t rcnt = (m->acl.readers_len ? m->acl.readers_len : 1);
  size_t wcnt = (m->acl.writers_len ? m->acl.writers_len : 1);
  char **r = (char**)calloc(rcnt, sizeof(char*));
  char **w = (char**)calloc(wcnt, sizeof(char*));
  size_t ri = 0;
  size_t wi = 0;
  for (size_t i = 0; i < m->acl.readers_len; ++i) {
    if (m->acl.readers[i]) {
      user_get_name(m->acl.readers[i], &r[ri++]);
    }
  }
  for (size_t i = 0; i < m->acl.writers_len; ++i) {
    if (m->acl.writers[i]) {
      user_get_name(m->acl.writers[i], &w[wi++]);
    }
  }
  pthread_rwlock_unlock(&s->lock);
  *readers = r;
  *writers = w;
  *nr = ri;
  *nw = wi;
  return 0;
}

int acl_is_owner(uint64_t file_id, uint64_t uid, bool *yes) {
  if (!yes) {
    return EINVAL;
  }
  *yes = false;
  uint32_t sh = shard_for_u64(file_id);
  catalog_shard_t *s = &g_catalog.shard[sh];
  pthread_rwlock_rdlock(&s->lock);
  file_meta_t *m = NULL;
  bool ok = map_get_u64_ptr(s->id_keys, (void**)s->id_vals, s->id_cap, s->id_len, file_id, (void**)&m);
  if (ok) {
    *yes = (m->acl.owner_uid == uid);
  }
  pthread_rwlock_unlock(&s->lock);
  return ok ? 0 : ENOENT;
}

int acl_check_access(uint64_t file_id, uint64_t uid, bool for_write, bool *yes) {
  if (!yes) {
    return EINVAL;
  }
  *yes = false;
  uint32_t sh = shard_for_u64(file_id);
  catalog_shard_t *s = &g_catalog.shard[sh];
  pthread_rwlock_rdlock(&s->lock);
  file_meta_t *m = NULL;
  bool ok = map_get_u64_ptr(s->id_keys, (void**)s->id_vals, s->id_cap, s->id_len, file_id, (void**)&m);
  if (ok) {
    if (m->acl.owner_uid == uid) {
      *yes = true;
    } else if (!for_write && set_has_u64(m->acl.readers, m->acl.readers_cap, m->acl.readers_len, uid)) {
      *yes = true;
    } else if (for_write && set_has_u64(m->acl.writers, m->acl.writers_cap, m->acl.writers_len, uid)) {
      *yes = true;
    }
  }
  pthread_rwlock_unlock(&s->lock);
  return ok ? 0 : ENOENT;
}
```

Other helpers referenced by flows:

```c
int catalog_view(uint64_t requester_uid, uint32_t view_flags, FileSummary **arr, size_t *n) {
  if (!arr || !n) {
    return EINVAL;
  }
  *arr = NULL;
  *n = 0;

  // Simple O(N) scan across shards; optimize later if needed.
  size_t cap = 1024;
  size_t len = 0;
  FileSummary *out = (FileSummary*)malloc(cap * sizeof(FileSummary));
  for (uint32_t i = 0; i < NS_SHARDS; ++i) {
    catalog_shard_t *s = &g_catalog.shard[i];
    pthread_rwlock_rdlock(&s->lock);
    for (size_t j = 0; j < s->id_len; ++j) {
      file_meta_t *m = s->id_vals[j];
      if (!m) {
        continue;
      }
      bool allowed = false;
      acl_check_access(m->file_id, requester_uid, false, &allowed);
      if (!allowed && !(view_flags & 0x1)) {
        continue; // VIEW_ALL if requested
      }
      if (len == cap) {
        cap *= 2;
        out = (FileSummary*)realloc(out, cap * sizeof(FileSummary));
      }
      out[len++] = m->summary; // shallow is fine for LLD
    }
    pthread_rwlock_unlock(&s->lock);
  }
  *arr = out;
  *n = len;
  return 0;
}

int catalog_apply_file_update(uint64_t server_id, const FileSummary *summary) {
  if (!summary) {
    return EINVAL;
  }
  uint32_t sh = shard_for_u64(summary->file_id);
  catalog_shard_t *s = &g_catalog.shard[sh];
  pthread_rwlock_wrlock(&s->lock);
  file_meta_t *m = NULL;
  if (!map_get_u64_ptr(s->id_keys, (void**)s->id_vals, s->id_cap, s->id_len, summary->file_id, (void**)&m)) {
    pthread_rwlock_unlock(&s->lock);
    return ENOENT;
  }
  m->summary = *summary;
  m->summary.updated_unix = time(NULL);
  pthread_rwlock_unlock(&s->lock);
  return 0;
}
```

### 2.3 Placement

```c
static int _update_reverse_indices_locked(placement_shard_t *ps, uint64_t file_id, const placement_entry_t *oldp, const placement_entry_t *newp);

int placement_select_plan(uint64_t file_id, uint32_t desired_replicas, PlacementPlan *plan) {
  if (!plan) {
    return EINVAL;
  }
  memset(plan, 0, sizeof(*plan));
  // Choose least-busy healthy SS as primary; next least-busy for replicas
  typedef struct cand {
    uint64_t id;
    uint64_t busy;
    uint64_t free_bytes;
  } cand_t;
  cand_t *cands = NULL;
  size_t n = 0;
  size_t cap = 0;
  int64_t nowu = time(NULL);
  for (uint32_t i = 0; i < NS_SHARDS; ++i) {
    ss_shard_t *ss = &g_ss.shard[i];
    pthread_rwlock_rdlock(&ss->lock);
    for (size_t j = 0; j < ss->id_len; ++j) {
      ss_info_t *info = ss->id_vals[j];
      if (!info) {
        continue;
      }
      int64_t timeout = __atomic_load_n(&g_ss.heartbeat_timeout_secs, __ATOMIC_RELAXED);
      if (nowu - info->last_seen_unix > timeout) {
        continue;
      }
      if (n == cap) {
        cap = cap ? cap * 2 : 64;
        cands = realloc(cands, cap * sizeof(cand_t));
      }
      cands[n++] = (cand_t){ info->server_id, info->busy, info->free_bytes };
    }
    pthread_rwlock_unlock(&ss->lock);
  }
  if (n == 0) {
    free(cands);
    return ENOENT;
  }
  // sort by busy asc, free_bytes desc (sketch comparator)
  // qsort(cands, n, sizeof(cand_t), cand_cmp);
  plan->primary = cands[0].id;
  uint32_t r = 0;
  uint32_t maxr = desired_replicas < NS_MAX_REPLICAS ? desired_replicas : NS_MAX_REPLICAS;
  for (size_t i = 1; i < n && r < maxr; i++) {
    plan->replicas[r++] = cands[i].id;
  }
  plan->n_replicas = r;
  free(cands);
  return 0;
}

int placement_bind_plan(uint64_t file_id, const PlacementPlan *plan) {
  if (!plan) {
    return EINVAL;
  }
  uint32_t sh = shard_for_u64(file_id);
  placement_shard_t *ps = &g_place.shard[sh];
  pthread_rwlock_wrlock(&ps->lock);
  placement_entry_t oldp = (placement_entry_t){0};
  bool existed = map_get_u64_obj(ps->file_keys,
                                 ps->file_vals,
                                 ps->file_cap,
                                 ps->file_len,
                                 file_id,
                                 &oldp);

  placement_entry_t newp = (placement_entry_t){0};
  newp.primary = plan->primary;
  newp.n_replicas = plan->n_replicas;
  for (uint32_t i = 0; i < plan->n_replicas; i++) {
    newp.replicas[i] = plan->replicas[i];
    newp.need_sync[i] = 0;
  }
  map_put_u64_obj(&ps->file_keys, &ps->file_vals, &ps->file_cap, &ps->file_len, file_id, &newp);
  _update_reverse_indices_locked(ps, file_id, existed ? &oldp : NULL, &newp);
  pthread_rwlock_unlock(&ps->lock);
  return 0;
}

int placement_get_plan(uint64_t file_id, PlacementPlan *plan) {
  if (!plan) {
    return EINVAL;
  }
  memset(plan, 0, sizeof(*plan));
  uint32_t sh = shard_for_u64(file_id);
  placement_shard_t *ps = &g_place.shard[sh];
  pthread_rwlock_rdlock(&ps->lock);
  placement_entry_t p = (placement_entry_t){0};
  bool ok = map_get_u64_obj(ps->file_keys,
                            ps->file_vals,
                            ps->file_cap,
                            ps->file_len,
                            file_id,
                            &p);
  if (ok) {
    plan->primary = p.primary;
    plan->n_replicas = p.n_replicas;
    for (uint32_t i = 0; i < p.n_replicas; i++) {
      plan->replicas[i] = p.replicas[i];
    }
  }
  pthread_rwlock_unlock(&ps->lock);
  return ok ? 0 : ENOENT;
}

int placement_add_replica(uint64_t file_id, uint64_t server_id) {
  uint32_t sh = shard_for_u64(file_id);
  placement_shard_t *ps = &g_place.shard[sh];
  pthread_rwlock_wrlock(&ps->lock);
  placement_entry_t p = (placement_entry_t){0};
  if (!map_get_u64_obj(ps->file_keys, ps->file_vals, ps->file_cap, ps->file_len, file_id, &p)) {
    pthread_rwlock_unlock(&ps->lock);
    return ENOENT;
  }
  for (uint32_t i = 0; i < p.n_replicas; i++) {
    if (p.replicas[i] == server_id) {
      pthread_rwlock_unlock(&ps->lock);
      return 0;
    }
  }
  if (p.n_replicas >= NS_MAX_REPLICAS) {
    pthread_rwlock_unlock(&ps->lock);
    return ENOSPC;
  }
  p.replicas[p.n_replicas] = server_id;
  p.need_sync[p.n_replicas] = 1;
  p.n_replicas++;
  map_put_u64_obj(&ps->file_keys, &ps->file_vals, &ps->file_cap, &ps->file_len, file_id, &p);
  _update_reverse_indices_locked(ps, file_id, NULL, &p);
  pthread_rwlock_unlock(&ps->lock);
  return 0;
}

int placement_remove_replica(uint64_t file_id, uint64_t server_id) {
  uint32_t sh = shard_for_u64(file_id);
  placement_shard_t *ps = &g_place.shard[sh];
  pthread_rwlock_wrlock(&ps->lock);
  placement_entry_t p = (placement_entry_t){0};
  if (!map_get_u64_obj(ps->file_keys, ps->file_vals, ps->file_cap, ps->file_len, file_id, &p)) {
    pthread_rwlock_unlock(&ps->lock);
    return ENOENT;
  }
  uint32_t w = 0;
  for (uint32_t i = 0; i < p.n_replicas; i++) {
    if (p.replicas[i] != server_id) {
      p.replicas[w] = p.replicas[i];
      p.need_sync[w] = p.need_sync[i];
      w++;
    }
  }
  p.n_replicas = w;
  map_put_u64_obj(&ps->file_keys, &ps->file_vals, &ps->file_cap, &ps->file_len, file_id, &p);
  _update_reverse_indices_locked(ps, file_id, NULL, &p);
  pthread_rwlock_unlock(&ps->lock);
  return 0;
}

int placement_set_primary(uint64_t file_id, uint64_t new_primary) {
  uint32_t sh = shard_for_u64(file_id);
  placement_shard_t *ps = &g_place.shard[sh];
  pthread_rwlock_wrlock(&ps->lock);
  placement_entry_t p = (placement_entry_t){0};
  if (!map_get_u64_obj(ps->file_keys, ps->file_vals, ps->file_cap, ps->file_len, file_id, &p)) {
    pthread_rwlock_unlock(&ps->lock);
    return ENOENT;
  }
  uint64_t old_primary = p.primary;
  p.primary = new_primary;
  map_put_u64_obj(&ps->file_keys, &ps->file_vals, &ps->file_cap, &ps->file_len, file_id, &p);
  _update_reverse_indices_locked(ps, file_id, NULL, &p);
  (void)old_primary;
  pthread_rwlock_unlock(&ps->lock);
  return 0;
}

int placement_mark_need_sync(uint64_t file_id, uint64_t server_id, bool need) {
  uint32_t sh = shard_for_u64(file_id);
  placement_shard_t *ps = &g_place.shard[sh];
  pthread_rwlock_wrlock(&ps->lock);
  placement_entry_t p = (placement_entry_t){0};
  if (!map_get_u64_obj(ps->file_keys, ps->file_vals, ps->file_cap, ps->file_len, file_id, &p)) {
    pthread_rwlock_unlock(&ps->lock);
    return ENOENT;
  }
  for (uint32_t i = 0; i < p.n_replicas; i++) {
    if (p.replicas[i] == server_id) {
      p.need_sync[i] = need ? 1 : 0;
      break;
    }
  }
  map_put_u64_obj(&ps->file_keys, &ps->file_vals, &ps->file_cap, &ps->file_len, file_id, &p);
  pthread_rwlock_unlock(&ps->lock);
  return 0;
}

int placement_need_sync(uint64_t file_id, uint64_t server_id, bool *need) {
  if (!need) {
    return EINVAL;
  }
  *need = false;
  uint32_t sh = shard_for_u64(file_id);
  placement_shard_t *ps = &g_place.shard[sh];
  pthread_rwlock_rdlock(&ps->lock);
  placement_entry_t p = (placement_entry_t){0};
  bool ok = map_get_u64_obj(ps->file_keys, ps->file_vals, ps->file_cap, ps->file_len, file_id, &p);
  if (ok) {
    for (uint32_t i = 0; i < p.n_replicas; i++) {
      if (p.replicas[i] == server_id) {
        *need = (p.need_sync[i] != 0);
        break;
      }
    }
  }
  pthread_rwlock_unlock(&ps->lock);
  return ok ? 0 : ENOENT;
}

// Reverse index maintenance (primary and replica sets). Caller holds ps->lock (WR).
static u64set_t* _get_or_create_set_locked(u64map_t *idx, uint64_t server_id) {
  u64set_t *set=NULL;
    if (!map_get_u64_ptr(idx->keys, (void**)idx->vals, idx->cap, idx->len, server_id, (void**)&set)) {
      // allocate new set
      set = (u64set_t*)calloc(1, sizeof(u64set_t));
      set->cap  = 64;
      set->len  = 0;
      set->keys = (uint64_t*)calloc(set->cap, sizeof(uint64_t));
    map_put_u64_ptr(&idx->keys, &idx->vals, &idx->cap, &idx->len, server_id, set);
  }
  return set;
}

static int _update_reverse_indices_locked(placement_shard_t *ps, uint64_t file_id, const placement_entry_t *oldp, const placement_entry_t *newp) {

  // Remove from old primary/replica sets if oldp exists
  if (oldp) {
    if (oldp->primary) {
      u64set_t *set = NULL;
      if (map_get_u64_ptr(ps->primary_index.keys,
                          (void**)ps->primary_index.vals,
                          ps->primary_index.cap,
                          ps->primary_index.len,
                          oldp->primary,
                          (void**)&set) && set) {
        set_del_u64(set->keys, set->cap, set->len, file_id);
      }
    }
    for (uint32_t i = 0; i < oldp->n_replicas; i++) {
      uint64_t s = oldp->replicas[i];
      if (!s) {
        continue;
      }
      u64set_t *set = NULL;
      if (map_get_u64_ptr(ps->replica_index.keys,
                          (void**)ps->replica_index.vals,
                          ps->replica_index.cap,
                          ps->replica_index.len,
                          s,
                          (void**)&set) && set) {
        set_del_u64(set->keys, set->cap, set->len, file_id);
      }
    }
  }

  // Add to new primary/replica sets
  if (newp) {
    if (newp->primary) {
      u64set_t *set = _get_or_create_set_locked(&ps->primary_index, newp->primary);
      set_add_u64(&set->keys, &set->cap, &set->len, file_id);
    }
    for (uint32_t i = 0; i < newp->n_replicas; i++) {
      uint64_t s = newp->replicas[i];
      if (!s) {
        continue;
      }
      u64set_t *set = _get_or_create_set_locked(&ps->replica_index, s);
      set_add_u64(&set->keys, &set->cap, &set->len, file_id);
    }
  }
  return 0;
}

int placement_index_files_by_primary(uint64_t server_id, uint64_t **file_ids, size_t *n) {
  if (!file_ids || !n) {
    return EINVAL;
  }
  *file_ids = NULL;
  *n = 0;

  size_t cap = 256;
  size_t len = 0;
  uint64_t *out = (uint64_t*)malloc(cap * sizeof(uint64_t));
  for (uint32_t i = 0; i < NS_SHARDS; ++i) {
    placement_shard_t *ps = &g_place.shard[i];
    pthread_rwlock_rdlock(&ps->lock);
    u64set_t *set = NULL;
    bool ok = map_get_u64_ptr(ps->primary_index.keys,
                              (void**)ps->primary_index.vals,
                              ps->primary_index.cap,
                              ps->primary_index.len,
                              server_id,
                              (void**)&set);
    if (ok && set) {
      for (size_t j = 0; j < set->cap; ++j) {
        uint64_t fid = set->keys[j];
        if (!fid) {
          continue;
        }
        if (len == cap) {
          cap *= 2;
          out = (uint64_t*)realloc(out, cap * sizeof(uint64_t));
        }
        out[len++] = fid;
      }
    }
    pthread_rwlock_unlock(&ps->lock);
  }
  *file_ids = out;
  *n = len;
  return 0;
}

int placement_index_files_by_replica(uint64_t server_id, uint64_t **file_ids, size_t *n) {
  if (!file_ids || !n) {
    return EINVAL;
  }
  *file_ids = NULL;
  *n = 0;

  size_t cap = 256;
  size_t len = 0;
  uint64_t *out = (uint64_t*)malloc(cap * sizeof(uint64_t));
  for (uint32_t i = 0; i < NS_SHARDS; ++i) {
    placement_shard_t *ps = &g_place.shard[i];
    pthread_rwlock_rdlock(&ps->lock);
    u64set_t *set = NULL;
    bool ok = map_get_u64_ptr(ps->replica_index.keys,
                              (void**)ps->replica_index.vals,
                              ps->replica_index.cap,
                              ps->replica_index.len,
                              server_id,
                              (void**)&set);
    if (ok && set) {
      for (size_t j = 0; j < set->cap; ++j) {
        uint64_t fid = set->keys[j];
        if (!fid) {
          continue;
        }
        if (len == cap) {
          cap *= 2;
          out = (uint64_t*)realloc(out, cap * sizeof(uint64_t));
        }
        out[len++] = fid;
      }
    }
    pthread_rwlock_unlock(&ps->lock);
  }
  *file_ids = out;
  *n = len;
  return 0;
}

int placement_expected_for_server(uint64_t server_id, uint64_t **file_ids, size_t *n) {
  // Union of primary and replica sets
  uint64_t *a = NULL;
  uint64_t *b = NULL;
  size_t na = 0;
  size_t nb = 0;
  int ra = placement_index_files_by_primary(server_id, &a, &na);
  int rb = placement_index_files_by_replica(server_id, &b, &nb);
  if (ra != 0 && rb != 0) {
    return ra ? ra : rb;
  }
  size_t cap = na + nb;
  size_t len = 0;
  uint64_t *out = (uint64_t*)malloc((cap ? cap : 1) * sizeof(uint64_t));
  for (size_t i = 0; i < na; ++i) {
    out[len++] = a[i];
  }
  for (size_t i = 0; i < nb; ++i) {
    out[len++] = b[i];
  }
  free(a);
  free(b);
  *file_ids = out;
  *n = len;
  return 0;
}

int placement_role_of_server(uint64_t file_id, uint64_t server_id, int *role) {
  if (!role) {
    return EINVAL;
  }
  *role = 0;
  uint32_t sh = shard_for_u64(file_id);
  placement_shard_t *ps = &g_place.shard[sh];
  pthread_rwlock_rdlock(&ps->lock);
  placement_entry_t p = (placement_entry_t){0};
  bool ok = map_get_u64_obj(ps->file_keys, ps->file_vals, ps->file_cap, ps->file_len, file_id, &p);
  if (ok) {
    if (p.primary == server_id) {
      *role = 1;
    } else {
      for (uint32_t i = 0; i < p.n_replicas; i++) {
        if (p.replicas[i] == server_id) {
          *role = 2;
          break;
        }
      }
    }
  }
  pthread_rwlock_unlock(&ps->lock);
  return ok ? 0 : ENOENT;
}

int catalog_file_exists(uint64_t file_id, bool *yes) {
  if (!yes) {
    return EINVAL;
  }
  *yes = false;
  uint32_t sh = shard_for_u64(file_id);
  catalog_shard_t *s = &g_catalog.shard[sh];
  pthread_rwlock_rdlock(&s->lock);
  file_meta_t *m = NULL;
  bool ok = map_get_u64_ptr(s->id_keys, (void**)s->id_vals, s->id_cap, s->id_len, file_id, (void**)&m);
  if (ok) {
    *yes = true;
  }
  pthread_rwlock_unlock(&s->lock);
  return 0;
}

int placement_replica_count(uint64_t file_id, uint32_t *count) {
  if (!count) {
    return EINVAL;
  }
  *count = 0;
  PlacementPlan p = (PlacementPlan){0};
  int rc = placement_get_plan(file_id, &p);
  if (rc != 0) {
    return rc;
  }
  *count = p.n_replicas;
  return 0;
}
```

### 2.4 SS registry and liveness

```c
int ss_registry_register(uint64_t requested_server_id,
                         const char *ss_client_addr,
                         uint32_t ss_client_port,
                         const char *ss_control_addr,
                         uint32_t ss_control_port,
                         const FileSummary *files,
                         size_t nfiles,
                         uint64_t *assigned_server_id) {
  if (!assigned_server_id) {
    return EINVAL;
  }
  *assigned_server_id = 0;
  uint64_t sid = requested_server_id;
  if (sid == 0) {
    // simple global counter shard
    sid =  __atomic_add_fetch(&g_ss.shard[0].next_server_id, 1, __ATOMIC_RELAXED);
  }
  uint32_t sh = shard_for_u64(sid);
  ss_shard_t *s = &g_ss.shard[sh];
  pthread_rwlock_wrlock(&s->lock);
  ss_info_t *info = NULL;
  bool exists = map_get_u64_ptr(s->id_keys, (void**)s->id_vals, s->id_cap, s->id_len, sid, (void**)&info);
  if (!exists) {
    info = (ss_info_t*)calloc(1, sizeof(ss_info_t));
    info->server_id = sid;
  }
  free(info->ss_client_addr);
  free(info->ss_control_addr);
  info->ss_client_addr = ss_client_addr ? strdup(ss_client_addr) : NULL;
  info->ss_client_port  = ss_client_port;
  info->ss_control_addr = ss_control_addr ? strdup(ss_control_addr) : NULL;
  info->ss_control_port = ss_control_port;
  info->last_seen_unix  = time(NULL);
  info->healthy         = 1; // mark healthy now; heartbeat keeps it updated
  map_put_u64_ptr(&s->id_keys, (void***)&s->id_vals, &s->id_cap, &s->id_len, sid, info);
  pthread_rwlock_unlock(&s->lock);
  *assigned_server_id = sid;
  (void)files;
  (void)nfiles; // reconciliation handled by higher-level logic
  return 0;
}

int ss_registry_update_heartbeat(uint64_t server_id,
                                 uint64_t free_bytes,
                                 uint64_t files,
                                 uint64_t busy,
                                 int64_t now_unix) {
  uint32_t sh = shard_for_u64(server_id);
  ss_shard_t *s = &g_ss.shard[sh];
  pthread_rwlock_wrlock(&s->lock);
  ss_info_t *info = NULL;
  if (!map_get_u64_ptr(s->id_keys, (void**)s->id_vals, s->id_cap, s->id_len, server_id, (void**)&info)) {
    pthread_rwlock_unlock(&s->lock);
    return ENOENT;
  }
  info->free_bytes     = free_bytes;
  info->files          = files;
  info->busy           = busy;
  info->last_seen_unix = now_unix;
  info->healthy        = 1;
  pthread_rwlock_unlock(&s->lock);
  return 0;
}

int ss_registry_mark_unavailable(uint64_t server_id) {
  uint32_t sh = shard_for_u64(server_id);
  ss_shard_t *s = &g_ss.shard[sh];
  pthread_rwlock_wrlock(&s->lock);
  ss_info_t *info = NULL;
  if (map_get_u64_ptr(s->id_keys, (void**)s->id_vals, s->id_cap, s->id_len, server_id, (void**)&info)) {
    info->healthy = 0;
  }
  pthread_rwlock_unlock(&s->lock);
  return 0;
}

int ss_registry_is_healthy(uint64_t server_id, bool *healthy) {
  if (!healthy) {
    return EINVAL;
  }
  *healthy = false;
  int64_t nowu = time(NULL);
  int64_t timeout = __atomic_load_n(&g_ss.heartbeat_timeout_secs, __ATOMIC_RELAXED);
  uint32_t sh = shard_for_u64(server_id);
  ss_shard_t *s = &g_ss.shard[sh];
  pthread_rwlock_rdlock(&s->lock);
  ss_info_t *info = NULL;
  bool ok = map_get_u64_ptr(s->id_keys, (void**)s->id_vals, s->id_cap, s->id_len, server_id, (void**)&info);
  if (ok) {
    *healthy = (info->healthy && (nowu - info->last_seen_unix) <= timeout);
  }
  pthread_rwlock_unlock(&s->lock);
  return ok ? 0 : ENOENT;
}
```

---

## 3) Helper APIs used by flows (selection, caching, tickets, protobuf)

### 3.1 Server selection and promotion

```c
int ns_select_read_server(uint64_t file_id, uint64_t *server_id_out) {
  if (!server_id_out) {
    return EINVAL;
  }
  *server_id_out = 0;
  PlacementPlan p = (PlacementPlan){0};
  int rc = placement_get_plan(file_id, &p);
  if (rc != 0) {
    return rc;
  }
  bool healthy = false;
  if (ss_registry_is_healthy(p.primary, &healthy) == 0 && healthy) {
    *server_id_out = p.primary;
    return 0;
  }
  for (uint32_t i = 0; i < p.n_replicas; i++) {
    if (ss_registry_is_healthy(p.replicas[i], &healthy) == 0 && healthy) {
      *server_id_out = p.replicas[i];
      return 0;
    }
  }
  return ENOENT;
}

int ns_promote_primary_if_needed(uint64_t file_id) {
  PlacementPlan p = (PlacementPlan){0};
  int rc = placement_get_plan(file_id, &p);
  if (rc != 0) {
    return rc;
  }
  bool healthy = false;
  if (ss_registry_is_healthy(p.primary, &healthy) == 0 && healthy) {
    // already healthy
    return 0;
  }
  // pick first healthy replica
  for (uint32_t i = 0; i < p.n_replicas; i++) {
    if (ss_registry_is_healthy(p.replicas[i], &healthy) == 0 && healthy) {
      placement_set_primary(file_id, p.replicas[i]);
      // old primary needs resync when it returns
      placement_mark_need_sync(file_id, p.primary, true);
      return 0;
    }
  }
  // none healthy
  return ENOENT;
}
```

### 3.2 Caches

```c
bool cache_lookup_file_id(const char *name, uint64_t *file_id) {
  if (!name || !file_id) {
    return false;
  }
  uint32_t sh = shard_for_str(name);
  namecache_shard_t *s = &g_namecache.shard[sh];
  pthread_rwlock_rdlock(&s->lock);
  uint64_t v = 0;
  bool ok = map_get_str_u64(s->keys, s->vals, s->cap, s->len, name, &v);
  pthread_rwlock_unlock(&s->lock);
  if (ok) {
    *file_id = v;
  }
  return ok;
}

void cache_put_file(const char *name, uint64_t file_id) {
  uint32_t sh = shard_for_str(name);
  namecache_shard_t *s = &g_namecache.shard[sh];
  pthread_rwlock_wrlock(&s->lock);
  map_put_str_u64(&s->keys, &s->vals, &s->cap, &s->len, strdup(name), file_id);
  pthread_rwlock_unlock(&s->lock);
}
void cache_invalidate_file(const char *name) {
  uint32_t sh = shard_for_str(name);
  namecache_shard_t *s = &g_namecache.shard[sh];
  pthread_rwlock_wrlock(&s->lock);
  map_del_str(&s->keys, &s->vals, &s->cap, &s->len, name);
  pthread_rwlock_unlock(&s->lock);
}

bool cache_lookup_servers(uint64_t file_id, PlacementPlan *plan) {
  if (!plan) {
    return false;
  }
  uint32_t sh = shard_for_u64(file_id);
  srvcache_shard_t *s = &g_srvcache.shard[sh];
  pthread_rwlock_rdlock(&s->lock);
  PlacementPlan p = (PlacementPlan){0};
  bool ok = map_get_u64_obj(s->keys, s->vals, s->cap, s->len, file_id, &p);
  pthread_rwlock_unlock(&s->lock);
  if (ok) {
    *plan = p;
  }
  return ok;
}

void cache_put_servers(uint64_t file_id, const PlacementPlan *plan) {
  if (!plan) {
    return;
  }
  uint32_t sh = shard_for_u64(file_id);
  srvcache_shard_t *s = &g_srvcache.shard[sh];
  pthread_rwlock_wrlock(&s->lock);
  map_put_u64_obj(&s->keys, &s->vals, &s->cap, &s->len, file_id, (PlacementPlan*)plan);
  pthread_rwlock_unlock(&s->lock);
}
```

### 3.3 Tickets (JWT minting stubs)

```c
static int jwt_mint(const char *op, uint64_t uid, uint64_t file_id, uint64_t server_id, const char *tag_opt, Ticket *out);

int ticket_issue_read(uint64_t uid, uint64_t file_id, uint64_t server_id, Ticket *t) { return jwt_mint("READ", uid, file_id, server_id, NULL, t); }
int ticket_issue_stream(uint64_t uid, uint64_t file_id, uint64_t server_id, Ticket *t) { return jwt_mint("STREAM", uid, file_id, server_id, NULL, t); }
int ticket_issue_write(uint64_t uid, uint64_t file_id, uint64_t server_id, uint32_t sentence, Ticket *t) {
  (void)sentence;
  return jwt_mint("WRITE", uid, file_id, server_id, NULL, t);
}
int ticket_issue_undo(uint64_t uid, uint64_t file_id, uint64_t server_id, Ticket *t) { return jwt_mint("UNDO", uid, file_id, server_id, NULL, t); }
int ticket_issue_checkpoint_create(uint64_t uid, uint64_t file_id, uint64_t server_id, const char *tag, Ticket *t) { return jwt_mint("CHECKPOINT_CREATE", uid, file_id, server_id, tag, t); }
int ticket_issue_checkpoint_view(uint64_t uid, uint64_t file_id, uint64_t server_id, const char *tag, Ticket *t) { return jwt_mint("CHECKPOINT_VIEW", uid, file_id, server_id, tag, t); }
int ticket_issue_checkpoint_revert(uint64_t uid, uint64_t file_id, uint64_t server_id, const char *tag, Ticket *t) { return jwt_mint("CHECKPOINT_REVERT", uid, file_id, server_id, tag, t); }
int ticket_issue_checkpoint_list(uint64_t uid, uint64_t file_id, uint64_t server_id, Ticket *t) { return jwt_mint("CHECKPOINT_LIST", uid, file_id, server_id, NULL, t); }
int ticket_issue_sync(uint64_t uid, uint64_t file_id, uint64_t primary_server_id, Ticket *t) { return jwt_mint("SYNC", uid, file_id, primary_server_id, NULL, t); }

static int jwt_mint(const char *op, uint64_t uid, uint64_t file_id, uint64_t server_id, const char *tag_opt, Ticket *out) {
  if (!out) {
    return EINVAL;
  }
  memset(out, 0, sizeof(*out));
  // In real impl: RS256 sign claims; here just stub values
  out->jwt         = strdup("stub.jwt.token");
  out->server_addr = strdup("127.0.0.1");
  out->server_port = 7200;
  out->file_id     = file_id;
  out->version     = 0;
  (void)op;
  (void)uid;
  (void)server_id;
  (void)tag_opt;
  return 0;
}
```

### 3.4 Protobuf builders (stubs)

```c
void build_ss_create_req(uint64_t file_id,
                         const char *filename,
                         const char *owner,
                         uint8_t **out,
                         uint32_t *out_len) {
  (void)file_id;
  (void)filename;
  (void)owner;
  *out = (uint8_t*)malloc(16);
  *out_len = 16;
  memset(*out, 0, 16);
}

void build_ss_delete_req(uint64_t file_id,
                         const char *filename,
                         uint8_t **out,
                         uint32_t *out_len) {
  (void)file_id;
  (void)filename;
  *out = (uint8_t*)malloc(8);
  *out_len = 8;
  memset(*out, 0, 8);
}

void build_ss_fetch_req(uint64_t server_id,
                        uint64_t file_id,
                        uint8_t **out,
                        uint32_t *out_len) {
  (void)server_id;
  (void)file_id;
  *out = (uint8_t*)malloc(8);
  *out_len = 8;
  memset(*out, 0, 8);
}

void serialize_ss_list_files_req(const void *req,
                                 uint8_t **out,
                                 uint32_t *len) {
  (void)req;
  *out = (uint8_t*)malloc(8);
  *len = 8;
  memset(*out, 0, 8);
}

void serialize_ss_sync_request(const void *req,
                               uint8_t **out,
                               uint32_t *len) {
  (void)req;
  *out = (uint8_t*)malloc(8);
  *len = 8;
  memset(*out, 0, 8);
}
```

### 3.5 Bridge pending calls

```c
void pending_calls_insert(uint64_t call_id, pending_call_t rec) {
  uint32_t sh = shard_for_u64(call_id);
  pending_shard_t *s = &g_pending.shard[sh];
  pthread_rwlock_wrlock(&s->lock);
  map_put_u64_obj(&s->id_keys, &s->vals, &s->cap, &s->len, call_id, &rec);
  pthread_rwlock_unlock(&s->lock);
}

pending_call_t* pending_calls_lookup(uint64_t call_id) {
  uint32_t sh = shard_for_u64(call_id);
  pending_shard_t *s = &g_pending.shard[sh];
  pthread_rwlock_rdlock(&s->lock);
  static __thread pending_call_t tmp;
  bool ok = map_get_u64_obj(s->id_keys, s->vals, s->cap, s->len, call_id, &tmp);
  pthread_rwlock_unlock(&s->lock);
  return ok ? &tmp : NULL;
}

void pending_calls_erase(uint64_t call_id) {
  uint32_t sh = shard_for_u64(call_id);
  pending_shard_t *s = &g_pending.shard[sh];
  pthread_rwlock_wrlock(&s->lock);
  map_del_u64(&s->id_keys, (void***)&s->vals, &s->cap, &s->len, call_id);
  pthread_rwlock_unlock(&s->lock);
}
```

---

## 4) Map/set helpers (open addressing outlines)

Industry norm in perf‑sensitive C servers without STL is open addressing with double hashing (or robin-hood). We use open addressing with double hashing plus sharding. Below are outlines.

```c
bool map_get_str_u64(char **keys, uint64_t *vals, size_t cap, size_t len, const char *k, uint64_t *out);
bool map_get_u64_str(uint64_t *keys, char **vals, size_t cap, size_t len, uint64_t k, char **out);
bool map_get_u64_ptr(uint64_t *keys, void **vals, size_t cap, size_t len, uint64_t k, void **out);
bool map_get_u64_obj(uint64_t *keys, void *vals, size_t cap, size_t len, uint64_t k, void *out_obj); // memcpy out

void map_put_str_u64(char ***keys, uint64_t **vals, size_t *cap, size_t *len, char *k_own, uint64_t v);
void map_put_u64_str(uint64_t **keys, char ***vals, size_t *cap, size_t *len, uint64_t k, char *v);
void map_put_u64_ptr(uint64_t **keys, void ***vals, size_t *cap, size_t *len, uint64_t k, void *v);
void map_put_u64_obj(uint64_t **keys, void *vals, size_t *cap, size_t *len, uint64_t k, const void *obj);

void map_del_str(char ***keys, uint64_t **vals, size_t *cap, size_t *len, const char *k);
void map_del_u64(uint64_t **keys, void ***vals, size_t *cap, size_t *len, uint64_t k);

bool set_has_u64(const uint64_t *keys, size_t cap, size_t len, uint64_t v);
void set_add_u64(uint64_t **keys, size_t *cap, size_t *len, uint64_t v);
void set_del_u64(uint64_t *keys, size_t cap, size_t len, uint64_t v);
```

Double hashing details:

```c
// Primary hash h1, secondary hash h2 (must be non-zero and relatively prime to table size)
static inline size_t h1_u64(uint64_t k, size_t cap) {
  return (size_t)(k * 11400714819323198485ull) & (cap - 1);
}

static inline size_t h2_u64(uint64_t k, size_t cap) {
  // Ensure odd step: (hash | 1); cap is power-of-two; step in [1..cap-1]
  size_t x = (size_t)((k ^ (k >> 33) ^ (k << 9)) | 1ull);
  size_t step = (x & (cap - 1));
  return step ? step : 1;
}
```

```c
bool map_get_u64_ptr(uint64_t *keys,
                     void **vals,
                     size_t cap,
                     size_t len,
                     uint64_t k,
                     void **out) {
  if (!keys || !vals || cap == 0) {
    return false;
  }
  (void)len;
  size_t i = h1_u64(k, cap);
  size_t step = h2_u64(k, cap);
  for (size_t probes = 0; probes < cap; ++probes) {
    uint64_t kk = keys[i];
    if (!kk) {
      return false; // empty slot ⇒ not found
    }
    if (kk == k) {
      *out = vals[i];
      return true;
    }
    i = (i + step) & (cap - 1);
  }
  return false;
}

void map_put_u64_ptr(uint64_t **keys,
                     void ***vals,
                     size_t *cap,
                     size_t *len,
                     uint64_t k,
                     void *v) {
  if ((*len + 1) * 10 >= (*cap * 7)) {
    map_rehash_u64(keys, vals, cap, len); // ~0.7 load factor
  }
  size_t i = h1_u64(k, *cap);
  size_t step = h2_u64(k, *cap);
  for (;;) {
    if (!(*keys)[i] || (*keys)[i] == k) {
      if (!(*keys)[i]) {
        ++(*len);
      }
      (*keys)[i] = k;
      (*vals)[i] = v;
      return;
    }
    i = (i + step) & (*cap - 1);
  }
}

void map_del_u64(uint64_t **keys,
                 void ***vals,
                 size_t *cap,
                 size_t *len,
                 uint64_t k) {
  size_t i = h1_u64(k, *cap);
  size_t step = h2_u64(k, *cap);
  for (size_t probes = 0; probes < *cap; ++probes) {
    if (!(*keys)[i]) {
      return; // not found
    }
    if ((*keys)[i] == k) {
      (*keys)[i] = 0;
      (*vals)[i] = NULL;
      --(*len);
      // Optional: re-insert following cluster to avoid break in probe chains
      return;
    }
    i = (i + step) & (*cap - 1);
  }
}
```

Rehashing: allocate new arrays with 2x capacity (power-of-two), reinsert by map_put_* using double hashing.

Set helpers (double hashing):

```c
static inline size_t h1_u64_set(uint64_t v, size_t cap) { return h1_u64(v, cap); }
static inline size_t h2_u64_set(uint64_t v, size_t cap) { return h2_u64(v, cap); }

bool set_has_u64(const uint64_t *keys, size_t cap, size_t len, uint64_t v) {
  if (!keys || cap == 0) {
    return false;
  }
  (void)len;
  size_t i = h1_u64_set(v, cap);
  size_t step = h2_u64_set(v, cap);
  for (size_t probes = 0; probes < cap; ++probes) {
    uint64_t k = keys[i];
    if (!k) {
      return false;
    }
    if (k == v) {
      return true;
    }
    i = (i + step) & (cap - 1);
  }
  return false;
}

void set_add_u64(uint64_t **keys, size_t *cap, size_t *len, uint64_t v) {
  if ((*len + 1) * 10 >= (*cap * 7)) {
    // grow at ~0.7 LF
    size_t ncap = (*cap ? *cap * 2 : 64);
    uint64_t *nkeys = (uint64_t*)calloc(ncap, sizeof(uint64_t));
    for (size_t i = 0; i < *cap; ++i) {
      uint64_t k = (*keys)[i];
      if (!k) {
        continue;
      }
      size_t j = h1_u64_set(k, ncap);
      size_t step = h2_u64_set(k, ncap);
      while (nkeys[j]) {
        j = (j + step) & (ncap - 1);
      }
      nkeys[j] = k;
    }
    free(*keys);
    *keys = nkeys;
    *cap = ncap;
  }
  size_t i = h1_u64_set(v, *cap);
  size_t step = h2_u64_set(v, *cap);
  for (;;) {
    if (!(*keys)[i] || (*keys)[i] == v) {
      if (!(*keys)[i]) {
        ++(*len);
      }
      (*keys)[i] = v;
      return;
    }
    i = (i + step) & (*cap - 1);
  }
}

void set_del_u64(uint64_t *keys, size_t cap, size_t len, uint64_t v) {
  (void)len;
  if (!keys || cap == 0) {
    return;
  }
  size_t i = h1_u64_set(v, cap);
  size_t step = h2_u64_set(v, cap);
  for (size_t probes = 0; probes < cap; ++probes) {
    if (!keys[i]) {
      return;
    }
    if (keys[i] == v) {
      keys[i] = 0;
      return;
    }
    i = (i + step) & (cap - 1);
  }
}
```

---

## 6) JWT Tokens — Creation (NS) and Verification (SS)

Per HLD §3.2, NS issues short-lived JWTs (≤60s) for data-plane and replication. We use RS256 (RSA SHA-256) with NS-held private key; SS validates with NS public key.

Claims (payload):
- iss: NS identifier (string)
- uid: user_id (uint64)
- aud: "SS:<server_id>" (string)
- jti: UUIDv4 (string)
- iat: issued-at (unix seconds)
- exp: expiry (≤ iat+60)
- op: READ | WRITE | STREAM | UNDO | CHECKPOINT_* | SYNC
- file_id: uint64 (authoritative id)
- permissions: "R" or "RW" as applicable
- Optional: version, nonce, tag (for checkpoints)

Creation outline (NS):
```c
// Header: {"alg":"RS256","typ":"JWT"}
// Payload: claims above
// token = base64url(header) + "." + base64url(payload) + "." + base64url(RS256_sign(...))

int jwt_mint_rs256(const jwt_claims_t *c, const rsa_priv_t *priv, char **out_jwt) {
  char *hdr_b64 = b64url_encode("{\"alg\":\"RS256\",\"typ\":\"JWT\"}");
  char *pl_b64  = b64url_encode(serialize_claims_json(c));
  char *to_sign = str_join(hdr_b64, ".", pl_b64);
  uint8_t sig[256];
  size_t siglen = 0;
  rs256_sign(priv, (uint8_t*)to_sign, strlen(to_sign), sig, &siglen);
  char *sig_b64 = b64url_encode_bytes(sig, siglen);
  *out_jwt = str_join3(hdr_b64, ".", pl_b64, ".", sig_b64);
  free(hdr_b64);
  free(pl_b64);
  free(sig_b64);
  free(to_sign);
  return 0;
}
```

Verification outline (SS):
- Parse token into header.payload.signature; base64url-decode.
- Verify header alg==RS256, typ==JWT.
- Recompute RS256 signature over "header.payload" with NS public key; compare to signature.
- Check `exp >= now()` and `exp - iat <= 60`.
- Check `aud == "SS:<this_server_id>"`.
- Check `op` matches the endpoint (READ vs WRITE vs SYNC, etc.).
- Check `file_id` present and consistent.
- Optional: reject replay via jti cache while token is valid.
- On failure, return UNAUTHORIZED/FORBIDDEN per HLD; on success, proceed.

Key management:
- NS stores RSA private key securely (file permission 600 or HSM).
- SS fetches or is provisioned NS public key; rotate via control channel or config reload without downtime.


---

## 5) Why this design (industry practices)

- Sharded hash maps + RW locks strike a balance between simplicity and throughput; this is a common pattern in high‑performance C services.
- Reverse indices for placement provide O(1) average lookups for “files on server” queries used during promotions and reconcile.
- Simple caches defer eviction policy to future iterations; in early deployments, the working set is small, and correctness matters more than a complex LRU.
- JWT/tickets and protobuf builders are layered on top as stubs to keep this LLD focused on storage/metadata concerns but providing concrete call sites for flows.

---

This file defines concrete structures and implementations that the flows in ns_lld/features_and_flows.md rely upon. If you want, we can split modules into separate C files (users.c, catalog.c, placement.c, ss_registry.c) and wire them to unit tests.
