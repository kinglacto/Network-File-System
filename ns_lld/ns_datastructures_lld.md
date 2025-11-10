# Name Server Data Structures LLD — Hash Maps, Sets, and Sharded Concurrency

Scope: This document defines the shared data structures used across the NS. It specifies industry‑standard designs (double‑hash open addressing; sharded concurrency), the exact types we need (e.g., `str→u64`, `u64→User*`, `u64→obj`), their APIs, and clear usage notes explaining why and where each is used. Control‑flow APIs will be built on top of these DS in a later step.

Design goals
- High throughput, low latency (O(1) amortized) for lookups/inserts/deletes.
- Scalable under concurrency: sharded maps with per‑shard RW locks.
- Predictable memory layout and cache friendliness.
- Clear, minimal interfaces with explicit ownership and error handling.

---

## 0) Where Each DS Is Used and Why

- `str → u64` (String→Id Map)
  - Used in Users (username→user_id) and Catalog (filename→file_id).
  - Why: fast name resolution; names are global and unique.

- `u64 → char*` (Id→Name Map)
  - Used in Users (user_id→username) for display and ACL listings.
  - Why: materialize usernames from stored ids efficiently.

- `u64 → void*` (Id→Pointer Map)
  - Used in Catalog (file_id→file_meta*), SS registry (server_id→ss_info*).
  - Why: fast indirection to mutable metadata stored as heap structs.

- `u64 → Obj` (Id→By‑Value Object Map)
  - Used in Placement (file_id→placement_entry), Pending Calls (call_id→pending_call).
  - Why: keeps small, fixed‑size structs inline for cache‑friendly access.

- `u64 Set` (Hash Set of 64‑bit ids)
  - Used in ACLs (readers/writers sets), Placement reverse indices (server_id→{file_ids}).
  - Why: O(1) contains/insert/erase; compact; easy to iterate.

- Sharded wrappers of all above
  - Used everywhere; sharding by key distributes load and minimizes lock contention.
  - Why: scale on multi‑core systems and large connection counts.

---

## 1) Concurrency Model (Sharded RW‑Lock)

We use “sharded maps”: an array of N shards (power‑of‑two), each with its own RW lock and storage. The shard index is computed from the key’s hash. Reads take the shard’s read lock; writes take the shard’s write lock. This is a common, production‑grade pattern in C/C++ servers.

Recommended shard count
- Default: 1024.
- Production: runtime configurable; typical sizing `shards = clamp(next_pow2(cpus * 32), 1024, 16384)`.

---

## 2) Hashing and Probing (Industry Standard)

- Scheme: Open addressing with double hashing.
- Table capacity: power‑of‑two; grow when load factor ≥ ~0.7.
- Primary hash `h1`:
  - For `u64` keys: multiplicative hashing (64‑bit mix).
  - For `str` keys: FNV‑1a 64‑bit, then reduce.
- Secondary hash `h2`:
  - Ensure an odd step in `[1..cap-1]` so the probe visits the entire table.

Benefits of double hashing
- Better probe distribution than linear probing; avoids primary clustering.
- Simpler than cuckoo under mixed workloads; excellent real‑world performance.

---

## 3) Base Primitives — Headers and Types

```c
#ifndef NS_DS_H
#define NS_DS_H

#include <stdint.h>
#include <stddef.h>
#include <stdbool.h>

/* Shard count: power-of-two, runtime-configurable in real builds. */
#ifndef NS_SHARDS
#define NS_SHARDS 1024u
#endif

/* Hash helpers */
static inline uint64_t fnv1a64(const void *buf, size_t len) {
  const uint8_t *p = (const uint8_t*)buf;
  uint64_t h = 1469598103934665603ull;
  while (len--) {
    h ^= *p++;
    h *= 1099511628211ull;
  }
  return h;
}

static inline size_t h1_u64(uint64_t k, size_t cap) {
  return (size_t)(k * 11400714819323198485ull) & (cap - 1);
}

static inline size_t h2_u64(uint64_t k, size_t cap) {
  size_t x = (size_t)((k ^ (k >> 33) ^ (k << 9)) | 1ull);
  size_t step = (x & (cap - 1));
  return step ? step : 1;
}

static inline size_t h1_str(const char *s, size_t cap) {
  return (size_t)(fnv1a64(s, s ? (size_t)strlen(s) : 0) & (cap - 1));
}

static inline size_t h2_str(const char *s, size_t cap) {
  uint64_t h = fnv1a64(s, s ? (size_t)strlen(s) : 0);
  size_t step = (size_t)((h ^ (h >> 31)) | 1ull) & (cap - 1);
  return step ? step : 1;
}

/* Common container return codes */
enum {
  DS_OK = 0,
  DS_ENOENT = 2,
  DS_ENOMEM = 12,
  DS_EINVAL = 22
};

#endif /* NS_DS_H */
```

Explanation
- `fnv1a64`: well‑known 64‑bit FNV‑1a hash for strings.
- `h1_u64/h2_u64` and `h1_str/h2_str`: double‑hash family for u64/str keys; `h2` ensures an odd step.
- Error codes mirror familiar errno values (OK/NOENT/NOMEM/EINVAL) for clarity.

---

## 4) Hash Set (u64)

Purpose
- ACL membership (readers/writers).
- Placement reverse indices: server_id → { file_id }.

API
```c
typedef struct u64set {
  uint64_t *keys;   /* 0 = empty slot */
  size_t    cap;    /* power-of-two */
  size_t    len;    /* number of elements */
} u64set_t;

int  u64set_init(u64set_t *s, size_t initial_cap);
void u64set_free(u64set_t *s);
bool u64set_has(const u64set_t *s, uint64_t v);
int  u64set_add(u64set_t *s, uint64_t v);
int  u64set_del(u64set_t *s, uint64_t v);
```

Code (skeleton)
```c
int u64set_init(u64set_t *s, size_t initial_cap) {
  if (!s) return DS_EINVAL;
  size_t cap = 64; /* default */
  while (cap < initial_cap) cap <<= 1;
  s->keys = (uint64_t*)calloc(cap, sizeof(uint64_t));
  if (!s->keys) return DS_ENOMEM;
  s->cap = cap;
  s->len = 0;
  return DS_OK;
}

bool u64set_has(const u64set_t *s, uint64_t v) {
  if (!s || !s->keys || s->cap == 0) return false;
  size_t i = h1_u64(v, s->cap), step = h2_u64(v, s->cap);
  for (size_t probes = 0; probes < s->cap; ++probes) {
    uint64_t k = s->keys[i];
    if (k == 0) return false;
    if (k == v) return true;
    i = (i + step) & (s->cap - 1);
  }
  return false;
}
```

Explanation
- Open addressing with double hashing. `0` means “empty”. We resize at ~0.7 load factor in `u64set_add` (not shown in full here for brevity).

---

## 5) Hash Maps

We expose three specialized families built on the same probing strategy.

### 5.1 u64 → void* (Id→Pointer Map)

Use cases
- `file_id → file_meta*`, `server_id → ss_info*` (mutable heap structs).

API
```c
typedef struct map_u64_ptr {
  uint64_t *keys;  /* 0 = empty */
  void    **vals;  /* parallel array */
  size_t    cap;
  size_t    len;
} map_u64_ptr_t;

int   map_u64_ptr_init(map_u64_ptr_t *m, size_t initial_cap);
void  map_u64_ptr_free(map_u64_ptr_t *m);
bool  map_u64_ptr_get(const map_u64_ptr_t *m, uint64_t k, void **out);
int   map_u64_ptr_put(map_u64_ptr_t *m, uint64_t k, void *v);
int   map_u64_ptr_del(map_u64_ptr_t *m, uint64_t k);
```

Explanation
- Keeps parallel arrays for keys/values; grows by doubling.
- `get/put/del` are O(1) amortized via double hashing; `del` clears the slot (re‑insertion policy or tombstones can be applied depending on implementation preference).

### 5.2 u64 → Obj (Id→By‑Value Object)

Use cases
- `file_id → placement_entry` (compact placement structure),
- `call_id → pending_call` (small fixed‑size dispatcher record).

API
```c
typedef struct map_u64_obj {
  uint64_t *keys;   /* 0 = empty */
  void     *vals;   /* contiguous array of Obj (opaque here) */
  size_t    obj_sz; /* size of one object */
  size_t    cap;
  size_t    len;
} map_u64_obj_t;

int  map_u64_obj_init(map_u64_obj_t *m, size_t obj_sz, size_t initial_cap);
void map_u64_obj_free(map_u64_obj_t *m);
bool map_u64_obj_get(const map_u64_obj_t *m, uint64_t k, void *out_obj);
int  map_u64_obj_put(map_u64_obj_t *m, uint64_t k, const void *obj);
int  map_u64_obj_del(map_u64_obj_t *m, uint64_t k);
```

Explanation
- Same probing strategy; values are stored inline in a byte array. `get` copies out the object (call sites typically keep small structs).

### 5.3 str → u64 (String→Id Map)

Use cases
- `username → user_id`, `filename → file_id`.

API
```c
typedef struct map_str_u64 {
  char    **keys;  /* NULL = empty; owned copies */
  uint64_t *vals;
  size_t    cap;
  size_t    len;
} map_str_u64_t;

int   map_str_u64_init(map_str_u64_t *m, size_t initial_cap);
void  map_str_u64_free(map_str_u64_t *m);
bool  map_str_u64_get(const map_str_u64_t *m, const char *k, uint64_t *out);
int   map_str_u64_put(map_str_u64_t *m, const char *k, uint64_t v);
int   map_str_u64_del(map_str_u64_t *m, const char *k);
```

Explanation
- Keys are stored as owned heap strings (interned for identity); hash via FNV‑1a; double hashing for probing.

---

## 6) Sharded Wrappers (Thread‑Safe)

Pattern: a sharded container wraps N base maps and an RW‑lock for each shard.

```c
typedef struct shmap_u64_ptr {
  pthread_rwlock_t locks[NS_SHARDS];
  map_u64_ptr_t    shard[NS_SHARDS];
} shmap_u64_ptr_t;

int  shmap_u64_ptr_init(shmap_u64_ptr_t *sm, size_t per_shard_cap);
void shmap_u64_ptr_free(shmap_u64_ptr_t *sm);
bool shmap_u64_ptr_get(const shmap_u64_ptr_t *sm, uint64_t k, void **out);
int  shmap_u64_ptr_put(shmap_u64_ptr_t *sm, uint64_t k, void *v);
int  shmap_u64_ptr_del(shmap_u64_ptr_t *sm, uint64_t k);
```

Usage and why
- Users/Catalog/SS registry/Placement/Pending Calls all benefit from high concurrency. Sharding reduces write contention to just the shard touched by a given key.

The same wrapper pattern applies to `map_u64_obj_t` and `map_str_u64_t`.

---

## 7) How These DS Fit the NS Modules

- Users
  - `map_str_u64_t` usernames → user_ids
  - `map_u64_ptr_t` user_id → username (char*)

- Catalog
  - `map_str_u64_t` filenames → file_ids
  - `map_u64_ptr_t` file_id → file_meta*
  - `u64set_t` ACL readers/writers per file

- Placement
  - `map_u64_obj_t` file_id → placement_entry (inline)
  - `map_u64_ptr_t` server_id → u64set* for reverse indices (primary, replica)

- SS Registry
  - `map_u64_ptr_t` server_id → ss_info*

- Pending Calls
  - `map_u64_obj_t` call_id → pending_call (inline)

- Caches
  - `map_str_u64_t` name cache (name → file_id)
  - `map_u64_obj_t` placement cache (file_id → PlacementPlan)

---

## 8) API Examples (Concise)

Example 1: Insert and look up a username
```c
shmap_str_u64_t users_by_name;
shmap_str_u64_init(&users_by_name, /*per_shard_cap=*/256);

shmap_str_u64_put(&users_by_name, "alice", 1001);
uint64_t uid = 0;
if (shmap_str_u64_get(&users_by_name, "alice", &uid)) {
  /* use uid */
}
```

Example 2: Placement reverse index update
```c
/* server_id → set(file_id) */
shmap_u64_ptr_t replica_index;
shmap_u64_ptr_init(&replica_index, 256);

/* add file_id to server’s set */
u64set_t *set = NULL;
if (!shmap_u64_ptr_get(&replica_index, server_id, (void**)&set)) {
  set = malloc(sizeof(u64set_t));
  u64set_init(set, 64);
  shmap_u64_ptr_put(&replica_index, server_id, set);
}
u64set_add(set, file_id);
```

---

## 9) Implementation Notes and Choices

- Resizing
  - All maps/sets grow by doubling capacity when `len/cap ≥ 0.7`; reinsert existing entries using `put` semantics.

- Deletion
  - Options: tombstones or cluster re‑insertion. Either is acceptable; cluster re‑insert keeps implementation simple and avoids tombstone accumulation.

- Memory ownership
  - `map_str_u64_t` owns its key strings; callers own pointer values in `map_u64_ptr_t` unless explicitly moved.

- Concurrency
  - Only sharded wrappers are thread‑safe. Base `map_*`/`set_*` types are single‑threaded without external locks.

- Error handling
  - APIs return `DS_OK/DS_ENOENT/DS_ENOMEM/DS_EINVAL` and `bool` for lookups where appropriate.

---

## 10) Summary

This DS layer provides:
- Predictable, high‑performance hash maps and sets with double hashing.
- Sharded concurrency to scale across cores.
- Typed maps for all NS needs: names→ids, ids→objects, reverse indices, ACL sets.

Control flows in `features_and_flows.md` will call these APIs; we will wire them in the next step.

