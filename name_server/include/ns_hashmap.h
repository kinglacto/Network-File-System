#ifndef NS_HASHMAP_H
#define NS_HASHMAP_H

#include "ns_common.h"

typedef enum {
    NS_HASH_KEY_STRING = 0,
    NS_HASH_KEY_U64 = 1,
} NsHashKeyKind;

typedef struct {
    uint64_t hash;
    uint64_t key_u64;
    const char *key_str;
    void *value;
    bool in_use;
    bool tombstone;
} NsHashEntry;

typedef struct {
    NsHashKeyKind key_kind;
    NsHashEntry *entries;
    size_t capacity;
    size_t size;
} NsHashTable;

void ns_ht_init(NsHashTable *ht, NsHashKeyKind kind);
void ns_ht_destroy(NsHashTable *ht);
bool ns_ht_put_str(NsHashTable *ht, const char *key, void *value);
bool ns_ht_put_u64(NsHashTable *ht, uint64_t key, void *value);
void *ns_ht_get_str(const NsHashTable *ht, const char *key);
void *ns_ht_get_u64(const NsHashTable *ht, uint64_t key);
bool ns_ht_remove_str(NsHashTable *ht, const char *key);
bool ns_ht_remove_u64(NsHashTable *ht, uint64_t key);

#endif /* NS_HASHMAP_H */
