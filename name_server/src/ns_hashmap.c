#include "ns_hashmap.h"

static uint64_t ns_hash_string(const char *str) {
    uint64_t hash = 1469598103934665603ULL;
    while (str && *str) {
        hash ^= (unsigned char)(*str++);
        hash *= 1099511628211ULL;
    }
    return hash;
}

static uint64_t ns_hash_u64(uint64_t value) {
    value ^= value >> 33;
    value *= 0xff51afd7ed558ccdULL;
    value ^= value >> 33;
    value *= 0xc4ceb9fe1a85ec53ULL;
    value ^= value >> 33;
    return value;
}

void ns_ht_init(NsHashTable *ht, NsHashKeyKind kind) {
    if (!ht) {
        return;
    }
    memset(ht, 0, sizeof(*ht));
    ht->key_kind = kind;
}

void ns_ht_destroy(NsHashTable *ht) {
    if (!ht) {
        return;
    }
    free(ht->entries);
    ht->entries = NULL;
    ht->capacity = 0;
    ht->size = 0;
}

static NsHashEntry *ns_find_slot(NsHashTable *ht, uint64_t hash, const char *key_str,
                                 uint64_t key_u64, bool for_insert) {
    if (!ht->entries || ht->capacity == 0) {
        return NULL;
    }
    size_t mask = ht->capacity - 1;
    size_t idx = (size_t)(hash & mask);
    NsHashEntry *first_tomb = NULL;
    while (true) {
        NsHashEntry *entry = &ht->entries[idx];
        if (!entry->in_use) {
            if (!entry->tombstone) {
                return first_tomb ? first_tomb : entry;
            }
            if (!first_tomb) {
                first_tomb = entry;
            }
            if (!for_insert) {
                return NULL;
            }
        } else {
            bool match = false;
            if (ht->key_kind == NS_HASH_KEY_STRING) {
                if (entry->hash == hash && entry->key_str && key_str && strcmp(entry->key_str, key_str) == 0) {
                    match = true;
                }
            } else {
                if (entry->hash == hash && entry->key_u64 == key_u64) {
                    match = true;
                }
            }
            if (match) {
                return entry;
            }
        }
        idx = (idx + 1) & mask;
    }
}

static bool ns_ht_reserve(NsHashTable *ht, size_t new_cap) {
    if (new_cap < 8) {
        new_cap = 8;
    }
    size_t cap = 8;
    while (cap < new_cap) {
        cap <<= 1;
    }
    NsHashEntry *entries = calloc(cap, sizeof(NsHashEntry));
    if (!entries) {
        return false;
    }
    if (ht->entries) {
        for (size_t i = 0; i < ht->capacity; ++i) {
            NsHashEntry *old = &ht->entries[i];
            if (!old->in_use) {
                continue;
            }
            size_t mask = cap - 1;
            size_t idx = (size_t)(old->hash & mask);
            while (entries[idx].in_use) {
                idx = (idx + 1) & mask;
            }
            entries[idx] = *old;
        }
        free(ht->entries);
    }
    ht->entries = entries;
    ht->capacity = cap;
    return true;
}

static bool ns_ht_ensure_capacity(NsHashTable *ht) {
    if (ht->capacity == 0 || ht->size * 10 >= ht->capacity * 7) {
        size_t desired = ht->capacity ? ht->capacity * 2 : 8;
        return ns_ht_reserve(ht, desired);
    }
    return true;
}

static bool ns_ht_put(NsHashTable *ht, const char *key_str, uint64_t key_u64, void *value) {
    if (!ns_ht_ensure_capacity(ht)) {
        return false;
    }
    uint64_t hash = ht->key_kind == NS_HASH_KEY_STRING ? ns_hash_string(key_str) : ns_hash_u64(key_u64);
    NsHashEntry *slot = ns_find_slot(ht, hash, key_str, key_u64, true);
    if (!slot) {
        return false;
    }
    if (!slot->in_use) {
        ht->size++;
    }
    slot->hash = hash;
    slot->key_str = key_str;
    slot->key_u64 = key_u64;
    slot->value = value;
    slot->in_use = true;
    slot->tombstone = false;
    return true;
}

bool ns_ht_put_str(NsHashTable *ht, const char *key, void *value) {
    if (!ht || ht->key_kind != NS_HASH_KEY_STRING || !key) {
        return false;
    }
    return ns_ht_put(ht, key, 0, value);
}

bool ns_ht_put_u64(NsHashTable *ht, uint64_t key, void *value) {
    if (!ht || ht->key_kind != NS_HASH_KEY_U64) {
        return false;
    }
    return ns_ht_put(ht, NULL, key, value);
}

static void *ns_ht_get_internal(const NsHashTable *ht, const char *key_str, uint64_t key_u64) {
    if (!ht || !ht->entries || ht->capacity == 0) {
        return NULL;
    }
    uint64_t hash = ht->key_kind == NS_HASH_KEY_STRING ? ns_hash_string(key_str) : ns_hash_u64(key_u64);
    size_t mask = ht->capacity - 1;
    size_t idx = (size_t)(hash & mask);
    while (true) {
        const NsHashEntry *entry = &ht->entries[idx];
        if (!entry->in_use) {
            if (!entry->tombstone) {
                return NULL;
            }
        } else {
            bool match = false;
            if (ht->key_kind == NS_HASH_KEY_STRING) {
                if (entry->hash == hash && entry->key_str && key_str && strcmp(entry->key_str, key_str) == 0) {
                    match = true;
                }
            } else {
                if (entry->hash == hash && entry->key_u64 == key_u64) {
                    match = true;
                }
            }
            if (match) {
                return entry->value;
            }
        }
        idx = (idx + 1) & mask;
    }
}

void *ns_ht_get_str(const NsHashTable *ht, const char *key) {
    if (!ht || ht->key_kind != NS_HASH_KEY_STRING) {
        return NULL;
    }
    return ns_ht_get_internal(ht, key, 0);
}

void *ns_ht_get_u64(const NsHashTable *ht, uint64_t key) {
    if (!ht || ht->key_kind != NS_HASH_KEY_U64) {
        return NULL;
    }
    return ns_ht_get_internal(ht, NULL, key);
}

static bool ns_ht_remove_internal(NsHashTable *ht, const char *key_str, uint64_t key_u64) {
    if (!ht || !ht->entries || ht->capacity == 0) {
        return false;
    }
    uint64_t hash = ht->key_kind == NS_HASH_KEY_STRING ? ns_hash_string(key_str) : ns_hash_u64(key_u64);
    size_t mask = ht->capacity - 1;
    size_t idx = (size_t)(hash & mask);
    while (true) {
        NsHashEntry *entry = &ht->entries[idx];
        if (!entry->in_use) {
            if (!entry->tombstone) {
                return false;
            }
        } else {
            bool match = false;
            if (ht->key_kind == NS_HASH_KEY_STRING) {
                if (entry->hash == hash && entry->key_str && key_str && strcmp(entry->key_str, key_str) == 0) {
                    match = true;
                }
            } else {
                if (entry->hash == hash && entry->key_u64 == key_u64) {
                    match = true;
                }
            }
            if (match) {
                entry->in_use = false;
                entry->value = NULL;
                entry->tombstone = true;
                ht->size--;
                return true;
            }
        }
        idx = (idx + 1) & mask;
    }
}

bool ns_ht_remove_str(NsHashTable *ht, const char *key) {
    if (!ht || ht->key_kind != NS_HASH_KEY_STRING) {
        return false;
    }
    return ns_ht_remove_internal(ht, key, 0);
}

bool ns_ht_remove_u64(NsHashTable *ht, uint64_t key) {
    if (!ht || ht->key_kind != NS_HASH_KEY_U64) {
        return false;
    }
    return ns_ht_remove_internal(ht, NULL, key);
}
