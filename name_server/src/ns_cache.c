#include "ns_cache.h"

#include "ns_hashmap.h"

#include <stdlib.h>
#include <string.h>
#include <time.h>

#define NS_INFO_CACHE_TTL_SECONDS 30

typedef struct NsInfoCacheEntry {
    char *filename;
    NsSummaryCopy summary;
    char **readers;
    size_t n_readers;
    char **writers;
    size_t n_writers;
    time_t last_refresh;
    struct NsInfoCacheEntry *prev;
    struct NsInfoCacheEntry *next;
} NsInfoCacheEntry;

static void ns_info_cache_entry_free(NsInfoCacheEntry *entry) {
    if (!entry) {
        return;
    }
    ns_summary_copy_free(&entry->summary);
    if (entry->readers) {
        for (size_t i = 0; i < entry->n_readers; ++i) {
            free(entry->readers[i]);
        }
        free(entry->readers);
    }
    if (entry->writers) {
        for (size_t i = 0; i < entry->n_writers; ++i) {
            free(entry->writers[i]);
        }
        free(entry->writers);
    }
    free(entry->filename);
    free(entry);
}

static char **ns_info_cache_dup_strings(char *const *src, size_t count) {
    if (count == 0 || !src) {
        return NULL;
    }
    char **out = calloc(count, sizeof(char *));
    if (!out) {
        return NULL;
    }
    for (size_t i = 0; i < count; ++i) {
        size_t len = src[i] ? strlen(src[i]) : 0;
        out[i] = malloc(len + 1);
        if (!out[i]) {
            for (size_t j = 0; j < i; ++j) {
                free(out[j]);
            }
            free(out);
            return NULL;
        }
        if (len > 0) {
            memcpy(out[i], src[i], len);
        }
        out[i][len] = '\0';
    }
    return out;
}

static void ns_info_cache_unlink(NsInfoCache *cache, NsInfoCacheEntry *entry) {
    if (!cache || !entry) {
        return;
    }
    if (entry->prev) {
        entry->prev->next = entry->next;
    } else {
        cache->head = entry->next;
    }
    if (entry->next) {
        entry->next->prev = entry->prev;
    } else {
        cache->tail = entry->prev;
    }
    entry->prev = entry->next = NULL;
}

static void ns_info_cache_link_front(NsInfoCache *cache, NsInfoCacheEntry *entry) {
    if (!cache || !entry) {
        return;
    }
    entry->prev = NULL;
    entry->next = cache->head;
    if (cache->head) {
        cache->head->prev = entry;
    }
    cache->head = entry;
    if (!cache->tail) {
        cache->tail = entry;
    }
}

static void ns_info_cache_evict_tail(NsInfoCache *cache) {
    if (!cache || !cache->tail) {
        return;
    }
    NsInfoCacheEntry *victim = cache->tail;
    ns_info_cache_unlink(cache, victim);
    ns_ht_remove_str(&cache->index, victim->filename);
    cache->size--;
    ns_info_cache_entry_free(victim);
}

static bool ns_info_cache_snapshot_from_entry(const NsInfoCacheEntry *entry,
                                              NsInfoCacheSnapshot *snapshot) {
    if (!entry || !snapshot) {
        return false;
    }
    memset(snapshot, 0, sizeof(*snapshot));
    if (ns_summary_copy_clone(&entry->summary, &snapshot->summary) != 0) {
        ns_info_cache_snapshot_free(snapshot);
        return false;
    }
    snapshot->readers = ns_info_cache_dup_strings(entry->readers, entry->n_readers);
    if (entry->n_readers > 0 && !snapshot->readers) {
        ns_info_cache_snapshot_free(snapshot);
        return false;
    }
    snapshot->n_readers = entry->n_readers;
    snapshot->writers = ns_info_cache_dup_strings(entry->writers, entry->n_writers);
    if (entry->n_writers > 0 && !snapshot->writers) {
        ns_info_cache_snapshot_free(snapshot);
        return false;
    }
    snapshot->n_writers = entry->n_writers;
    return true;
}

void ns_info_cache_snapshot_free(NsInfoCacheSnapshot *snapshot) {
    if (!snapshot) {
        return;
    }
    if (snapshot->readers) {
        for (size_t i = 0; i < snapshot->n_readers; ++i) {
            free(snapshot->readers[i]);
        }
        free(snapshot->readers);
    }
    if (snapshot->writers) {
        for (size_t i = 0; i < snapshot->n_writers; ++i) {
            free(snapshot->writers[i]);
        }
        free(snapshot->writers);
    }
    ns_summary_copy_free(&snapshot->summary);
    memset(snapshot, 0, sizeof(*snapshot));
}

int ns_info_cache_init(NsInfoCache *cache, size_t capacity) {
    if (!cache) {
        return -1;
    }
    memset(cache, 0, sizeof(*cache));
    cache->capacity = capacity;
    ns_ht_init(&cache->index, NS_HASH_KEY_STRING);
    if (pthread_mutex_init(&cache->mu, NULL) != 0) {
        cache->capacity = 0;
        return -1;
    }
    cache->mutex_initialized = 1;
    return 0;
}

void ns_info_cache_destroy(NsInfoCache *cache) {
    if (!cache) {
        return;
    }
    if (cache->mutex_initialized) {
        pthread_mutex_lock(&cache->mu);
        NsInfoCacheEntry *node = cache->head;
        while (node) {
            NsInfoCacheEntry *next = node->next;
            ns_info_cache_entry_free(node);
            node = next;
        }
        cache->head = cache->tail = NULL;
        cache->size = 0;
        pthread_mutex_unlock(&cache->mu);
        pthread_mutex_destroy(&cache->mu);
        cache->mutex_initialized = 0;
    }
    ns_ht_destroy(&cache->index);
}

static NsInfoCacheEntry *ns_info_cache_lookup(NsInfoCache *cache, const char *filename) {
    if (!cache || !filename) {
        return NULL;
    }
    return ns_ht_get_str(&cache->index, filename);
}

bool ns_info_cache_get(NsInfoCache *cache, const char *filename, NsInfoCacheSnapshot *snapshot) {
    if (!cache || !filename || cache->capacity == 0 || !snapshot || !cache->mutex_initialized) {
        return false;
    }
    bool hit = false;
    pthread_mutex_lock(&cache->mu);
    NsInfoCacheEntry *entry = ns_info_cache_lookup(cache, filename);
    if (entry) {
        time_t now = time(NULL);
        if (entry->last_refresh + NS_INFO_CACHE_TTL_SECONDS < now) {
            ns_info_cache_unlink(cache, entry);
            ns_ht_remove_str(&cache->index, entry->filename);
            cache->size--;
            ns_info_cache_entry_free(entry);
            entry = NULL;
        } else {
            ns_info_cache_unlink(cache, entry);
            ns_info_cache_link_front(cache, entry);
            hit = ns_info_cache_snapshot_from_entry(entry, snapshot);
            if (!hit && snapshot) {
                ns_info_cache_snapshot_free(snapshot);
            }
        }
    }
    pthread_mutex_unlock(&cache->mu);
    return hit;
}

static int ns_info_cache_entry_populate(NsInfoCacheEntry *entry, const char *filename,
                                        const NsSummaryCopy *summary,
                                        char *const *readers, size_t n_readers,
                                        char *const *writers, size_t n_writers) {
    entry->filename = strdup(filename ? filename : "");
    if (!entry->filename) {
        return -1;
    }
    if (ns_summary_copy_clone(summary, &entry->summary) != 0) {
        return -1;
    }
    entry->readers = ns_info_cache_dup_strings(readers, n_readers);
    if (n_readers > 0 && !entry->readers) {
        return -1;
    }
    entry->n_readers = n_readers;
    entry->writers = ns_info_cache_dup_strings(writers, n_writers);
    if (n_writers > 0 && !entry->writers) {
        return -1;
    }
    entry->n_writers = n_writers;
    entry->last_refresh = time(NULL);
    return 0;
}

void ns_info_cache_store(NsInfoCache *cache, const char *filename,
                         const NsSummaryCopy *summary,
                         char *const *readers, size_t n_readers,
                         char *const *writers, size_t n_writers) {
    if (!cache || !filename || cache->capacity == 0 || !summary || !cache->mutex_initialized) {
        return;
    }
    pthread_mutex_lock(&cache->mu);
    NsInfoCacheEntry *existing = ns_info_cache_lookup(cache, filename);
    if (existing) {
        ns_info_cache_unlink(cache, existing);
        ns_ht_remove_str(&cache->index, existing->filename);
        cache->size--;
        ns_info_cache_entry_free(existing);
    }
    if (cache->size >= cache->capacity) {
        ns_info_cache_evict_tail(cache);
    }
    NsInfoCacheEntry *entry = calloc(1, sizeof(NsInfoCacheEntry));
    if (!entry) {
        pthread_mutex_unlock(&cache->mu);
        return;
    }
    if (ns_info_cache_entry_populate(entry, filename, summary, readers, n_readers,
                                     writers, n_writers) != 0) {
        ns_info_cache_entry_free(entry);
        pthread_mutex_unlock(&cache->mu);
        return;
    }
    if (!ns_ht_put_str(&cache->index, entry->filename, entry)) {
        ns_info_cache_entry_free(entry);
        pthread_mutex_unlock(&cache->mu);
        return;
    }
    ns_info_cache_link_front(cache, entry);
    cache->size++;
    pthread_mutex_unlock(&cache->mu);
}

void ns_info_cache_invalidate(NsInfoCache *cache, const char *filename) {
    if (!cache || !filename || !cache->mutex_initialized) {
        return;
    }
    pthread_mutex_lock(&cache->mu);
    NsInfoCacheEntry *entry = ns_info_cache_lookup(cache, filename);
    if (entry) {
        ns_info_cache_unlink(cache, entry);
        ns_ht_remove_str(&cache->index, entry->filename);
        cache->size--;
        ns_info_cache_entry_free(entry);
    }
    pthread_mutex_unlock(&cache->mu);
}

void ns_info_cache_invalidate_all(NsInfoCache *cache) {
    if (!cache || !cache->mutex_initialized) {
        return;
    }
    pthread_mutex_lock(&cache->mu);
    NsInfoCacheEntry *node = cache->head;
    while (node) {
        NsInfoCacheEntry *next = node->next;
        ns_info_cache_entry_free(node);
        node = next;
    }
    cache->head = cache->tail = NULL;
    cache->size = 0;
    ns_ht_destroy(&cache->index);
    ns_ht_init(&cache->index, NS_HASH_KEY_STRING);
    pthread_mutex_unlock(&cache->mu);
}
