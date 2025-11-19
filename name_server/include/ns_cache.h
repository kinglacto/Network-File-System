#ifndef NS_CACHE_H
#define NS_CACHE_H

#include "ns_common.h"
#include "ns_summary.h"
#include "ns_hashmap.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct NsInfoCacheSnapshot {
    NsSummaryCopy summary;
    char **readers;
    size_t n_readers;
    char **writers;
    size_t n_writers;
} NsInfoCacheSnapshot;

void ns_info_cache_snapshot_free(NsInfoCacheSnapshot *snapshot);

struct NsInfoCacheEntry;

typedef struct NsInfoCache {
    size_t capacity;
    size_t size;
    NsHashTable index;
    struct NsInfoCacheEntry *head;
    struct NsInfoCacheEntry *tail;
    pthread_mutex_t mu;
    int mutex_initialized;
} NsInfoCache;

int ns_info_cache_init(NsInfoCache *cache, size_t capacity);
void ns_info_cache_destroy(NsInfoCache *cache);
bool ns_info_cache_get(NsInfoCache *cache, const char *filename, NsInfoCacheSnapshot *snapshot);
void ns_info_cache_store(NsInfoCache *cache, const char *filename,
                         const NsSummaryCopy *summary,
                         char *const *readers, size_t n_readers,
                         char *const *writers, size_t n_writers);
void ns_info_cache_invalidate(NsInfoCache *cache, const char *filename);
void ns_info_cache_invalidate_all(NsInfoCache *cache);

#ifdef __cplusplus
}
#endif

#endif /* NS_CACHE_H */
