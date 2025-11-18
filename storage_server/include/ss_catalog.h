#ifndef SS_CATALOG_H
#define SS_CATALOG_H

#include <pthread.h>
#include <stddef.h>
#include <stdint.h>

#include "ss_config.h"

typedef struct {
    uint64_t file_id;
    char filename[256];
} SsCatalogEntry;

typedef struct {
    SsConfig config;
    pthread_mutex_t lock;
} SsCatalog;

int ss_catalog_init(SsCatalog *cat, const SsConfig *cfg);
void ss_catalog_destroy(SsCatalog *cat);
int ss_catalog_add(SsCatalog *cat, uint64_t file_id, const char *filename);
int ss_catalog_remove(SsCatalog *cat, uint64_t file_id);
int ss_catalog_list(SsCatalog *cat, SsCatalogEntry **entries_out, size_t *count_out);
int ss_catalog_get(SsCatalog *cat, uint64_t file_id, char *buf, size_t buf_len);

#endif
