#include "ss_catalog.h"

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#ifndef PATH_MAX
#define PATH_MAX 4096
#endif

typedef struct {
    SsCatalogEntry *entries;
    size_t count;
    size_t capacity;
} CatalogVec;

static void catalog_vec_init(CatalogVec *vec) {
    vec->entries = NULL;
    vec->count = 0;
    vec->capacity = 0;
}

static void catalog_vec_free(CatalogVec *vec) {
    free(vec->entries);
    vec->entries = NULL;
    vec->count = 0;
    vec->capacity = 0;
}

static int catalog_vec_reserve(CatalogVec *vec, size_t needed) {
    if (needed <= vec->capacity) {
        return 0;
    }
    size_t new_cap = vec->capacity ? vec->capacity * 2 : 8;
    while (new_cap < needed) {
        new_cap *= 2;
    }
    SsCatalogEntry *new_entries = realloc(vec->entries, new_cap * sizeof(SsCatalogEntry));
    if (!new_entries) {
        return -1;
    }
    vec->entries = new_entries;
    vec->capacity = new_cap;
    return 0;
}

static int parse_line_entry(const char *line, SsCatalogEntry *entry) {
    const char *p = strchr(line, '"');
    if (!p) return -1;
    const char *q = strchr(p + 1, '"');
    if (!q) return -1;
    size_t id_len = (size_t)(q - (p + 1));
    if (id_len == 0 || id_len >= 32) return -1;
    char idbuf[32];
    memcpy(idbuf, p + 1, id_len);
    idbuf[id_len] = '\0';
    char *endptr = NULL;
    unsigned long long id = strtoull(idbuf, &endptr, 10);
    if (!endptr || *endptr != '\0') return -1;
    const char *colon = strchr(q + 1, ':');
    if (!colon) return -1;
    const char *name_start = strchr(colon, '"');
    if (!name_start) return -1;
    name_start++;
    const char *name_end = strchr(name_start, '"');
    if (!name_end) return -1;
    size_t name_len = (size_t)(name_end - name_start);
    if (name_len >= sizeof(entry->filename)) name_len = sizeof(entry->filename) - 1;
    memcpy(entry->filename, name_start, name_len);
    entry->filename[name_len] = '\0';
    entry->file_id = (uint64_t)id;
    return 0;
}

static int catalog_load_locked(SsCatalog *cat, CatalogVec *vec) {
    catalog_vec_init(vec);
    FILE *fp = fopen(cat->config.files_json_path, "r");
    if (!fp) {
        return -1;
    }
    char line[1024];
    while (fgets(line, sizeof(line), fp) != NULL) {
        SsCatalogEntry entry;
        if (parse_line_entry(line, &entry) == 0) {
            if (catalog_vec_reserve(vec, vec->count + 1) != 0) {
                fclose(fp);
                catalog_vec_free(vec);
                return -1;
            }
            vec->entries[vec->count++] = entry;
        }
    }
    fclose(fp);
    return 0;
}

static int cmp_entries(const void *a, const void *b) {
    const SsCatalogEntry *ea = (const SsCatalogEntry *)a;
    const SsCatalogEntry *eb = (const SsCatalogEntry *)b;
    if (ea->file_id < eb->file_id) return -1;
    if (ea->file_id > eb->file_id) return 1;
    return 0;
}

static int catalog_write_locked(SsCatalog *cat, const CatalogVec *vec) {
    char tmp_path[PATH_MAX];
    int written = snprintf(tmp_path, sizeof(tmp_path), "%s.tmp", cat->config.files_json_path);
    if (written < 0 || written >= (int)sizeof(tmp_path)) {
        errno = ENAMETOOLONG;
        return -1;
    }
    FILE *fp = fopen(tmp_path, "w");
    if (!fp) {
        return -1;
    }
    fputs("{\n  \"files\": {\n", fp);
    for (size_t i = 0; i < vec->count; ++i) {
        const SsCatalogEntry *entry = &vec->entries[i];
        fprintf(fp, "    \"%llu\": \"%s\"%s\n",
                (unsigned long long)entry->file_id,
                entry->filename,
                (i + 1 < vec->count) ? "," : "");
    }
    fputs("  }\n}\n", fp);
    if (fflush(fp) != 0) {
        fclose(fp);
        unlink(tmp_path);
        return -1;
    }
    if (fsync(fileno(fp)) != 0) {
        fclose(fp);
        unlink(tmp_path);
        return -1;
    }
    fclose(fp);
    if (rename(tmp_path, cat->config.files_json_path) != 0) {
        unlink(tmp_path);
        return -1;
    }
    return 0;
}

int ss_catalog_init(SsCatalog *cat, const SsConfig *cfg) {
    if (!cat || !cfg) {
        errno = EINVAL;
        return -1;
    }
    cat->config = *cfg;
    if (pthread_mutex_init(&cat->lock, NULL) != 0) {
        return -1;
    }
    return 0;
}

void ss_catalog_destroy(SsCatalog *cat) {
    if (!cat) {
        return;
    }
    pthread_mutex_destroy(&cat->lock);
}

int ss_catalog_add(SsCatalog *cat, uint64_t file_id, const char *filename) {
    if (!cat || !filename) {
        errno = EINVAL;
        return -1;
    }
    pthread_mutex_lock(&cat->lock);
    CatalogVec vec;
    if (catalog_load_locked(cat, &vec) != 0) {
        pthread_mutex_unlock(&cat->lock);
        return -1;
    }
    for (size_t i = 0; i < vec.count; ++i) {
        if (vec.entries[i].file_id == file_id) {
            snprintf(vec.entries[i].filename, sizeof(vec.entries[i].filename), "%s", filename);
            qsort(vec.entries, vec.count, sizeof(SsCatalogEntry), cmp_entries);
            int rc = catalog_write_locked(cat, &vec);
            catalog_vec_free(&vec);
            pthread_mutex_unlock(&cat->lock);
            return rc;
        }
    }
    if (catalog_vec_reserve(&vec, vec.count + 1) != 0) {
        catalog_vec_free(&vec);
        pthread_mutex_unlock(&cat->lock);
        return -1;
    }
    vec.entries[vec.count].file_id = file_id;
    snprintf(vec.entries[vec.count].filename, sizeof(vec.entries[vec.count].filename), "%s", filename);
    vec.count++;
    qsort(vec.entries, vec.count, sizeof(SsCatalogEntry), cmp_entries);
    int rc = catalog_write_locked(cat, &vec);
    catalog_vec_free(&vec);
    pthread_mutex_unlock(&cat->lock);
    return rc;
}

int ss_catalog_remove(SsCatalog *cat, uint64_t file_id) {
    if (!cat) {
        errno = EINVAL;
        return -1;
    }
    pthread_mutex_lock(&cat->lock);
    CatalogVec vec;
    if (catalog_load_locked(cat, &vec) != 0) {
        pthread_mutex_unlock(&cat->lock);
        return -1;
    }
    size_t write_idx = 0;
    for (size_t i = 0; i < vec.count; ++i) {
        if (vec.entries[i].file_id != file_id) {
            vec.entries[write_idx++] = vec.entries[i];
        }
    }
    vec.count = write_idx;
    int rc = catalog_write_locked(cat, &vec);
    catalog_vec_free(&vec);
    pthread_mutex_unlock(&cat->lock);
    return rc;
}

int ss_catalog_list(SsCatalog *cat, SsCatalogEntry **entries_out, size_t *count_out) {
    if (!cat || !entries_out || !count_out) {
        errno = EINVAL;
        return -1;
    }
    pthread_mutex_lock(&cat->lock);
    CatalogVec vec;
    if (catalog_load_locked(cat, &vec) != 0) {
        pthread_mutex_unlock(&cat->lock);
        return -1;
    }
    qsort(vec.entries, vec.count, sizeof(SsCatalogEntry), cmp_entries);
    *entries_out = vec.entries;
    *count_out = vec.count;
    pthread_mutex_unlock(&cat->lock);
    return 0;
}

int ss_catalog_get(SsCatalog *cat, uint64_t file_id, char *buf, size_t buf_len) {
    if (!cat || !buf || buf_len == 0) {
        errno = EINVAL;
        return -1;
    }
    pthread_mutex_lock(&cat->lock);
    CatalogVec vec;
    if (catalog_load_locked(cat, &vec) != 0) {
        pthread_mutex_unlock(&cat->lock);
        return -1;
    }
    for (size_t i = 0; i < vec.count; ++i) {
        if (vec.entries[i].file_id == file_id) {
            snprintf(buf, buf_len, "%s", vec.entries[i].filename);
            catalog_vec_free(&vec);
            pthread_mutex_unlock(&cat->lock);
            return 0;
        }
    }
    catalog_vec_free(&vec);
    pthread_mutex_unlock(&cat->lock);
    errno = ENOENT;
    return -1;
}
