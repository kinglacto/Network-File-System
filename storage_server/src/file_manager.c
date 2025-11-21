#include "ss_file_manager.h"

#include "ss_context.h"
#include "ss_log.h"

#include <ctype.h>
#include <errno.h>
#include <fcntl.h>
#include <dirent.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

#ifndef PATH_MAX
#define PATH_MAX 4096
#endif

typedef struct FileStateEntry {
    uint64_t file_id;
    FileState *state;
    struct FileStateEntry *next;
} FileStateEntry;

static void file_state_clear_sentences(FileState *state);
static SentenceNode *sentence_node_new(uint64_t sentence_id, SsBufferKind buf, uint64_t start, uint64_t end);
static void sentence_list_append(FileState *state, SentenceNode *node);
static int load_idx(FileState *state);
static int build_from_original(FileState *state);
static int truncate_file(const char *path);
static int read_entire_file(const char *path, uint8_t **out, size_t *out_len);
static int ensure_parent_dirs(const char *path);
static int parse_json_string(const char *json, const char *key, char *dst, size_t dst_len);
static int parse_json_u64(const char *json, const char *key, uint64_t *out);
static int parse_json_i64(const char *json, const char *key, int64_t *out);
static uint64_t sentence_total_bytes(FileState *state);
static int open_or_create(const char *path, int flags, mode_t mode);
static int safe_snprintf(char *dst, size_t len, const char *fmt, ...);
static int ensure_directory(const char *path);
static int remove_directory_recursive(const char *path);
static int name_is_digits(const char *name);
static int write_full_file(const char *path, const char *data, size_t len);
static void file_manager_remove_entry(FileManager *mgr, uint64_t file_id);

int ss_file_manager_init(FileManager *mgr, const SsConfig *cfg) {
    if (!mgr || !cfg) {
        errno = EINVAL;
        return -1;
    }
    memset(mgr, 0, sizeof(*mgr));
    mgr->config = *cfg;
    if (pthread_mutex_init(&mgr->lock, NULL) != 0) {
        return -1;
    }
    mgr->head = NULL;
    return 0;
}

static void file_state_destroy(FileState *state) {
    if (!state) {
        return;
    }
    file_state_clear_sentences(state);
    pthread_rwlock_destroy(&state->guard);
    pthread_mutex_destroy(&state->state_lock);
    free(state);
}

void ss_file_manager_destroy(FileManager *mgr) {
    if (!mgr) {
        return;
    }
    pthread_mutex_lock(&mgr->lock);
    FileStateEntry *cur = mgr->head;
    while (cur) {
        FileStateEntry *next = cur->next;
        file_state_destroy(cur->state);
        free(cur);
        cur = next;
    }
    mgr->head = NULL;
    pthread_mutex_unlock(&mgr->lock);
    pthread_mutex_destroy(&mgr->lock);
}

static FileState *file_state_create(const SsConfig *cfg, uint64_t file_id) {
    FileState *state = calloc(1, sizeof(FileState));
    if (!state) {
        return NULL;
    }
    state->file_id = file_id;
    state->config = cfg;
    if (safe_snprintf(state->dir_path, sizeof(state->dir_path), "%s/%llu", cfg->data_root,
                      (unsigned long long)file_id) != 0 ||
        safe_snprintf(state->original_path, sizeof(state->original_path), "%s/original.txt", state->dir_path) != 0 ||
        safe_snprintf(state->append_path, sizeof(state->append_path), "%s/append.txt", state->dir_path) != 0 ||
        safe_snprintf(state->metadata_path, sizeof(state->metadata_path), "%s/.metadata", state->dir_path) != 0 ||
        safe_snprintf(state->idx_path, sizeof(state->idx_path), "%s/.idx", state->dir_path) != 0 ||
        safe_snprintf(state->journal_path, sizeof(state->journal_path), "%s/.journal", state->dir_path) != 0 ||
        safe_snprintf(state->checkpoints_path, sizeof(state->checkpoints_path), "%s/checkpoints", state->dir_path) != 0) {
        free(state);
        return NULL;
    }
    pthread_rwlock_init(&state->guard, NULL);
    pthread_mutex_init(&state->state_lock, NULL);
    state->head = NULL;
    state->tail = NULL;
    state->sentence_count = 0;
    state->next_sentence_id = 1;
    state->append_size = 0;
    state->loaded = 0;
    state->active_readers = 0;
    state->deleting = 0;
    struct stat st;
    if (stat(state->append_path, &st) == 0) {
        state->append_size = (uint64_t)st.st_size;
    } else {
        state->append_size = 0;
    }
    memset(&state->metadata, 0, sizeof(state->metadata));
    return state;
}

FileState *ss_file_manager_get(FileManager *mgr, uint64_t file_id) {
    if (!mgr) {
        errno = EINVAL;
        return NULL;
    }
    pthread_mutex_lock(&mgr->lock);
    FileStateEntry *cur = mgr->head;
    while (cur) {
        if (cur->file_id == file_id) {
            pthread_mutex_unlock(&mgr->lock);
            return cur->state;
        }
        cur = cur->next;
    }
    FileState *state = file_state_create(&mgr->config, file_id);
    if (!state) {
        pthread_mutex_unlock(&mgr->lock);
        return NULL;
    }
    FileStateEntry *entry = calloc(1, sizeof(FileStateEntry));
    if (!entry) {
        file_state_destroy(state);
        pthread_mutex_unlock(&mgr->lock);
        return NULL;
    }
    entry->file_id = file_id;
    entry->state = state;
    entry->next = mgr->head;
    mgr->head = entry;
    pthread_mutex_unlock(&mgr->lock);
    return state;
}

static void file_manager_remove_entry(FileManager *mgr, uint64_t file_id) {
    if (!mgr) return;
    pthread_mutex_lock(&mgr->lock);
    FileStateEntry *prev = NULL;
    FileStateEntry *cur = mgr->head;
    while (cur) {
        if (cur->file_id == file_id) {
            if (prev) {
                prev->next = cur->next;
            } else {
                mgr->head = cur->next;
            }
            file_state_destroy(cur->state);
            free(cur);
            break;
        }
        prev = cur;
        cur = cur->next;
    }
    pthread_mutex_unlock(&mgr->lock);
}

int ss_file_state_ensure_loaded(FileState *state) {
    if (!state) {
        errno = EINVAL;
        return -1;
    }
    pthread_mutex_lock(&state->state_lock);
    if (state->loaded) {
        pthread_mutex_unlock(&state->state_lock);
        return 0;
    }
    if (ss_file_load_metadata(state) != 0) {
        pthread_mutex_unlock(&state->state_lock);
        return -1;
    }
    if (load_idx(state) != 0) {
        ss_log_msg("WARN", "Failed to load idx for file %llu, rebuilding from original",
                   (unsigned long long)state->file_id);
        file_state_clear_sentences(state);
        if (ss_file_rebuild_from_original(state) != 0) {
            pthread_mutex_unlock(&state->state_lock);
            return -1;
        }
        if (ss_file_snapshot_idx(state) != 0) {
            pthread_mutex_unlock(&state->state_lock);
            return -1;
        }
        uint64_t words = 0, chars = 0, bytes = 0;
        if (ss_file_recompute_counts(state, &words, &chars, &bytes) == 0) {
            state->metadata.word_count = words;
            state->metadata.char_count = chars;
            state->metadata.size_bytes = bytes;
            time_t now = time(NULL);
            state->metadata.updated_unix = now;
            state->metadata.last_access_unix = now;
            ss_file_save_metadata(state);
        }
    }
    state->loaded = 1;
    pthread_mutex_unlock(&state->state_lock);
    return 0;
}

void ss_file_state_free(FileState *state) {
    file_state_destroy(state);
}

static void file_state_clear_sentences(FileState *state) {
    SentenceNode *cur = state->head;
    while (cur) {
        SentenceNode *next = cur->next;
        free(cur);
        cur = next;
    }
    state->head = NULL;
    state->tail = NULL;
    state->sentence_count = 0;
    state->next_sentence_id = 1;
}

static SentenceNode *sentence_node_new(uint64_t sentence_id, SsBufferKind buf, uint64_t start, uint64_t end) {
    SentenceNode *node = calloc(1, sizeof(SentenceNode));
    if (!node) {
        return NULL;
    }
    node->buf = buf;
    node->start = start;
    node->end = end;
    node->sentence_id = sentence_id;
    node->prev = NULL;
    node->next = NULL;
    return node;
}

static void sentence_list_append(FileState *state, SentenceNode *node) {
    if (!state->head) {
        state->head = node;
        state->tail = node;
    } else {
        node->prev = state->tail;
        state->tail->next = node;
        state->tail = node;
    }
    state->sentence_count++;
}

static int load_idx(FileState *state) {
    FILE *fp = fopen(state->idx_path, "r");
    if (!fp) {
        return -1;
    }
    char magic[5] = {0};
    unsigned version = 0;
    unsigned long long entry_count = 0;
    unsigned long long next_id = 0;
    if (fscanf(fp, "%4s %u %llu %llu", magic, &version, &entry_count, &next_id) != 4) {
        fclose(fp);
        return -1;
    }
    if (strcmp(magic, "SIDX") != 0 || version != 1) {
        fclose(fp);
        errno = EPROTO;
        return -1;
    }
    file_state_clear_sentences(state);
    for (unsigned long long i = 0; i < entry_count; ++i) {
        unsigned buf = 0;
        unsigned long long start = 0;
        unsigned long long end = 0;
        unsigned long long sentence_id = 0;
        if (fscanf(fp, "%u %llu %llu %llu", &buf, &start, &end, &sentence_id) != 4) {
            file_state_clear_sentences(state);
            fclose(fp);
            return -1;
        }
        if (end < start) {
            file_state_clear_sentences(state);
            fclose(fp);
            errno = EINVAL;
            return -1;
        }
        SentenceNode *node = sentence_node_new(sentence_id,
                                               buf == 0 ? SS_BUFFER_ORIGINAL : SS_BUFFER_APPEND,
                                               start, end);
        if (!node) {
            file_state_clear_sentences(state);
            fclose(fp);
            return -1;
        }
        sentence_list_append(state, node);
    }
    /* Validate that all sentence slices fall within current buffer sizes.
       If this fails (e.g., after a crash where append.txt was truncated
       but .idx was not rewritten), treat the index as corrupt so the
       caller can rebuild from original.txt. */
    struct stat st;
    uint64_t orig_size = 0;
    uint64_t append_size = 0;
    if (stat(state->original_path, &st) == 0 && S_ISREG(st.st_mode)) {
        orig_size = (uint64_t)st.st_size;
    }
    if (stat(state->append_path, &st) == 0 && S_ISREG(st.st_mode)) {
        append_size = (uint64_t)st.st_size;
    }
    SentenceNode *cur = state->head;
    while (cur) {
        uint64_t end = cur->end;
        if (cur->buf == SS_BUFFER_ORIGINAL) {
            if (end > orig_size) {
                file_state_clear_sentences(state);
                fclose(fp);
                errno = EINVAL;
                return -1;
            }
        } else {
            if (end > append_size) {
                file_state_clear_sentences(state);
                fclose(fp);
                errno = EINVAL;
                return -1;
            }
        }
        cur = cur->next;
    }
    fclose(fp);
    state->next_sentence_id = next_id > 0 ? next_id : state->sentence_count + 1;
    return 0;
}

int ss_file_snapshot_idx(FileState *state) {
    if (!state) {
        errno = EINVAL;
        return -1;
    }
    FILE *fp = NULL;
    char tmp_path[PATH_MAX];
    if (safe_snprintf(tmp_path, sizeof(tmp_path), "%s.tmp", state->idx_path) != 0) {
        return -1;
    }
    fp = fopen(tmp_path, "w");
    if (!fp) {
        return -1;
    }
    fprintf(fp, "SIDX 1 %llu %llu\n",
            (unsigned long long)state->sentence_count,
            (unsigned long long)state->next_sentence_id);
    SentenceNode *cur = state->head;
    while (cur) {
        fprintf(fp, "%u %llu %llu %llu\n",
                cur->buf == SS_BUFFER_ORIGINAL ? 0u : 1u,
                (unsigned long long)cur->start,
                (unsigned long long)cur->end,
                (unsigned long long)cur->sentence_id);
        cur = cur->next;
    }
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
    if (rename(tmp_path, state->idx_path) != 0) {
        unlink(tmp_path);
        return -1;
    }
    return 0;
}

static int build_from_original(FileState *state) {
    uint8_t *data = NULL;
    size_t len = 0;
    if (read_entire_file(state->original_path, &data, &len) != 0) {
        if (errno != ENOENT) {
            return -1;
        }
        data = NULL;
        len = 0;
    }
    file_state_clear_sentences(state);
    size_t start = 0;
    for (size_t i = 0; i < len; ++i) {
        char c = (char)data[i];
        if (c == '.' || c == '!' || c == '?') {
            size_t end = i + 1;
            SentenceNode *node = sentence_node_new(state->next_sentence_id++, SS_BUFFER_ORIGINAL,
                                                   (uint64_t)start, (uint64_t)end);
            if (!node) {
                free(data);
                file_state_clear_sentences(state);
                return -1;
            }
            sentence_list_append(state, node);
            start = end;
        }
    }
    if (start < len) {
        SentenceNode *node = sentence_node_new(state->next_sentence_id++, SS_BUFFER_ORIGINAL,
                                               (uint64_t)start, (uint64_t)len);
        if (!node) {
            free(data);
            file_state_clear_sentences(state);
            return -1;
        }
        sentence_list_append(state, node);
    }
    free(data);
    return 0;
}

int ss_file_rebuild_from_original(FileState *state) {
    if (!state) {
        errno = EINVAL;
        return -1;
    }
    if (build_from_original(state) != 0) {
        return -1;
    }
    if (truncate_file(state->append_path) != 0) {
        return -1;
    }
    state->append_size = 0;
    state->loaded = 1;
    return 0;
}

static int truncate_file(const char *path) {
    int fd = open_or_create(path, O_RDWR | O_CREAT, 0644);
    if (fd < 0) {
        return -1;
    }
    int rc = ftruncate(fd, 0);
    close(fd);
    return rc;
}

SentenceNode *ss_file_select_kth(FileState *state, uint64_t k) {
    if (!state || k == 0) {
        return NULL;
    }
    SentenceNode *cur = state->head;
    uint64_t idx = 1;
    while (cur) {
        if (idx == k) {
            return cur;
        }
        cur = cur->next;
        ++idx;
    }
    return NULL;
}

SentenceNode *ss_file_find_sentence(FileState *state, uint64_t sentence_id) {
    SentenceNode *cur = state->head;
    while (cur) {
        if (cur->sentence_id == sentence_id) {
            return cur;
        }
        cur = cur->next;
    }
    return NULL;
}

int ss_file_replace_node(FileState *state, SentenceNode *victim, SentenceNode **new_nodes, size_t new_count) {
    if (!state || !victim) {
        errno = EINVAL;
        return -1;
    }
    SentenceNode *prev = victim->prev;
    SentenceNode *next = victim->next;
    if (new_count == 0 || !new_nodes) {
        if (prev) {
            prev->next = next;
        } else {
            state->head = next;
        }
        if (next) {
            next->prev = prev;
        } else {
            state->tail = prev;
        }
        free(victim);
        state->sentence_count--;
        return 0;
    }
    SentenceNode *first = new_nodes[0];
    SentenceNode *last = new_nodes[new_count - 1];
    for (size_t i = 0; i < new_count; ++i) {
        new_nodes[i]->prev = NULL;
        new_nodes[i]->next = NULL;
    }
    if (prev) {
        prev->next = first;
        first->prev = prev;
    } else {
        state->head = first;
    }
    if (next) {
        next->prev = last;
        last->next = next;
    } else {
        state->tail = last;
    }
    for (size_t i = 0; i + 1 < new_count; ++i) {
        new_nodes[i]->next = new_nodes[i + 1];
        new_nodes[i + 1]->prev = new_nodes[i];
    }
    free(victim);
    state->sentence_count = state->sentence_count - 1 + new_count;
    return 0;
}

int ss_file_insert_after(FileState *state, SentenceNode *prev, SentenceNode **new_nodes, size_t new_count) {
    if (!state || !new_nodes || new_count == 0) {
        errno = EINVAL;
        return -1;
    }
    SentenceNode *next = prev ? prev->next : state->head;
    if (!prev) {
        state->head = new_nodes[0];
    } else {
        prev->next = new_nodes[0];
        new_nodes[0]->prev = prev;
    }
    for (size_t i = 0; i + 1 < new_count; ++i) {
        new_nodes[i]->next = new_nodes[i + 1];
        new_nodes[i + 1]->prev = new_nodes[i];
    }
    if (next) {
        new_nodes[new_count - 1]->next = next;
        next->prev = new_nodes[new_count - 1];
    } else {
        state->tail = new_nodes[new_count - 1];
    }
    if (!prev) {
        state->head = new_nodes[0];
    }
    state->sentence_count += new_count;
    return 0;
}

static uint64_t sentence_total_bytes(FileState *state) {
    uint64_t total = 0;
    SentenceNode *cur = state->head;
    while (cur) {
        total += (cur->end - cur->start);
        cur = cur->next;
    }
    return total;
}

static int read_slice_fd_handle(int fd, uint64_t start, char *dest, size_t len) {
    size_t total = 0;
    while (total < len) {
        ssize_t got = pread(fd, dest + total, len - total, (off_t)(start + total));
        if (got < 0) {
            if (errno == EINTR) {
                continue;
            }
            return -1;
        }
        if (got == 0) {
            errno = EIO;
            return -1;
        }
        total += (size_t)got;
    }
    return 0;
}

int ss_file_materialize(FileState *state, char **out, size_t *out_len) {
    if (!state || !out || !out_len) {
        errno = EINVAL;
        return -1;
    }
    uint64_t total_bytes = sentence_total_bytes(state);
    char *buffer = NULL;
    if (total_bytes > 0) {
        buffer = malloc((size_t)total_bytes);
        if (!buffer) {
            return -1;
        }
    }
    int original_fd = open(state->original_path, O_RDONLY);
    if (original_fd < 0 && errno != ENOENT) {
        free(buffer);
        return -1;
    }
    int append_fd = open(state->append_path, O_RDONLY);
    if (append_fd < 0 && errno != ENOENT) {
        if (original_fd >= 0) close(original_fd);
        free(buffer);
        return -1;
    }
    size_t offset = 0;
    SentenceNode *cur = state->head;
    while (cur) {
        size_t len = (size_t)(cur->end - cur->start);
        if (len > 0) {
            int fd = (cur->buf == SS_BUFFER_ORIGINAL) ? original_fd : append_fd;
            if (fd < 0) {
                if (buffer) free(buffer);
                if (original_fd >= 0) close(original_fd);
                if (append_fd >= 0) close(append_fd);
                errno = ENOENT;
                return -1;
            }
            if (read_slice_fd_handle(fd, cur->start, buffer + offset, len) != 0) {
                if (buffer) free(buffer);
                if (original_fd >= 0) close(original_fd);
                if (append_fd >= 0) close(append_fd);
                return -1;
            }
        }
        offset += len;
        cur = cur->next;
    }
    if (original_fd >= 0) close(original_fd);
    if (append_fd >= 0) close(append_fd);
    *out = buffer;
    *out_len = (size_t)total_bytes;
    return 0;
}

int ss_file_read_slice(FileState *state, const SentenceNode *node, char **out, size_t *out_len) {
    if (!state || !node || !out || !out_len) {
        errno = EINVAL;
        return -1;
    }
    size_t len = (size_t)(node->end - node->start);
    char *buf = NULL;
    if (len > 0) {
        buf = malloc(len);
        if (!buf) {
            return -1;
        }
    }
    const char *path = (node->buf == SS_BUFFER_ORIGINAL) ? state->original_path : state->append_path;
    int fd = open(path, O_RDONLY);
    if (fd < 0) {
        free(buf);
        return -1;
    }
    if (len > 0 && read_slice_fd_handle(fd, node->start, buf, len) != 0) {
        close(fd);
        free(buf);
        return -1;
    }
    close(fd);
    *out = buf;
    *out_len = len;
    return 0;
}

uint64_t ss_count_words(const char *text, size_t len) {
    uint64_t words = 0;
    bool in_word = false;
    for (size_t i = 0; i < len; ++i) {
        char c = text[i];
        bool is_boundary = (c == ' ' || c == '\n' || c == '\r' || c == '\t' ||
                            c == '.' || c == '!' || c == '?');
        if (is_boundary) {
            in_word = false;
        } else if (!in_word) {
            words++;
            in_word = true;
        }
    }
    return words;
}

int ss_file_recompute_counts(FileState *state, uint64_t *out_words, uint64_t *out_chars, uint64_t *out_bytes) {
    if (!state) {
        errno = EINVAL;
        return -1;
    }
    char *data = NULL;
    size_t len = 0;
    if (ss_file_materialize(state, &data, &len) != 0) {
        return -1;
    }
    uint64_t words = ss_count_words(data, len);
    if (out_words) {
        *out_words = words;
    }
    if (out_chars) {
        *out_chars = len;
    }
    if (out_bytes) {
        *out_bytes = len;
    }
    free(data);
    return 0;
}

int ss_file_load_metadata(FileState *state) {
    if (!state) {
        errno = EINVAL;
        return -1;
    }
    uint8_t *data = NULL;
    size_t len = 0;
    if (read_entire_file(state->metadata_path, &data, &len) != 0) {
        return -1;
    }
    SsFileMetadata meta;
    memset(&meta, 0, sizeof(meta));
    meta.file_id = state->file_id;
    parse_json_string((const char *)data, "filename", meta.filename, sizeof(meta.filename));
    parse_json_string((const char *)data, "owner", meta.owner, sizeof(meta.owner));
    parse_json_u64((const char *)data, "size_bytes", &meta.size_bytes);
    parse_json_u64((const char *)data, "word_count", &meta.word_count);
    parse_json_u64((const char *)data, "char_count", &meta.char_count);
    parse_json_i64((const char *)data, "created_unix", &meta.created_unix);
    parse_json_i64((const char *)data, "updated_unix", &meta.updated_unix);
    parse_json_i64((const char *)data, "last_access_unix", &meta.last_access_unix);
    parse_json_u64((const char *)data, "version", &meta.version);
    state->metadata = meta;
    free(data);
    return 0;
}

int ss_file_save_metadata(FileState *state) {
    if (!state) {
        errno = EINVAL;
        return -1;
    }
    char tmp_path[PATH_MAX];
    if (safe_snprintf(tmp_path, sizeof(tmp_path), "%s.tmp", state->metadata_path) != 0) {
        return -1;
    }
    FILE *fp = fopen(tmp_path, "w");
    if (!fp) {
        return -1;
    }
    fprintf(fp,
            "{\n"
            "  \"file_id\": %llu,\n"
            "  \"filename\": \"%s\",\n"
            "  \"owner\": \"%s\",\n"
            "  \"size_bytes\": %llu,\n"
            "  \"word_count\": %llu,\n"
            "  \"char_count\": %llu,\n"
            "  \"created_unix\": %lld,\n"
            "  \"updated_unix\": %lld,\n"
            "  \"last_access_unix\": %lld,\n"
            "  \"version\": %llu\n"
            "}\n",
            (unsigned long long)state->metadata.file_id,
            state->metadata.filename,
            state->metadata.owner,
            (unsigned long long)state->metadata.size_bytes,
            (unsigned long long)state->metadata.word_count,
            (unsigned long long)state->metadata.char_count,
            (long long)state->metadata.created_unix,
            (long long)state->metadata.updated_unix,
            (long long)state->metadata.last_access_unix,
            (unsigned long long)state->metadata.version);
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
    if (rename(tmp_path, state->metadata_path) != 0) {
        unlink(tmp_path);
        return -1;
    }
    return 0;
}

static int ensure_journal_dir(FileState *state) {
    return ensure_parent_dirs(state->journal_path);
}

int ss_file_load_journal(FileState *state, SsJournalRecord *rec) {
    if (!state || !rec) {
        errno = EINVAL;
        return -1;
    }
    memset(rec, 0, sizeof(*rec));
    FILE *fp = fopen(state->journal_path, "rb");
    if (!fp) {
        rec->state = SS_JOURNAL_EMPTY;
        return 0;
    }
    char magic[4];
    if (fread(magic, 1, 4, fp) != 4 || memcmp(magic, "JNL1", 4) != 0) {
        fclose(fp);
        rec->state = SS_JOURNAL_EMPTY;
        return 0;
    }
    uint8_t state_byte = 0;
    if (fread(&state_byte, 1, 1, fp) != 1) {
        fclose(fp);
        rec->state = SS_JOURNAL_EMPTY;
        return 0;
    }
    if (fseek(fp, 3, SEEK_CUR) != 0) {
        fclose(fp);
        rec->state = SS_JOURNAL_EMPTY;
        return 0;
    }
    rec->state = (SsJournalState)state_byte;
    if (rec->state == SS_JOURNAL_EMPTY) {
        fclose(fp);
        return 0;
    }
    if (fread(&rec->file_id, sizeof(uint64_t), 1, fp) != 1 ||
        fread(&rec->prior_version, sizeof(uint64_t), 1, fp) != 1 ||
        fread(&rec->ts_unix, sizeof(int64_t), 1, fp) != 1 ||
        fread(&rec->user_id, sizeof(uint64_t), 1, fp) != 1 ||
        fread(&rec->before_size, sizeof(uint64_t), 1, fp) != 1) {
        fclose(fp);
        rec->state = SS_JOURNAL_EMPTY;
        rec->before_size = 0;
        rec->before_bytes = NULL;
        return 0;
    }
    if (rec->before_size > 0) {
        rec->before_bytes = malloc((size_t)rec->before_size);
        if (!rec->before_bytes) {
            fclose(fp);
            return -1;
        }
        if (fread(rec->before_bytes, 1, (size_t)rec->before_size, fp) != rec->before_size) {
            free(rec->before_bytes);
            rec->before_bytes = NULL;
            fclose(fp);
            return -1;
        }
    }
    fclose(fp);
    return 0;
}

int ss_file_write_journal(FileState *state, const SsJournalRecord *rec) {
    if (!state || !rec) {
        errno = EINVAL;
        return -1;
    }
    if (ensure_journal_dir(state) != 0) {
        return -1;
    }
    char tmp_path[PATH_MAX];
    if (safe_snprintf(tmp_path, sizeof(tmp_path), "%s.tmp", state->journal_path) != 0) {
        return -1;
    }
    FILE *fp = fopen(tmp_path, "wb");
    if (!fp) {
        return -1;
    }
    uint8_t state_byte = (uint8_t)rec->state;
    uint8_t padding[3] = {0};
    if (fwrite("JNL1", 1, 4, fp) != 4 ||
        fwrite(&state_byte, 1, 1, fp) != 1 ||
        fwrite(padding, 1, 3, fp) != 3 ||
        fwrite(&rec->file_id, sizeof(uint64_t), 1, fp) != 1 ||
        fwrite(&rec->prior_version, sizeof(uint64_t), 1, fp) != 1 ||
        fwrite(&rec->ts_unix, sizeof(int64_t), 1, fp) != 1 ||
        fwrite(&rec->user_id, sizeof(uint64_t), 1, fp) != 1 ||
        fwrite(&rec->before_size, sizeof(uint64_t), 1, fp) != 1) {
        fclose(fp);
        unlink(tmp_path);
        return -1;
    }
    if (rec->before_size > 0 && rec->before_bytes) {
        if (fwrite(rec->before_bytes, 1, (size_t)rec->before_size, fp) != rec->before_size) {
            fclose(fp);
            unlink(tmp_path);
            return -1;
        }
    }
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
    if (rename(tmp_path, state->journal_path) != 0) {
        unlink(tmp_path);
        return -1;
    }
    return 0;
}

int ss_file_mark_journal_committed(FileState *state) {
    if (!state) {
        errno = EINVAL;
        return -1;
    }
    FILE *fp = fopen(state->journal_path, "r+b");
    if (!fp) {
        return -1;
    }
    char magic[4];
    if (fread(magic, 1, 4, fp) != 4 || memcmp(magic, "JNL1", 4) != 0) {
        fclose(fp);
        return -1;
    }
    uint8_t state_byte = SS_JOURNAL_COMMITTED;
    if (fseek(fp, 4, SEEK_SET) != 0) {
        fclose(fp);
        return -1;
    }
    if (fwrite(&state_byte, 1, 1, fp) != 1) {
        fclose(fp);
        return -1;
    }
    if (fflush(fp) != 0) {
        fclose(fp);
        return -1;
    }
    if (fsync(fileno(fp)) != 0) {
        fclose(fp);
        return -1;
    }
    fclose(fp);
    return 0;
}

int ss_file_clear_journal(FileState *state) {
    if (!state) {
        errno = EINVAL;
        return -1;
    }
    if (truncate_file(state->journal_path) != 0) {
        return -1;
    }
    return 0;
}

void ss_file_free_journal_record(SsJournalRecord *rec) {
    if (!rec) {
        return;
    }
    free(rec->before_bytes);
    rec->before_bytes = NULL;
    rec->before_size = 0;
}

static int read_entire_file(const char *path, uint8_t **out, size_t *out_len) {
    if (!path || !out || !out_len) {
        errno = EINVAL;
        return -1;
    }
    FILE *fp = fopen(path, "rb");
    if (!fp) {
        return -1;
    }
    if (fseek(fp, 0, SEEK_END) != 0) {
        fclose(fp);
        return -1;
    }
    long sz = ftell(fp);
    if (sz < 0) {
        fclose(fp);
        return -1;
    }
    if (fseek(fp, 0, SEEK_SET) != 0) {
        fclose(fp);
        return -1;
    }
    uint8_t *buf = malloc((size_t)sz);
    if (!buf && sz > 0) {
        fclose(fp);
        return -1;
    }
    if (sz > 0 && fread(buf, 1, (size_t)sz, fp) != (size_t)sz) {
        fclose(fp);
        free(buf);
        return -1;
    }
    fclose(fp);
    *out = buf;
    *out_len = (size_t)sz;
    return 0;
}

static int ensure_parent_dirs(const char *path) {
    (void)path;
    return 0;
}

static int write_full_file(const char *path, const char *data, size_t len) {
    int fd = open(path, O_CREAT | O_WRONLY | O_TRUNC, 0644);
    if (fd < 0) {
        return -1;
    }
    if (len > 0) {
        const char *ptr = data;
        size_t total = 0;
        while (total < len) {
            ssize_t wrote = write(fd, ptr + total, len - total);
            if (wrote <= 0) {
                close(fd);
                return -1;
            }
            total += (size_t)wrote;
        }
    }
    fsync(fd);
    close(fd);
    return 0;
}

static int parse_json_string(const char *json, const char *key, char *dst, size_t dst_len) {
    if (!json || !key || !dst || dst_len == 0) {
        return -1;
    }
    char pattern[128];
    snprintf(pattern, sizeof(pattern), "\"%s\"", key);
    const char *pos = strstr(json, pattern);
    if (!pos) {
        dst[0] = '\0';
        return -1;
    }
    pos += strlen(pattern);
    pos = strchr(pos, ':');
    if (!pos) {
        dst[0] = '\0';
        return -1;
    }
    pos++;
    while (*pos && isspace((unsigned char)*pos)) {
        pos++;
    }
    if (*pos != '"') {
        dst[0] = '\0';
        return -1;
    }
    pos++;
    size_t idx = 0;
    while (*pos && *pos != '"' && idx + 1 < dst_len) {
        dst[idx++] = *pos++;
    }
    dst[idx] = '\0';
    return 0;
}

static int parse_json_u64(const char *json, const char *key, uint64_t *out) {
    if (!json || !key || !out) {
        return -1;
    }
    char pattern[128];
    snprintf(pattern, sizeof(pattern), "\"%s\"", key);
    const char *pos = strstr(json, pattern);
    if (!pos) {
        return -1;
    }
    pos += strlen(pattern);
    pos = strchr(pos, ':');
    if (!pos) {
        return -1;
    }
    pos++;
    while (*pos && isspace((unsigned char)*pos)) {
        pos++;
    }
    errno = 0;
    unsigned long long value = strtoull(pos, NULL, 10);
    if (errno != 0) {
        return -1;
    }
    *out = (uint64_t)value;
    return 0;
}

static int parse_json_i64(const char *json, const char *key, int64_t *out) {
    if (!json || !key || !out) {
        return -1;
    }
    char pattern[128];
    snprintf(pattern, sizeof(pattern), "\"%s\"", key);
    const char *pos = strstr(json, pattern);
    if (!pos) {
        return -1;
    }
    pos += strlen(pattern);
    pos = strchr(pos, ':');
    if (!pos) {
        return -1;
    }
    pos++;
    while (*pos && isspace((unsigned char)*pos)) {
        pos++;
    }
    errno = 0;
    long long value = strtoll(pos, NULL, 10);
    if (errno != 0) {
        return -1;
    }
    *out = (int64_t)value;
    return 0;
}

static int open_or_create(const char *path, int flags, mode_t mode) {
    int fd = open(path, flags, mode);
    if (fd < 0 && errno == ENOENT) {
        fd = open(path, flags | O_CREAT, mode);
    }
    return fd;
}

static int safe_snprintf(char *dst, size_t len, const char *fmt, ...) {
    if (!dst || len == 0 || !fmt) {
        errno = EINVAL;
        return -1;
    }
    va_list ap;
    va_start(ap, fmt);
    int written = vsnprintf(dst, len, fmt, ap);
    va_end(ap);
    if (written < 0 || (size_t)written >= len) {
        errno = ENAMETOOLONG;
        return -1;
    }
    return 0;
}

int ss_file_create(FileManager *mgr, uint64_t file_id, const char *filename, const char *owner) {
    if (!mgr || !filename || !owner) {
        errno = EINVAL;
        return -1;
    }
    char dir[PATH_MAX];
    if (safe_snprintf(dir, sizeof(dir), "%s/%llu", mgr->config.data_root, (unsigned long long)file_id) != 0) {
        return -1;
    }
    struct stat st;
    if (stat(dir, &st) == 0) {
        errno = EEXIST;
        return -1;
    }
    if (ensure_directory(dir) != 0) {
        return -1;
    }
    char checkpoints[PATH_MAX];
    if (safe_snprintf(checkpoints, sizeof(checkpoints), "%s/checkpoints", dir) != 0) {
        return -1;
    }
    if (ensure_directory(checkpoints) != 0) {
        return -1;
    }
    char path[PATH_MAX];
    if (safe_snprintf(path, sizeof(path), "%s/original.txt", dir) != 0) {
        return -1;
    }
    int fd = open(path, O_CREAT | O_TRUNC | O_WRONLY, 0644);
    if (fd < 0) return -1;
    close(fd);
    if (safe_snprintf(path, sizeof(path), "%s/append.txt", dir) != 0) {
        return -1;
    }
    fd = open(path, O_CREAT | O_TRUNC | O_WRONLY, 0644);
    if (fd < 0) return -1;
    close(fd);
    if (safe_snprintf(path, sizeof(path), "%s/.idx", dir) != 0) {
        return -1;
    }
    fd = open(path, O_CREAT | O_TRUNC | O_WRONLY, 0644);
    if (fd < 0) return -1;
    close(fd);
    if (safe_snprintf(path, sizeof(path), "%s/.journal", dir) != 0) {
        return -1;
    }
    fd = open(path, O_CREAT | O_TRUNC | O_WRONLY, 0644);
    if (fd < 0) return -1;
    close(fd);

    FileState *state = ss_file_manager_get(mgr, file_id);
    if (!state) {
        return -1;
    }
    pthread_mutex_lock(&state->state_lock);
    file_state_clear_sentences(state);
    state->loaded = 1;
    state->next_sentence_id = 1;
    time_t now = time(NULL);
    SsFileMetadata meta = {
        .file_id = file_id,
        .size_bytes = 0,
        .word_count = 0,
        .char_count = 0,
        .created_unix = now,
        .updated_unix = now,
        .last_access_unix = now,
        .version = 1,
    };
    snprintf(meta.filename, sizeof(meta.filename), "%s", filename);
    snprintf(meta.owner, sizeof(meta.owner), "%s", owner);
    state->metadata = meta;
    int rc = ss_file_snapshot_idx(state);
    if (rc == 0) {
        rc = ss_file_save_metadata(state);
    }
    pthread_mutex_unlock(&state->state_lock);
    return rc;
}

int ss_file_delete(FileManager *mgr, uint64_t file_id) {
    if (!mgr) {
        errno = EINVAL;
        return -1;
    }
    char dir[PATH_MAX];
    if (safe_snprintf(dir, sizeof(dir), "%s/%llu", mgr->config.data_root, (unsigned long long)file_id) != 0) {
        return -1;
    }
    int rc = remove_directory_recursive(dir);
    if (rc == 0) {
        file_manager_remove_entry(mgr, file_id);
    }
    return rc;
}

int ss_file_list_metadata(FileManager *mgr, SsFileMetadata **metas_out, size_t *count_out) {
    if (!mgr || !metas_out || !count_out) {
        errno = EINVAL;
        return -1;
    }
    DIR *dir = opendir(mgr->config.data_root);
    if (!dir) {
        return -1;
    }
    SsFileMetadata *metas = NULL;
    size_t count = 0;
    size_t capacity = 0;
    struct dirent *entry;
    while ((entry = readdir(dir)) != NULL) {
        if (!name_is_digits(entry->d_name)) {
            continue;
        }
        char subdir[PATH_MAX];
        if (safe_snprintf(subdir, sizeof(subdir), "%s/%s", mgr->config.data_root, entry->d_name) != 0) {
            continue;
        }
        struct stat st;
        if (stat(subdir, &st) != 0 || !S_ISDIR(st.st_mode)) {
            continue;
        }
        uint64_t file_id = strtoull(entry->d_name, NULL, 10);
        FileState *state = ss_file_manager_get(mgr, file_id);
        if (!state) {
            continue;
        }
        pthread_mutex_lock(&state->state_lock);
        if (ss_file_load_metadata(state) != 0) {
            pthread_mutex_unlock(&state->state_lock);
            continue;
        }
        SsFileMetadata meta = state->metadata;
        pthread_mutex_unlock(&state->state_lock);
        if (count == capacity) {
            size_t new_cap = capacity ? capacity * 2 : 8;
            SsFileMetadata *tmp = realloc(metas, new_cap * sizeof(SsFileMetadata));
            if (!tmp) {
                free(metas);
                closedir(dir);
                return -1;
            }
            metas = tmp;
            capacity = new_cap;
        }
        metas[count++] = meta;
    }
    closedir(dir);
    *metas_out = metas;
    *count_out = count;
    return 0;
}

int ss_file_compact(struct SsContext *ctx, FileManager *mgr, uint64_t file_id) {
    if (!ctx || !mgr) {
        errno = EINVAL;
        return -1;
    }
    if (ss_sentence_lock_has_file(ctx, file_id)) {
        errno = EBUSY;
        return -1;
    }
    FileState *state = ss_file_manager_get(mgr, file_id);
    if (!state) {
        return -1;
    }
    if (ss_file_state_ensure_loaded(state) != 0) {
        return -1;
    }
    pthread_rwlock_wrlock(&state->guard);
    if (state->append_size == 0) {
        pthread_rwlock_unlock(&state->guard);
        return 0;
    }
    char *data = NULL;
    size_t len = 0;
    if (ss_file_materialize(state, &data, &len) != 0) {
        pthread_rwlock_unlock(&state->guard);
        return -1;
    }
    if (write_full_file(state->original_path, data, len) != 0) {
        free(data);
        pthread_rwlock_unlock(&state->guard);
        return -1;
    }
    free(data);
    if (truncate(state->append_path, 0) != 0) {
        pthread_rwlock_unlock(&state->guard);
        return -1;
    }
    state->append_size = 0;
    file_state_clear_sentences(state);
    if (ss_file_rebuild_from_original(state) != 0) {
        pthread_rwlock_unlock(&state->guard);
        return -1;
    }
    uint64_t words = 0;
    uint64_t chars = 0;
    uint64_t bytes = 0;
    ss_file_recompute_counts(state, &words, &chars, &bytes);
    state->metadata.word_count = words;
    state->metadata.char_count = chars;
    state->metadata.size_bytes = bytes;
    state->metadata.updated_unix = time(NULL);
    state->metadata.last_access_unix = state->metadata.updated_unix;
    ss_file_save_metadata(state);
    ss_file_snapshot_idx(state);
    pthread_rwlock_unlock(&state->guard);
    return 0;
}

int ss_file_touch_last_access(FileState *state) {
    if (!state) {
        errno = EINVAL;
        return -1;
    }
    pthread_rwlock_wrlock(&state->guard);
    state->metadata.last_access_unix = time(NULL);
    int rc = ss_file_save_metadata(state);
    pthread_rwlock_unlock(&state->guard);
    return rc;
}

static int ensure_directory(const char *path) {
    if (!path) {
        errno = EINVAL;
        return -1;
    }
    if (mkdir(path, 0755) != 0) {
        if (errno == EEXIST) {
            struct stat st;
            if (stat(path, &st) == 0 && S_ISDIR(st.st_mode)) {
                return 0;
            }
        }
        return -1;
    }
    return 0;
}

static int remove_directory_recursive(const char *path) {
    DIR *dir = opendir(path);
    if (!dir) {
        return -1;
    }
    struct dirent *entry;
    while ((entry = readdir(dir)) != NULL) {
        if (strcmp(entry->d_name, ".") == 0 || strcmp(entry->d_name, "..") == 0) {
            continue;
        }
        char child[PATH_MAX];
        if (safe_snprintf(child, sizeof(child), "%s/%s", path, entry->d_name) != 0) {
            closedir(dir);
            return -1;
        }
        struct stat st;
        if (stat(child, &st) != 0) {
            closedir(dir);
            return -1;
        }
        if (S_ISDIR(st.st_mode)) {
            if (remove_directory_recursive(child) != 0) {
                closedir(dir);
                return -1;
            }
        } else {
            if (unlink(child) != 0) {
                closedir(dir);
                return -1;
            }
        }
    }
    closedir(dir);
    return rmdir(path);
}

static int name_is_digits(const char *name) {
    if (!name || !*name) {
        return 0;
    }
    for (const char *p = name; *p; ++p) {
        if (*p < '0' || *p > '9') {
            return 0;
        }
    }
    return 1;
}
