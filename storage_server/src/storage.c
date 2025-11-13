#include "ss/storage.h"
#include "ss/journal.h"

#include "ss/piece_tree.h"
#include "ss/util.h"
#include "ss/pb.h"

#include <ctype.h>
#include <dirent.h>
#include <sys/statvfs.h>
#include <stdarg.h>

static int safe_snprintf(char *buf, size_t size, const char *fmt, ...) {
    va_list ap;
    va_start(ap, fmt);
    int n = vsnprintf(buf, size, fmt, ap);
    va_end(ap);
    if (n < 0 || (size_t)n >= size) {
        return -1;
    }
    return 0;
}

static bool is_numeric_dir(const char *name) {
    if (!name || !*name) return false;
    for (const char *p = name; *p; ++p) {
        if (!isdigit((unsigned char)*p)) {
            return false;
        }
    }
    return true;
}

static void ss_file_free(ss_file_t *file) {
    if (!file) return;
    if (file->tree) {
        ss_piece_tree_destroy(file->tree);
    }
    pthread_rwlock_destroy(&file->guard);
    free(file);
}

static size_t bucket_for(uint64_t file_id) {
    return file_id % SS_FILE_BUCKETS;
}

static ss_file_entry_t *find_entry(ss_storage_t *store, uint64_t file_id) {
    size_t idx = bucket_for(file_id);
    ss_file_entry_t *cur = store->files[idx];
    while (cur) {
        if (cur->file_id == file_id) {
            return cur;
        }
        cur = cur->next;
    }
    return NULL;
}

static ss_file_entry_t *create_entry(uint64_t file_id, ss_file_t *file) {
    ss_file_entry_t *entry = calloc(1, sizeof(ss_file_entry_t));
    if (!entry) {
        return NULL;
    }
    entry->file_id = file_id;
    entry->file = file;
    return entry;
}

static void ss_storage_evict_cache(ss_storage_t *store, uint64_t file_id) {
    pthread_rwlock_wrlock(&store->files_lock);
    size_t idx = bucket_for(file_id);
    ss_file_entry_t *prev = NULL;
    ss_file_entry_t *cur = store->files[idx];
    while (cur) {
        if (cur->file_id == file_id) {
            if (prev) {
                prev->next = cur->next;
            } else {
                store->files[idx] = cur->next;
            }
            ss_file_free(cur->file);
            free(cur);
            break;
        }
        prev = cur;
        cur = cur->next;
    }
    pthread_rwlock_unlock(&store->files_lock);
}

static int ensure_global_files(ss_storage_t *store) {
    if (ss_mkdir_p(store->config.data_root, 0755) != 0) {
        return -1;
    }
    if (ss_mkdir_p(store->config.data_root, 0755) != 0) {
        return -1;
    }
    char path[SS_MAX_PATH];
    if (safe_snprintf(path, sizeof(path), "%s/%s", store->config.data_root, SS_LOG_DIR) != 0) {
        return -1;
    }
    if (ss_mkdir_p(path, 0755) != 0) {
        return -1;
    }
    // files.json
    struct stat st;
    if (stat(store->files_json_path, &st) != 0) {
        const char *empty = "{\"files\":[]}\n";
        if (ss_write_file_atomic(store->files_json_path, empty, strlen(empty), 0644) != 0) {
            return -1;
        }
    }
    if (stat(store->server_meta_path, &st) != 0) {
        const char *empty = "{\"server_id\":0,\"free_bytes\":0,\"files_count\":0,\"busy\":0}\n";
        if (ss_write_file_atomic(store->server_meta_path, empty, strlen(empty), 0644) != 0) {
            return -1;
        }
    }
    return 0;
}

static int json_extract_u64(const char *json, const char *key, uint64_t *out) {
    char pattern[128];
    snprintf(pattern, sizeof(pattern), "\"%s\":", key);
    const char *pos = strstr(json, pattern);
    if (!pos) return -1;
    pos += strlen(pattern);
    while (*pos == ' ' || *pos == '\t') pos++;
    char *endptr = NULL;
    errno = 0;
    uint64_t value = strtoull(pos, &endptr, 10);
    if (errno != 0) return -1;
    *out = value;
    return 0;
}

static int json_extract_i64(const char *json, const char *key, int64_t *out) {
    char pattern[128];
    snprintf(pattern, sizeof(pattern), "\"%s\":", key);
    const char *pos = strstr(json, pattern);
    if (!pos) return -1;
    pos += strlen(pattern);
    while (*pos == ' ' || *pos == '\t') pos++;
    char *endptr = NULL;
    errno = 0;
    int64_t value = strtoll(pos, &endptr, 10);
    if (errno != 0) return -1;
    *out = value;
    return 0;
}

static int json_extract_string(const char *json, const char *key, char *out, size_t out_len) {
    char pattern[128];
    snprintf(pattern, sizeof(pattern), "\"%s\":\"", key);
    const char *pos = strstr(json, pattern);
    if (!pos) return -1;
    pos += strlen(pattern);
    const char *end = strchr(pos, '"');
    if (!end) return -1;
    size_t len = (size_t)(end - pos);
    if (len >= out_len) {
        len = out_len - 1;
    }
    memcpy(out, pos, len);
    out[len] = '\0';
    return 0;
}

static int ss_storage_load_metadata_by_id(ss_storage_t *store, uint64_t file_id, ss_file_metadata_t *out_meta) {
    if (!store || !out_meta) return -1;
    ss_file_t temp = {0};
    temp.file_id = file_id;
    if (safe_snprintf(temp.path, sizeof(temp.path), "%s/%" PRIu64, store->config.data_root, file_id) != 0) {
        return -1;
    }
    if (ss_storage_load_metadata(store, &temp) != 0) {
        return -1;
    }
    *out_meta = temp.meta;
    return 0;
}

static int ss_storage_collect_metadata(ss_storage_t *store, ss_file_metadata_t **out_array, size_t *out_count) {
    if (!store || !out_array || !out_count) return -1;
    DIR *dir = opendir(store->config.data_root);
    if (!dir) return -1;
    ss_file_metadata_t *list = NULL;
    size_t count = 0;
    size_t cap = 0;
    struct dirent *entry;
    while ((entry = readdir(dir)) != NULL) {
        if (strcmp(entry->d_name, ".") == 0 || strcmp(entry->d_name, "..") == 0) continue;
        if (!is_numeric_dir(entry->d_name)) continue;
        uint64_t file_id = strtoull(entry->d_name, NULL, 10);
        ss_file_metadata_t meta;
        if (ss_storage_load_metadata_by_id(store, file_id, &meta) != 0) {
            continue;
        }
        if (count == cap) {
            size_t new_cap = cap ? cap * 2 : 8;
            ss_file_metadata_t *tmp = realloc(list, new_cap * sizeof(*tmp));
            if (!tmp) {
                free(list);
                closedir(dir);
                return -1;
            }
            list = tmp;
            cap = new_cap;
        }
        list[count++] = meta;
    }
    closedir(dir);
    *out_array = list;
    *out_count = count;
    return 0;
}

static int ss_storage_write_manifest(ss_storage_t *store) {
    ss_file_metadata_t *list = NULL;
    size_t count = 0;
    if (ss_storage_collect_metadata(store, &list, &count) != 0) {
        return -1;
    }
    ss_pb_writer_t writer;
    if (ss_pb_writer_init(&writer, 256) != 0) {
        free(list);
        return -1;
    }
    ss_pb_write_bytes(&writer, "{\"files\":[", 11);
    for (size_t i = 0; i < count; ++i) {
        if (i > 0) {
            ss_pb_write_bytes(&writer, ",", 1);
        }
        char buf[512];
        int n = snprintf(buf, sizeof(buf),
                         "{\"file_id\":%" PRIu64 ",\"filename\":\"%s\",\"owner\":\"%s\"}",
                         list[i].file_id, list[i].filename, list[i].owner);
        if (n < 0 || (size_t)n >= sizeof(buf)) {
            free(list);
            ss_pb_writer_free(&writer);
            return -1;
        }
        ss_pb_write_bytes(&writer, buf, (size_t)n);
    }
    ss_pb_write_bytes(&writer, "]}\n", 3);
    pthread_mutex_lock(&store->manifest_lock);
    int rc = ss_write_file_atomic(store->files_json_path, writer.data, writer.len, 0644);
    pthread_mutex_unlock(&store->manifest_lock);
    free(list);
    ss_pb_writer_free(&writer);
    return rc;
}

static int remove_dir_recursive(const char *path) {
    DIR *dir = opendir(path);
    if (!dir) {
        if (errno == ENOTDIR) {
            return unlink(path);
        }
        return -1;
    }
    struct dirent *entry;
    while ((entry = readdir(dir)) != NULL) {
        if (strcmp(entry->d_name, ".") == 0 || strcmp(entry->d_name, "..") == 0) continue;
        char child[SS_MAX_PATH];
        if (safe_snprintf(child, sizeof(child), "%s/%s", path, entry->d_name) != 0) {
            closedir(dir);
            return -1;
        }
        struct stat st;
        if (lstat(child, &st) != 0) {
            closedir(dir);
            return -1;
        }
        if (S_ISDIR(st.st_mode)) {
            if (remove_dir_recursive(child) != 0) {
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

static int file_init_tree(ss_file_t *file);

static int rebuild_tree_from_original_internal(ss_storage_t *store, ss_file_t *file) {
    char orig_path[SS_MAX_PATH];
    if (safe_snprintf(orig_path, sizeof(orig_path), "%s/original.txt", file->path) != 0) {
        return -1;
    }
    int fd = open(orig_path, O_RDONLY | O_CREAT, 0644);
    if (fd < 0) return -1;
    struct stat st;
    if (fstat(fd, &st) != 0) {
        close(fd);
        return -1;
    }
    size_t len = st.st_size;
    char *buf = malloc(len + 1);
    if (!buf) {
        close(fd);
        return -1;
    }
    ssize_t read_total = 0;
    while ((size_t)read_total < len) {
        ssize_t n = read(fd, buf + read_total, len - read_total);
        if (n < 0) {
            if (errno == EINTR) continue;
            free(buf);
            close(fd);
            return -1;
        }
        if (n == 0) break;
        read_total += n;
    }
    close(fd);
    buf[read_total] = '\0';
    if (file_init_tree(file) != 0) {
        free(buf);
        return -1;
    }
    ss_piece_tree_reset(file->tree);
    uint64_t sentence_start = 0;
    size_t count = 0;
    for (size_t i = 0; i < (size_t)read_total; ++i) {
        char c = buf[i];
        bool is_delim = (c == '.' || c == '!' || c == '?');
        if (is_delim) {
            ss_piece_t piece = {.buf = SS_BUF_ORIGINAL, .start = sentence_start, .end = i};
            if (ss_piece_tree_insert_at(file->tree, count + 1, &piece, 1) != 0) {
                free(buf);
                return -1;
            }
            count++;
            sentence_start = i + 1;
        }
    }
    if (sentence_start < (size_t)read_total) {
        ss_piece_t piece = {.buf = SS_BUF_ORIGINAL, .start = sentence_start, .end = (size_t)read_total - 1};
        if (ss_piece_tree_insert_at(file->tree, count + 1, &piece, 1) != 0) {
            free(buf);
            return -1;
        }
    }
    free(buf);
    file->tree_loaded = true;
    ss_piece_tree_set_next_id(file->tree, ss_piece_tree_size(file->tree) + 1);
    if (ss_storage_save_ptree(store, file) != 0) {
        return -1;
    }
    char append_path[SS_MAX_PATH];
    if (safe_snprintf(append_path, sizeof(append_path), "%s/append.txt", file->path) != 0) {
        return -1;
    }
    int append_fd = open(append_path, O_WRONLY | O_TRUNC | O_CREAT, 0644);
    if (append_fd >= 0) {
        ss_fsync_fd(append_fd);
        close(append_fd);
    }
    return 0;
}

int ss_storage_load_metadata(ss_storage_t *store, ss_file_t *file) {
    if (!store || !file) return -1;
    char path[SS_MAX_PATH];
    if (safe_snprintf(path, sizeof(path), "%s/.metadata", file->path) != 0) {
        return -1;
    }
    char *buf = NULL;
    size_t len = 0;
    if (ss_read_file(path, &buf, &len) != 0) {
        free(buf);
        return -1;
    }
    ss_file_metadata_t meta = {0};
    if (json_extract_u64(buf, "file_id", &meta.file_id) != 0) goto fail;
    json_extract_string(buf, "filename", meta.filename, sizeof(meta.filename));
    json_extract_string(buf, "owner", meta.owner, sizeof(meta.owner));
    json_extract_u64(buf, "size_bytes", &meta.size_bytes);
    json_extract_u64(buf, "word_count", &meta.word_count);
    json_extract_u64(buf, "char_count", &meta.char_count);
    json_extract_i64(buf, "created_unix", &meta.created_unix);
    json_extract_i64(buf, "updated_unix", &meta.updated_unix);
    json_extract_i64(buf, "last_access_unix", &meta.last_access_unix);
    json_extract_u64(buf, "version", &meta.version);
    file->meta = meta;
    free(buf);
    return 0;
fail:
    free(buf);
    return -1;
}

int ss_storage_save_metadata(ss_storage_t *store, ss_file_t *file) {
    if (!store || !file) return -1;
    char path[SS_MAX_PATH];
    if (safe_snprintf(path, sizeof(path), "%s/.metadata", file->path) != 0) {
        return -1;
    }
    char buf[1024];
    int n = snprintf(buf, sizeof(buf),
                     "{\"file_id\":%" PRIu64 ",\"filename\":\"%s\",\"owner\":\"%s\","
                     "\"size_bytes\":%" PRIu64 ",\"word_count\":%" PRIu64 ",\"char_count\":%" PRIu64 ","
                     "\"created_unix\":%" PRIi64 ",\"updated_unix\":%" PRIi64 ",\"last_access_unix\":%" PRIi64 ","
                     "\"version\":%" PRIu64 "}\n",
                     file->meta.file_id, file->meta.filename, file->meta.owner, file->meta.size_bytes,
                     file->meta.word_count, file->meta.char_count, file->meta.created_unix,
                     file->meta.updated_unix, file->meta.last_access_unix, file->meta.version);
    if (n < 0 || (size_t)n >= sizeof(buf)) {
        return -1;
    }
    return ss_write_file_atomic(path, buf, (size_t)n, 0644);
}

static int file_init_tree(ss_file_t *file) {
    if (!file->tree) {
        file->tree = ss_piece_tree_create();
        if (!file->tree) return -1;
        ss_piece_tree_set_next_id(file->tree, file->next_node_id ? file->next_node_id : 1);
    }
    return 0;
}

int ss_storage_load_ptree(ss_storage_t *store, ss_file_t *file) {
    (void)store;
    if (!file) return -1;
    if (file_init_tree(file) != 0) {
        return -1;
    }
    char path[SS_MAX_PATH];
    if (safe_snprintf(path, sizeof(path), "%s/.ptree", file->path) != 0) {
        return -1;
    }
    int fd = open(path, O_RDONLY);
    if (fd < 0) {
        return -1;
    }
    struct {
        char magic[4];
        uint64_t nodes;
    } header;
    ssize_t r = read(fd, &header, sizeof(header));
    if (r != sizeof(header) || memcmp(header.magic, "PT01", 4) != 0) {
        close(fd);
        return -1;
    }
    ss_piece_tree_reset(file->tree);
    for (uint64_t i = 0; i < header.nodes; ++i) {
        struct {
            uint8_t buf;
            uint64_t start;
            uint64_t end;
        } disk_piece;
        ssize_t nr = read(fd, &disk_piece, sizeof(disk_piece));
        if (nr != sizeof(disk_piece)) {
            close(fd);
            return -1;
        }
        ss_piece_t piece = {
            .buf = disk_piece.buf,
            .start = disk_piece.start,
            .end = disk_piece.end,
        };
        if (ss_piece_tree_insert_at(file->tree, i + 1, &piece, 1) != 0) {
            close(fd);
            return -1;
        }
    }
    file->tree_loaded = true;
    ss_piece_tree_set_next_id(file->tree, header.nodes + 1);
    close(fd);
    return 0;
}

struct ptree_write_ctx {
    int fd;
    int error;
};

static int write_visit(ss_ptree_node_t *node, void *arg) {
    struct ptree_write_ctx *ctx = arg;
    struct {
        uint8_t buf;
        uint64_t start;
        uint64_t end;
    } disk_piece = {.buf = node->piece.buf, .start = node->piece.start, .end = node->piece.end};
    if (write(ctx->fd, &disk_piece, sizeof(disk_piece)) != (ssize_t)sizeof(disk_piece)) {
        ctx->error = -1;
        return -1;
    }
    return 0;
}

static int save_ptree_locked(ss_file_t *file) {
    if (!file || !file->tree) return -1;
    char path[SS_MAX_PATH];
    if (safe_snprintf(path, sizeof(path), "%s/.ptree", file->path) != 0) {
        return -1;
    }
    int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) return -1;
    struct {
        char magic[4];
        uint64_t nodes;
    } header;
    memcpy(header.magic, "PT01", 4);
    header.nodes = ss_piece_tree_size(file->tree);
    if (write(fd, &header, sizeof(header)) != (ssize_t)sizeof(header)) {
        close(fd);
        return -1;
    }
    struct ptree_write_ctx ctx = {.fd = fd, .error = 0};
    if (ss_piece_tree_inorder(file->tree, write_visit, &ctx) != 0) {
        close(fd);
        return -1;
    }
    if (ss_fsync_fd(fd) != 0) {
        close(fd);
        return -1;
    }
    close(fd);
    return 0;
}

int ss_storage_save_ptree(ss_storage_t *store, ss_file_t *file) {
    (void)store;
    return save_ptree_locked(file);
}

static int load_file_structure(ss_storage_t *store, ss_file_t *file) {
    if (ss_storage_load_metadata(store, file) != 0) {
        return -1;
    }
    if (ss_storage_load_ptree(store, file) != 0) {
        if (rebuild_tree_from_original_internal(store, file) != 0) {
            return -1;
        }
    } else {
        file->tree_loaded = true;
    }
    return 0;
}

static int ensure_tree_loaded(ss_storage_t *store, ss_file_t *file) {
    if (!file->tree_loaded) {
        if (ss_storage_load_ptree(store, file) != 0) {
            return -1;
        }
        file->tree_loaded = true;
    }
    return 0;
}

struct mat_ctx {
    int orig_fd;
    int append_fd;
    char *buf;
    size_t len;
    size_t cap;
};

static int ensure_buf(struct mat_ctx *ctx, size_t extra) {
    if (ctx->len + extra <= ctx->cap) return 0;
    size_t new_cap = ctx->cap == 0 ? 4096 : ctx->cap * 2;
    while (new_cap < ctx->len + extra) new_cap *= 2;
    char *tmp = realloc(ctx->buf, new_cap);
    if (!tmp) return -1;
    ctx->buf = tmp;
    ctx->cap = new_cap;
    return 0;
}

static int read_into_buffer(struct mat_ctx *ctx, int fd, uint64_t start, uint64_t end) {
    if (end < start) return 0;
    size_t len = (size_t)(end - start + 1);
    if (ensure_buf(ctx, len) != 0) return -1;
    size_t offset = 0;
    while (offset < len) {
        ssize_t n = pread(fd, ctx->buf + ctx->len + offset, len - offset, (off_t)(start + offset));
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (n == 0) {
            return -1;
        }
        offset += (size_t)n;
    }
    ctx->len += offset;
    return 0;
}

static int mat_visit(ss_ptree_node_t *node, void *arg) {
    struct mat_ctx *ctx = arg;
    int fd = node->piece.buf == SS_BUF_ORIGINAL ? ctx->orig_fd : ctx->append_fd;
    if (fd < 0) return -1;
    return read_into_buffer(ctx, fd, node->piece.start, node->piece.end);
}

int ss_storage_materialize(ss_storage_t *store, ss_file_t *file, char **out_buf, size_t *out_len) {
    if (!store || !file || !out_buf || !out_len) return -1;
    if (ensure_tree_loaded(store, file) != 0) {
        return -1;
    }
    char orig_path[SS_MAX_PATH];
    char append_path[SS_MAX_PATH];
    if (safe_snprintf(orig_path, sizeof(orig_path), "%s/original.txt", file->path) != 0 ||
        safe_snprintf(append_path, sizeof(append_path), "%s/append.txt", file->path) != 0) {
        return -1;
    }
    int orig_fd = open(orig_path, O_RDONLY);
    int append_fd = open(append_path, O_RDONLY | O_CREAT, 0644);
    if (orig_fd < 0 || append_fd < 0) {
        if (orig_fd >= 0) close(orig_fd);
        if (append_fd >= 0) close(append_fd);
        return -1;
    }
    struct mat_ctx ctx = {.orig_fd = orig_fd, .append_fd = append_fd, .buf = NULL, .len = 0, .cap = 0};
    if (file->tree && ss_piece_tree_size(file->tree) > 0) {
        if (ss_piece_tree_inorder(file->tree, mat_visit, &ctx) != 0) {
            free(ctx.buf);
            close(orig_fd);
            close(append_fd);
            return -1;
        }
    } else {
        struct stat st;
        if (fstat(orig_fd, &st) == 0 && st.st_size > 0) {
            if (ensure_buf(&ctx, st.st_size) == 0) {
                if (read(orig_fd, ctx.buf, st.st_size) != st.st_size) {
                    free(ctx.buf);
                    close(orig_fd);
                    close(append_fd);
                    return -1;
                }
                ctx.len = st.st_size;
            }
        }
    }
    close(orig_fd);
    close(append_fd);
    *out_buf = ctx.buf ? ctx.buf : calloc(1, 1);
    *out_len = ctx.len;
    return 0;
}

int ss_storage_read_sentence(ss_storage_t *store, ss_file_t *file, ss_ptree_node_t *node, char **out_buf,
                             size_t *out_len) {
    (void)store;
    if (!file || !node || !out_buf || !out_len) return -1;
    const char *suffix = (node->piece.buf == SS_BUF_ORIGINAL) ? "original.txt" : "append.txt";
    char path[SS_MAX_PATH];
    if (safe_snprintf(path, sizeof(path), "%s/%s", file->path, suffix) != 0) {
        return -1;
    }
    int fd = open(path, O_RDONLY | O_CREAT, 0644);
    if (fd < 0) return -1;
    if (node->piece.end < node->piece.start) {
        close(fd);
        *out_buf = calloc(1, 1);
        *out_len = 0;
        return 0;
    }
    size_t len = (size_t)(node->piece.end - node->piece.start + 1);
    char *buf = malloc(len + 1);
    if (!buf) {
        close(fd);
        return -1;
    }
    size_t offset = 0;
    while (offset < len) {
        ssize_t n = pread(fd, buf + offset, len - offset, (off_t)(node->piece.start + offset));
        if (n < 0) {
            if (errno == EINTR) continue;
            free(buf);
            close(fd);
            return -1;
        }
        if (n == 0) break;
        offset += (size_t)n;
    }
    close(fd);
    buf[offset] = '\0';
    *out_buf = buf;
    *out_len = offset;
    return 0;
}

static int storage_update_metadata(ss_storage_t *store, ss_file_t *file) {
    char *buf = NULL;
    size_t len = 0;
    if (ss_storage_materialize(store, file, &buf, &len) != 0) {
        free(buf);
        return -1;
    }
    uint64_t words = 0;
    bool in_word = false;
    for (size_t i = 0; i < len; ++i) {
        if (buf[i] != ' ') {
            if (!in_word) {
                words++;
                in_word = true;
            }
        } else {
            in_word = false;
        }
    }
    file->meta.size_bytes = len;
    file->meta.char_count = len;
    file->meta.word_count = words;
    free(buf);
    return 0;
}

static int write_checkpoint_file(const char *path, const char *data, size_t len) {
    int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) return -1;
    size_t written = 0;
    while (written < len) {
        ssize_t n = write(fd, data + written, len - written);
        if (n < 0) {
            if (errno == EINTR) continue;
            close(fd);
            return -1;
        }
        written += (size_t)n;
    }
    if (ss_fsync_fd(fd) != 0) {
        close(fd);
        return -1;
    }
    close(fd);
    return 0;
}

static int ensure_checkpoint_dir(ss_file_t *file, char *out_path, size_t out_len) {
    if (safe_snprintf(out_path, out_len, "%s/checkpoints", file->path) != 0) {
        return -1;
    }
    if (ss_mkdir_p(out_path, 0755) != 0) {
        struct stat st;
        if (stat(out_path, &st) != 0 || !S_ISDIR(st.st_mode)) {
            return -1;
        }
    }
    return 0;
}

static bool is_valid_tag_char(char c) {
    return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-' ||
           c == '.';
}

static int validate_tag(const char *tag) {
    if (!tag || !*tag) return -1;
    size_t len = strlen(tag);
    if (len > 128) return -1;
    if (strcmp(tag, ".") == 0 || strcmp(tag, "..") == 0) return -1;
    for (size_t i = 0; i < len; ++i) {
        if (!is_valid_tag_char(tag[i])) return -1;
    }
    return 0;
}

static int get_journal_path(ss_file_t *file, char *path, size_t len) {
    return safe_snprintf(path, len, "%s/.journal", file->path);
}

static int write_empty_journal(const char *path) {
    int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) return -1;
    uint8_t header[8] = {'J', 'N', 'L', '1', SS_JNL_EMPTY, 0, 0, 0};
    if (write(fd, header, sizeof(header)) != (ssize_t)sizeof(header)) {
        close(fd);
        return -1;
    }
    if (ss_fsync_fd(fd) != 0) {
        close(fd);
        return -1;
    }
    close(fd);
    return 0;
}

static int append_sentences_to_file(int fd, const char *text, size_t text_len, ss_piece_t **pieces_out,
                                    uint32_t *piece_count_out, uint64_t *final_size_out) {
    if (!pieces_out || !piece_count_out || !final_size_out) return -1;
    off_t cursor = lseek(fd, 0, SEEK_END);
    if (cursor < 0) return -1;
    typedef struct {
        size_t start;
        size_t len;
    } chunk_t;
    chunk_t *chunks = NULL;
    size_t chunk_cap = 0;
    size_t chunk_count = 0;
    size_t sentence_start = 0;
    for (size_t i = 0; i < text_len; ++i) {
        char c = text[i];
        bool delim = (c == '.' || c == '!' || c == '?');
        if (delim) {
            size_t len = i + 1 - sentence_start;
            if (len > 0) {
                if (chunk_count == chunk_cap) {
                    size_t new_cap = chunk_cap == 0 ? 4 : chunk_cap * 2;
                    chunk_t *tmp = realloc(chunks, new_cap * sizeof(*tmp));
                    if (!tmp) {
                        free(chunks);
                        return -1;
                    }
                    chunks = tmp;
                    chunk_cap = new_cap;
                }
                chunks[chunk_count++] = (chunk_t){.start = sentence_start, .len = len};
            }
            sentence_start = i + 1;
        }
    }
    if (sentence_start < text_len) {
        size_t len = text_len - sentence_start;
        if (chunk_count == chunk_cap) {
            size_t new_cap = chunk_cap == 0 ? 4 : chunk_cap * 2;
            chunk_t *tmp = realloc(chunks, new_cap * sizeof(*tmp));
            if (!tmp) {
                free(chunks);
                return -1;
            }
            chunks = tmp;
            chunk_cap = new_cap;
        }
        chunks[chunk_count++] = (chunk_t){.start = sentence_start, .len = len};
    }
    ss_piece_t *pieces = NULL;
    if (chunk_count > 0) {
        pieces = calloc(chunk_count, sizeof(*pieces));
        if (!pieces) {
            free(chunks);
            return -1;
        }
    }
    off_t current = cursor;
    for (size_t i = 0; i < chunk_count; ++i) {
        const chunk_t *chunk = &chunks[i];
        if (chunk->len == 0) continue;
        if (write(fd, text + chunk->start, chunk->len) != (ssize_t)chunk->len) {
            free(chunks);
            free(pieces);
            return -1;
        }
        pieces[i].buf = SS_BUF_APPEND;
        pieces[i].start = (uint64_t)current;
        pieces[i].end = (uint64_t)(current + chunk->len - 1);
        current += chunk->len;
    }
    if (ss_fsync_fd(fd) != 0) {
        free(chunks);
        free(pieces);
        return -1;
    }
    free(chunks);
    *pieces_out = pieces;
    *piece_count_out = (uint32_t)chunk_count;
    *final_size_out = (uint64_t)current;
    return 0;
}

int ss_storage_write_commit(ss_storage_t *store, ss_file_t *file, ss_write_session_t *session, const char *text,
                            size_t text_len, uint64_t user_id, uint64_t *new_version_out) {
    if (!store || !file || !session || !text) return -1;
    ss_ptree_node_t *anchor = session->anchor_node;
    if (!anchor) {
        anchor = ss_piece_tree_find(file->tree, session->sentence_id);
    }
    if (!anchor) return -1;
    uint64_t rank = 0;
    if (ss_piece_tree_rank(file->tree, anchor, &rank) != 0) return -1;
    char append_path[SS_MAX_PATH];
    if (safe_snprintf(append_path, sizeof(append_path), "%s/append.txt", file->path) != 0) {
        return -1;
    }
    int append_fd = open(append_path, O_WRONLY | O_CREAT, 0644);
    if (append_fd < 0) {
        return -1;
    }
    ss_piece_t *new_pieces = NULL;
    uint32_t new_piece_count = 0;
    uint64_t append_size = 0;
    if (append_sentences_to_file(append_fd, text, text_len, &new_pieces, &new_piece_count, &append_size) != 0) {
        close(append_fd);
        return -1;
    }
    close(append_fd);
    char journal_path[SS_MAX_PATH];
    if (get_journal_path(file, journal_path, sizeof(journal_path)) != 0) {
        free(new_pieces);
        return -1;
    }
    ss_journal_record_t record = {
        .state = SS_JNL_PREPARED,
        .file_id = file->file_id,
        .prior_version = file->meta.version,
        .ts_unix = (int64_t)ss_now_sec(),
        .uid = user_id,
        .k = rank,
        .before_piece = anchor->piece,
        .after_count = new_piece_count,
        .append_size_at_commit = append_size,
    };
    if (new_piece_count > 0) {
        record.after_pieces = calloc(new_piece_count, sizeof(ss_disk_piece_t));
        if (!record.after_pieces) {
            free(new_pieces);
            return -1;
        }
        for (uint32_t i = 0; i < new_piece_count; ++i) {
            record.after_pieces[i].buf = new_pieces[i].buf;
            record.after_pieces[i].start = new_pieces[i].start;
            record.after_pieces[i].end = new_pieces[i].end;
        }
    }
    if (ss_journal_write(journal_path, &record) != 0) {
        free(record.after_pieces);
        free(new_pieces);
        return -1;
    }
    if (ss_piece_tree_replace(file->tree, anchor->node_id, new_pieces, new_piece_count, NULL) != 0) {
        free(record.after_pieces);
        free(new_pieces);
        return -1;
    }
    free(new_pieces);
    file->meta.version += 1;
    int64_t now = (int64_t)ss_now_sec();
    file->meta.updated_unix = now;
    file->meta.last_access_unix = now;
    if (storage_update_metadata(store, file) != 0) {
        free(record.after_pieces);
        return -1;
    }
    if (ss_storage_save_metadata(store, file) != 0) {
        free(record.after_pieces);
        return -1;
    }
    if (ss_storage_save_ptree(store, file) != 0) {
        free(record.after_pieces);
        return -1;
    }
    if (ss_journal_mark_committed(journal_path) != 0) {
        free(record.after_pieces);
        return -1;
    }
    free(record.after_pieces);
    if (new_version_out) {
        *new_version_out = file->meta.version;
    }
    return 0;
}

int ss_storage_undo(ss_storage_t *store, ss_file_t *file, uint64_t user_id, uint64_t *new_version_out) {
    if (!store || !file) return -1;
    char journal_path[SS_MAX_PATH];
    if (get_journal_path(file, journal_path, sizeof(journal_path)) != 0) {
        return -1;
    }
    ss_journal_record_t record = {0};
    if (ss_journal_load(journal_path, &record) != 0) {
        ss_journal_record_free(&record);
        return -1;
    }
    if (record.state != SS_JNL_COMMITTED || record.file_id != file->file_id) {
        ss_journal_record_free(&record);
        return -1;
    }
    for (uint32_t i = 0; i < record.after_count; ++i) {
        ss_ptree_node_t *node = ss_piece_tree_select(file->tree, record.k);
        if (!node) {
            ss_journal_record_free(&record);
            return -1;
        }
        if (ss_piece_tree_delete_node(file->tree, node) != 0) {
            ss_journal_record_free(&record);
            return -1;
        }
    }
    if (record.before_piece.end >= record.before_piece.start) {
        if (ss_piece_tree_insert_at(file->tree, record.k, &record.before_piece, 1) != 0) {
            ss_journal_record_free(&record);
            return -1;
        }
    }
    file->meta.version += 1;
    int64_t now = (int64_t)ss_now_sec();
    file->meta.updated_unix = now;
    file->meta.last_access_unix = now;
    if (storage_update_metadata(store, file) != 0) {
        ss_journal_record_free(&record);
        return -1;
    }
    if (ss_storage_save_metadata(store, file) != 0) {
        ss_journal_record_free(&record);
        return -1;
    }
    if (ss_storage_save_ptree(store, file) != 0) {
        ss_journal_record_free(&record);
        return -1;
    }
    record.prior_version = file->meta.version;
    record.ts_unix = now;
    record.uid = user_id;
    if (ss_journal_write(journal_path, &record) != 0) {
        ss_journal_record_free(&record);
        return -1;
    }
    if (ss_journal_mark_committed(journal_path) != 0) {
        ss_journal_record_free(&record);
        return -1;
    }
    if (new_version_out) {
        *new_version_out = file->meta.version;
    }
    ss_journal_record_free(&record);
    return 0;
}

int ss_storage_checkpoint_create(ss_storage_t *store, ss_file_t *file, const char *tag, uint64_t *version_out) {
    if (!store || !file || !tag) return -1;
    if (validate_tag(tag) != 0) return -1;
    char dir[SS_MAX_PATH];
    if (ensure_checkpoint_dir(file, dir, sizeof(dir)) != 0) {
        return -1;
    }
    char path[SS_MAX_PATH];
    if (safe_snprintf(path, sizeof(path), "%s/%s.snap", dir, tag) != 0) {
        return -1;
    }
    char *buf = NULL;
    size_t len = 0;
    if (ss_storage_materialize(store, file, &buf, &len) != 0) {
        free(buf);
        return -1;
    }
    int rc = write_checkpoint_file(path, buf, len);
    free(buf);
    if (rc != 0) return -1;
    if (version_out) *version_out = file->meta.version;
    return 0;
}

int ss_storage_checkpoint_list(ss_storage_t *store, ss_file_t *file, char ***tags_out, size_t *tag_count) {
    (void)store;
    if (!file || !tags_out || !tag_count) return -1;
    char dir[SS_MAX_PATH];
    if (ensure_checkpoint_dir(file, dir, sizeof(dir)) != 0) {
        return -1;
    }
    DIR *d = opendir(dir);
    if (!d) return -1;
    char **tags = NULL;
    size_t count = 0;
    size_t cap = 0;
    struct dirent *ent;
    while ((ent = readdir(d)) != NULL) {
        if (strcmp(ent->d_name, ".") == 0 || strcmp(ent->d_name, "..") == 0) continue;
        if (cap == count) {
            size_t new_cap = cap == 0 ? 4 : cap * 2;
            char **tmp = realloc(tags, new_cap * sizeof(*tmp));
            if (!tmp) {
                closedir(d);
                for (size_t i = 0; i < count; ++i) free(tags[i]);
                free(tags);
                return -1;
            }
            tags = tmp;
            cap = new_cap;
        }
        tags[count++] = strdup(ent->d_name);
    }
    closedir(d);
    *tags_out = tags;
    *tag_count = count;
    return 0;
}

int ss_storage_checkpoint_view(ss_storage_t *store, ss_file_t *file, const char *tag, char **data_out, size_t *len_out,
                               uint64_t *version_out) {
    (void)store;
    if (!file || !tag || !data_out || !len_out) return -1;
    if (validate_tag(tag) != 0) return -1;
    char dir[SS_MAX_PATH];
    if (ensure_checkpoint_dir(file, dir, sizeof(dir)) != 0) {
        return -1;
    }
    char path[SS_MAX_PATH];
    if (safe_snprintf(path, sizeof(path), "%s/%s.snap", dir, tag) != 0) {
        return -1;
    }
    if (ss_read_file(path, data_out, len_out) != 0) {
        free(*data_out);
        *data_out = NULL;
        return -1;
    }
    if (version_out) *version_out = file->meta.version;
    return 0;
}

int ss_storage_checkpoint_revert(ss_storage_t *store, ss_file_t *file, const char *tag, uint64_t user_id,
                                 uint64_t *new_version_out) {
    if (!store || !file || !tag) return -1;
    if (validate_tag(tag) != 0) return -1;
    char dir[SS_MAX_PATH];
    if (ensure_checkpoint_dir(file, dir, sizeof(dir)) != 0) {
        return -1;
    }
    char path[SS_MAX_PATH];
    if (safe_snprintf(path, sizeof(path), "%s/%s.snap", dir, tag) != 0) {
        return -1;
    }
    char *buf = NULL;
    size_t len = 0;
    if (ss_read_file(path, &buf, &len) != 0) {
        free(buf);
        return -1;
    }
    char original_path[SS_MAX_PATH];
    if (safe_snprintf(original_path, sizeof(original_path), "%s/original.txt", file->path) != 0) {
        free(buf);
        return -1;
    }
    if (write_checkpoint_file(original_path, buf, len) != 0) {
        free(buf);
        return -1;
    }
    free(buf);
    char append_path[SS_MAX_PATH];
    if (safe_snprintf(append_path, sizeof(append_path), "%s/append.txt", file->path) != 0) {
        return -1;
    }
    int append_fd = open(append_path, O_WRONLY | O_TRUNC | O_CREAT, 0644);
    if (append_fd >= 0) {
        ss_fsync_fd(append_fd);
        close(append_fd);
    }
    ss_piece_tree_reset(file->tree);
    ss_storage_load_ptree(store, file);
    file->meta.version += 1;
    int64_t now = (int64_t)ss_now_sec();
    file->meta.updated_unix = now;
    file->meta.last_access_unix = now;
    if (storage_update_metadata(store, file) != 0) {
        return -1;
    }
    if (ss_storage_save_metadata(store, file) != 0) {
        return -1;
    }
    if (ss_storage_save_ptree(store, file) != 0) {
        return -1;
    }
    char journal_path[SS_MAX_PATH];
    if (get_journal_path(file, journal_path, sizeof(journal_path)) == 0) {
        write_empty_journal(journal_path);
    }
    if (new_version_out) *new_version_out = file->meta.version;
    (void)user_id;
    return 0;
}

int ss_storage_create_file(ss_storage_t *store, uint64_t file_id, const char *filename, const char *owner) {
    if (!store || !filename || !owner) return -1;
    char dir_path[SS_MAX_PATH];
    if (safe_snprintf(dir_path, sizeof(dir_path), "%s/%" PRIu64, store->config.data_root, file_id) != 0) {
        return -1;
    }
    struct stat st;
    if (stat(dir_path, &st) == 0) {
        return -1;
    }
    if (ss_mkdir_p(dir_path, 0755) != 0) {
        return -1;
    }
    int rc = 0;
    char path[SS_MAX_PATH];
    int fd = -1;
    do {
        if (safe_snprintf(path, sizeof(path), "%s/original.txt", dir_path) != 0) {
            rc = -1;
            break;
        }
        fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (fd < 0) {
            rc = -1;
            break;
        }
        ss_fsync_fd(fd);
        close(fd);
        fd = -1;

        if (safe_snprintf(path, sizeof(path), "%s/append.txt", dir_path) != 0) {
            rc = -1;
            break;
        }
        fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (fd < 0) {
            rc = -1;
            break;
        }
        ss_fsync_fd(fd);
        close(fd);
        fd = -1;

        ss_file_t temp = {0};
        temp.file_id = file_id;
        snprintf(temp.path, sizeof(temp.path), "%s", dir_path);
        temp.meta.file_id = file_id;
        snprintf(temp.meta.filename, sizeof(temp.meta.filename), "%s", filename);
        snprintf(temp.meta.owner, sizeof(temp.meta.owner), "%s", owner);
        temp.meta.size_bytes = 0;
        temp.meta.word_count = 0;
        temp.meta.char_count = 0;
        int64_t now = (int64_t)ss_now_sec();
        temp.meta.created_unix = now;
        temp.meta.updated_unix = now;
        temp.meta.last_access_unix = now;
        temp.meta.version = 1;
        if (ss_storage_save_metadata(store, &temp) != 0) {
            rc = -1;
            break;
        }

        if (safe_snprintf(path, sizeof(path), "%s/.ptree", dir_path) != 0) {
            rc = -1;
            break;
        }
        fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (fd < 0) {
            rc = -1;
            break;
        }
        struct {
            char magic[4];
            uint64_t nodes;
        } ptree_header = {{'P', 'T', '0', '1'}, 0};
        if (write(fd, &ptree_header, sizeof(ptree_header)) != (ssize_t)sizeof(ptree_header) ||
            ss_fsync_fd(fd) != 0) {
            rc = -1;
        }
        close(fd);
        fd = -1;
        if (rc != 0) break;

        if (safe_snprintf(path, sizeof(path), "%s/.journal", dir_path) != 0) {
            rc = -1;
            break;
        }
        if (write_empty_journal(path) != 0) {
            rc = -1;
            break;
        }
        if (safe_snprintf(path, sizeof(path), "%s/checkpoints", dir_path) != 0) {
            rc = -1;
            break;
        }
        if (ss_mkdir_p(path, 0755) != 0) {
            rc = -1;
            break;
        }
    } while (0);

    if (fd >= 0) {
        close(fd);
    }
    if (rc != 0) {
        remove_dir_recursive(dir_path);
        return -1;
    }
    ss_storage_evict_cache(store, file_id);
    if (ss_storage_write_manifest(store) != 0) {
        return -1;
    }
    return 0;
}

int ss_storage_delete_file(ss_storage_t *store, uint64_t file_id) {
    if (!store) return -1;
    char dir_path[SS_MAX_PATH];
    if (safe_snprintf(dir_path, sizeof(dir_path), "%s/%" PRIu64, store->config.data_root, file_id) != 0) {
        return -1;
    }
    struct stat st;
    if (stat(dir_path, &st) != 0 || !S_ISDIR(st.st_mode)) {
        return -1;
    }
    ss_storage_evict_cache(store, file_id);
    if (remove_dir_recursive(dir_path) != 0) {
        return -1;
    }
    if (ss_storage_write_manifest(store) != 0) {
        return -1;
    }
    return 0;
}

int ss_storage_list_all(ss_storage_t *store, ss_file_metadata_t **out_array, size_t *out_count) {
    return ss_storage_collect_metadata(store, out_array, out_count);
}

int ss_storage_get_metadata_copy(ss_storage_t *store, uint64_t file_id, ss_file_metadata_t *out) {
    if (!store || !out) return -1;
    ss_file_t *file = ss_storage_get_file(store, file_id);
    if (!file) return -1;
    pthread_rwlock_rdlock(&file->guard);
    *out = file->meta;
    pthread_rwlock_unlock(&file->guard);
    return 0;
}

struct stream_ctx {
    int orig_fd;
    int append_fd;
    ss_chunk_cb_t cb;
    void *cb_ctx;
    uint8_t *buffer;
    size_t buf_cap;
    int error;
};

static int stream_visit(ss_ptree_node_t *node, void *arg) {
    struct stream_ctx *ctx = arg;
    int fd = (node->piece.buf == SS_BUF_ORIGINAL) ? ctx->orig_fd : ctx->append_fd;
    if (fd < 0) return -1;
    if (node->piece.end < node->piece.start) return 0;
    uint64_t start = node->piece.start;
    uint64_t remaining = node->piece.end - node->piece.start + 1;
    while (remaining > 0) {
        size_t chunk = remaining > 65536 ? 65536 : (size_t)remaining;
        if (ctx->buf_cap < chunk) {
            uint8_t *tmp = realloc(ctx->buffer, chunk);
            if (!tmp) return -1;
            ctx->buffer = tmp;
            ctx->buf_cap = chunk;
        }
        ssize_t n = pread(fd, ctx->buffer, chunk, (off_t)start);
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (n == 0) break;
        if (ctx->cb(ctx->buffer, (size_t)n, ctx->cb_ctx) != 0) {
            ctx->error = -1;
            return -1;
        }
        start += (uint64_t)n;
        remaining -= (uint64_t)n;
    }
    return 0;
}

static int stream_entire_file(int fd, struct stream_ctx *ctx) {
    if (fd < 0) return -1;
    uint8_t *buffer = ctx->buffer;
    size_t cap = ctx->buf_cap;
    if (cap < 65536) {
        buffer = realloc(buffer, 65536);
        if (!buffer) return -1;
        ctx->buffer = buffer;
        ctx->buf_cap = 65536;
    }
    ssize_t n;
    while ((n = read(fd, ctx->buffer, ctx->buf_cap)) > 0) {
        if (ctx->cb(ctx->buffer, (size_t)n, ctx->cb_ctx) != 0) {
            return -1;
        }
    }
    return (n < 0) ? -1 : 0;
}

int ss_storage_stream_file(ss_storage_t *store, ss_file_t *file, ss_chunk_cb_t cb, void *ctx) {
    if (!store || !file || !cb) return -1;
    if (!file->tree_loaded) {
        if (ss_storage_load_ptree(store, file) != 0) {
            return -1;
        }
        file->tree_loaded = true;
    }
    char orig_path[SS_MAX_PATH];
    char append_path[SS_MAX_PATH];
    if (safe_snprintf(orig_path, sizeof(orig_path), "%s/original.txt", file->path) != 0 ||
        safe_snprintf(append_path, sizeof(append_path), "%s/append.txt", file->path) != 0) {
        return -1;
    }
    int orig_fd = open(orig_path, O_RDONLY | O_CREAT, 0644);
    int append_fd = open(append_path, O_RDONLY | O_CREAT, 0644);
    if (orig_fd < 0 || append_fd < 0) {
        if (orig_fd >= 0) close(orig_fd);
        if (append_fd >= 0) close(append_fd);
        return -1;
    }
    struct stream_ctx stream_ctx = {
        .orig_fd = orig_fd,
        .append_fd = append_fd,
        .cb = cb,
        .cb_ctx = ctx,
        .buffer = NULL,
        .buf_cap = 0,
        .error = 0,
    };
    int rc = 0;
    if (file->tree && ss_piece_tree_size(file->tree) > 0) {
        rc = ss_piece_tree_inorder(file->tree, stream_visit, &stream_ctx);
    } else {
        rc = stream_entire_file(orig_fd, &stream_ctx);
    }
    free(stream_ctx.buffer);
    close(orig_fd);
    close(append_fd);
    return (rc == 0 && stream_ctx.error == 0) ? 0 : -1;
}

int ss_storage_rebuild_ptree(ss_storage_t *store, ss_file_t *file) {
    if (!store || !file) return -1;
    return rebuild_tree_from_original_internal(store, file);
}

int ss_storage_init(ss_storage_t *store, const ss_config_t *cfg, ss_logger_t *logger) {
    if (!store || !cfg || !logger) return -1;
    memset(store, 0, sizeof(*store));
    store->config = *cfg;
    store->logger = logger;
    if (safe_snprintf(store->files_json_path, sizeof(store->files_json_path), "%s/%s", cfg->data_root,
                      SS_FILES_JSON) != 0 ||
        safe_snprintf(store->server_meta_path, sizeof(store->server_meta_path), "%s/%s", cfg->data_root,
                     SS_SERVER_META) != 0) {
        return -1;
    }
    if (pthread_rwlock_init(&store->files_lock, NULL) != 0) {
        return -1;
    }
    if (pthread_mutex_init(&store->manifest_lock, NULL) != 0) {
        pthread_rwlock_destroy(&store->files_lock);
        return -1;
    }
    if (ensure_global_files(store) != 0) {
        pthread_mutex_destroy(&store->manifest_lock);
        pthread_rwlock_destroy(&store->files_lock);
        return -1;
    }
    if (ss_storage_write_manifest(store) != 0) {
        pthread_mutex_destroy(&store->manifest_lock);
        pthread_rwlock_destroy(&store->files_lock);
        return -1;
    }
    return 0;
}

void ss_storage_destroy(ss_storage_t *store) {
    if (!store) return;
    for (size_t i = 0; i < SS_FILE_BUCKETS; ++i) {
        ss_file_entry_t *entry = store->files[i];
        while (entry) {
            ss_file_entry_t *next = entry->next;
            ss_file_free(entry->file);
            free(entry);
            entry = next;
        }
    }
    pthread_rwlock_destroy(&store->files_lock);
    pthread_mutex_destroy(&store->manifest_lock);
}

ss_file_t *ss_storage_get_file(ss_storage_t *store, uint64_t file_id) {
    if (!store) return NULL;
    pthread_rwlock_rdlock(&store->files_lock);
    ss_file_entry_t *entry = find_entry(store, file_id);
    if (entry) {
        pthread_rwlock_unlock(&store->files_lock);
        return entry->file;
    }
    pthread_rwlock_unlock(&store->files_lock);

    pthread_rwlock_wrlock(&store->files_lock);
    entry = find_entry(store, file_id);
    if (entry) {
        pthread_rwlock_unlock(&store->files_lock);
        return entry->file;
    }
    ss_file_t *file = calloc(1, sizeof(ss_file_t));
    if (!file) {
        pthread_rwlock_unlock(&store->files_lock);
        return NULL;
    }
    file->file_id = file_id;
    if (safe_snprintf(file->path, sizeof(file->path), "%s/%" PRIu64, store->config.data_root, file_id) != 0) {
        pthread_rwlock_destroy(&file->guard);
        free(file);
        pthread_rwlock_unlock(&store->files_lock);
        return NULL;
    }
    if (pthread_rwlock_init(&file->guard, NULL) != 0) {
        free(file);
        pthread_rwlock_unlock(&store->files_lock);
        return NULL;
    }
    if (load_file_structure(store, file) != 0) {
        ss_file_free(file);
        pthread_rwlock_unlock(&store->files_lock);
        return NULL;
    }
    ss_file_entry_t *new_entry = create_entry(file_id, file);
    if (!new_entry) {
        ss_file_free(file);
        pthread_rwlock_unlock(&store->files_lock);
        return NULL;
    }
    size_t idx = bucket_for(file_id);
    new_entry->next = store->files[idx];
    store->files[idx] = new_entry;
    pthread_rwlock_unlock(&store->files_lock);
    return file;
}
