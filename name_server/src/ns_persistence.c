#include "ns_persistence.h"

#include <ctype.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

static int ns_parse_journal_line(const char *line, NsJournalEntry *entry);
static int ns_apply_entry(NsState *state, const NsJournalEntry *entry);
static int ns_persist_load_snapshot(NsPersistCtx *ctx);
static int ns_persist_replay_journal(NsPersistCtx *ctx);
static int ns_persist_write_snapshot(NsPersistCtx *ctx);
static int ns_persist_reset_journal(NsPersistCtx *ctx);
static void ns_persist_flush_journal(NsPersistCtx *ctx);

static void ns_journal_entry_reset(NsJournalEntry *entry) {
    if (!entry) {
        return;
    }
    memset(entry, 0, sizeof(*entry));
}

static int ns_persist_reset_journal(NsPersistCtx *ctx) {
    if (!ctx || !ctx->journal_fp) {
        return -1;
    }
    pthread_mutex_lock(&ctx->journal_mu);
    fflush(ctx->journal_fp);
    fclose(ctx->journal_fp);
    FILE *fp = fopen(ctx->config->journal_path, "w");
    if (!fp) {
        ctx->journal_fp = NULL;
        pthread_mutex_unlock(&ctx->journal_mu);
        NS_LOG_ERROR(ctx->logger, "Failed to truncate journal %s", ctx->config->journal_path);
        return -1;
    }
    fclose(fp);
    ctx->journal_fp = fopen(ctx->config->journal_path, "a+");
    if (!ctx->journal_fp) {
        pthread_mutex_unlock(&ctx->journal_mu);
        NS_LOG_ERROR(ctx->logger, "Failed to reopen journal %s", ctx->config->journal_path);
        return -1;
    }
    pthread_mutex_unlock(&ctx->journal_mu);
    return 0;
}

static void ns_persist_flush_journal(NsPersistCtx *ctx) {
    if (!ctx || !ctx->journal_fp) {
        return;
    }
    pthread_mutex_lock(&ctx->journal_mu);
    fflush(ctx->journal_fp);
    int fd = fileno(ctx->journal_fp);
    if (fd >= 0) {
        fsync(fd);
    }
    pthread_mutex_unlock(&ctx->journal_mu);
}

static void *ns_persist_thread_main(void *arg) {
    NsPersistCtx *ctx = arg;
    pthread_mutex_lock(&ctx->flush_mu);
    while (!ctx->shutting_down) {
        while (!ctx->flush_requested && !ctx->shutting_down) {
            pthread_cond_wait(&ctx->flush_cv, &ctx->flush_mu);
        }
        if (ctx->shutting_down) {
            break;
        }
        bool snapshot = ctx->snapshot_requested;
        ctx->flush_requested = false;
        ctx->snapshot_requested = false;
        ctx->flush_in_progress = true;
        pthread_mutex_unlock(&ctx->flush_mu);
        if (snapshot) {
            ns_persist_write_snapshot(ctx);
        } else {
            ns_persist_flush_journal(ctx);
        }
        pthread_mutex_lock(&ctx->flush_mu);
        ctx->flush_in_progress = false;
        pthread_cond_broadcast(&ctx->flush_done_cv);
    }
    pthread_mutex_unlock(&ctx->flush_mu);
    return NULL;
}

int ns_persist_ctx_init(NsPersistCtx *ctx, NsState *state, const NsConfig *cfg, NsLogger *logger) {
    if (!ctx || !state || !cfg) {
        return -1;
    }
    memset(ctx, 0, sizeof(*ctx));
    ctx->state = state;
    ctx->config = cfg;
    ctx->logger = logger;
    ctx->state_lock = NULL;
    if (pthread_mutex_init(&ctx->journal_mu, NULL) != 0) {
        return -1;
    }
    if (pthread_mutex_init(&ctx->flush_mu, NULL) != 0) {
        pthread_mutex_destroy(&ctx->journal_mu);
        return -1;
    }
    if (pthread_cond_init(&ctx->flush_cv, NULL) != 0) {
        pthread_mutex_destroy(&ctx->journal_mu);
        pthread_mutex_destroy(&ctx->flush_mu);
        return -1;
    }
    if (pthread_cond_init(&ctx->flush_done_cv, NULL) != 0) {
        pthread_cond_destroy(&ctx->flush_cv);
        pthread_mutex_destroy(&ctx->journal_mu);
        pthread_mutex_destroy(&ctx->flush_mu);
        return -1;
    }
    ctx->journal_fp = fopen(cfg->journal_path, "a+");
    if (!ctx->journal_fp) {
        NS_LOG_ERROR(logger, "Failed to open journal %s", cfg->journal_path);
        ns_persist_ctx_shutdown(ctx);
        return -1;
    }
    fseek(ctx->journal_fp, 0, SEEK_END);
    if (ns_persist_load_snapshot(ctx) != 0) {
        NS_LOG_ERROR(logger, "Failed to load snapshot");
        ns_persist_ctx_shutdown(ctx);
        return -1;
    }
    if (ns_persist_replay_journal(ctx) != 0) {
        NS_LOG_WARN(logger, "Some journal entries could not be replayed");
    }
    ctx->flush_in_progress = false;
    if (pthread_create(&ctx->thread, NULL, ns_persist_thread_main, ctx) != 0) {
        NS_LOG_ERROR(logger, "Failed to start persistence thread");
        ns_persist_ctx_shutdown(ctx);
        return -1;
    }
    ctx->thread_started = true;
    return 0;
}

void ns_persist_ctx_shutdown(NsPersistCtx *ctx) {
    if (!ctx) {
        return;
    }
    pthread_mutex_lock(&ctx->flush_mu);
    ctx->shutting_down = true;
    pthread_cond_broadcast(&ctx->flush_cv);
    pthread_cond_broadcast(&ctx->flush_done_cv);
    pthread_mutex_unlock(&ctx->flush_mu);
    if (ctx->thread_started) {
        pthread_join(ctx->thread, NULL);
        ctx->thread_started = false;
    }
    if (ctx->journal_fp) {
        fflush(ctx->journal_fp);
        fclose(ctx->journal_fp);
        ctx->journal_fp = NULL;
    }
    pthread_cond_destroy(&ctx->flush_done_cv);
    pthread_cond_destroy(&ctx->flush_cv);
    pthread_mutex_destroy(&ctx->flush_mu);
    pthread_mutex_destroy(&ctx->journal_mu);
}

int ns_persist_request_flush(NsPersistCtx *ctx, bool snapshot) {
    if (!ctx) {
        return -1;
    }
    pthread_mutex_lock(&ctx->flush_mu);
    if (ctx->shutting_down) {
        pthread_mutex_unlock(&ctx->flush_mu);
        return -1;
    }
    ctx->flush_requested = true;
    ctx->snapshot_requested |= snapshot;
    pthread_cond_signal(&ctx->flush_cv);
    pthread_mutex_unlock(&ctx->flush_mu);
    return 0;
}

int ns_persist_flush_and_wait(NsPersistCtx *ctx, bool snapshot) {
    if (!ctx) {
        return -1;
    }
    pthread_mutex_lock(&ctx->flush_mu);
    if (ctx->shutting_down) {
        pthread_mutex_unlock(&ctx->flush_mu);
        return -1;
    }
    ctx->flush_requested = true;
    ctx->snapshot_requested |= snapshot;
    pthread_cond_signal(&ctx->flush_cv);
    while ((ctx->flush_requested || ctx->flush_in_progress) && !ctx->shutting_down) {
        pthread_cond_wait(&ctx->flush_done_cv, &ctx->flush_mu);
    }
    bool ok = !ctx->flush_requested && !ctx->flush_in_progress;
    pthread_mutex_unlock(&ctx->flush_mu);
    return ok ? 0 : -1;
}

static void ns_escape_string(const char *src, char *dst, size_t len) {
    if (!src) {
        src = "";
    }
    size_t written = 0;
    for (const char *p = src; *p && written + 2 < len; ++p) {
        if (*p == '"' || *p == '\\') {
            dst[written++] = '\\';
        }
        dst[written++] = *p;
    }
    dst[written] = '\0';
}

int ns_persist_append_entry(NsPersistCtx *ctx, const NsJournalEntry *entry) {
    if (!ctx || !entry || !ctx->journal_fp) {
        return -1;
    }
    pthread_mutex_lock(&ctx->journal_mu);
    uint64_t ts = ns_now_seconds();
    int err = 0;
    switch (entry->op) {
    case NS_JOURNAL_OP_ADD_USER: {
        char escaped[NS_MAX_USERNAME * 2 + 4];
        ns_escape_string(entry->data.add_user.username, escaped, sizeof(escaped));
        if (fprintf(ctx->journal_fp,
                    "{\"ts\":%" PRIu64 ",\"op\":\"add_user\",\"user_id\":%" PRIu64 ",\"username\":\"%s\"}\n",
                    ts, entry->data.add_user.user_id, escaped) < 0) {
            err = -1;
        }
        break;
    }
    case NS_JOURNAL_OP_ADD_FILE: {
        char fname[NS_MAX_FILENAME * 2 + 4];
        char owner[NS_MAX_USERNAME * 2 + 4];
        ns_escape_string(entry->data.add_file.filename, fname, sizeof(fname));
        ns_escape_string(entry->data.add_file.owner_username, owner, sizeof(owner));
        if (fprintf(ctx->journal_fp,
                    "{\"ts\":%" PRIu64 ",\"op\":\"add_file\",\"file_id\":%" PRIu64 ",\"filename\":\"%s\","
                    "\"owner_user_id\":%" PRIu64 ",\"owner\":\"%s\"}\n",
                    ts, entry->data.add_file.file_id, fname,
                    entry->data.add_file.owner_user_id, owner) < 0) {
            err = -1;
        }
        break;
    }
    case NS_JOURNAL_OP_SET_ACL:
        if (fprintf(ctx->journal_fp,
                    "{\"ts\":%" PRIu64 ",\"op\":\"set_acl\",\"file_id\":%" PRIu64 ",\"user_id\":%" PRIu64 ",\"can_write\":%u}\n",
                    ts, entry->data.set_acl.file_id, entry->data.set_acl.user_id,
                    entry->data.set_acl.can_write ? 1U : 0U) < 0) {
            err = -1;
        }
        break;
    case NS_JOURNAL_OP_REMOVE_ACL:
        if (fprintf(ctx->journal_fp,
                    "{\"ts\":%" PRIu64 ",\"op\":\"remove_acl\",\"file_id\":%" PRIu64 ",\"user_id\":%" PRIu64 "}\n",
                    ts, entry->data.remove_acl.file_id, entry->data.remove_acl.user_id) < 0) {
            err = -1;
        }
        break;
    case NS_JOURNAL_OP_REGISTER_SERVER: {
        char client[NS_MAX_ADDR * 2 + 4];
        char control[NS_MAX_ADDR * 2 + 4];
        ns_escape_string(entry->data.register_server.client_addr, client, sizeof(client));
        ns_escape_string(entry->data.register_server.control_addr, control, sizeof(control));
        if (fprintf(ctx->journal_fp,
                    "{\"ts\":%" PRIu64 ",\"op\":\"register_server\",\"server_id\":%" PRIu64 ","
                    "\"client_addr\":\"%s\",\"client_port\":%u,\"control_addr\":\"%s\",\"control_port\":%u}\n",
                    ts, entry->data.register_server.server_id, client,
                    entry->data.register_server.client_port, control,
                    entry->data.register_server.control_port) < 0) {
            err = -1;
        }
        break;
    }
    case NS_JOURNAL_OP_UPDATE_FILE_SUMMARY: {
        /* Placements are runtime-only; persist server_id as 0 to avoid stale mappings */
        uint64_t persisted_server_id = 0;
        if (fprintf(ctx->journal_fp,
                    "{\"ts\":%" PRIu64 ",\"op\":\"update_file\",\"file_id\":%" PRIu64 ","
                    "\"size\":%" PRIu64 ",\"words\":%" PRIu64 ",\"chars\":%" PRIu64 ","
                    "\"created\":%" PRIi64 ",\"updated\":%" PRIi64 ",\"access\":%" PRIi64 ","
                    "\"version\":%" PRIu64 ",\"server_id\":%" PRIu64 "}\n",
                    ts,
                    entry->data.update_file.file_id,
                    entry->data.update_file.size_bytes,
                    entry->data.update_file.word_count,
                    entry->data.update_file.char_count,
                    entry->data.update_file.created_unix,
                    entry->data.update_file.updated_unix,
                    entry->data.update_file.last_access_unix,
                    entry->data.update_file.version,
                    persisted_server_id) < 0) {
            err = -1;
        }
        break;
    }
    case NS_JOURNAL_OP_DELETE_FILE:
        if (fprintf(ctx->journal_fp,
                    "{\"ts\":%" PRIu64 ",\"op\":\"delete_file\",\"file_id\":%" PRIu64 "}\n",
                    ts, entry->data.delete_file.file_id) < 0) {
            err = -1;
        }
        break;
    default:
        err = -1;
        break;
    }
    if (err == 0) {
        fflush(ctx->journal_fp);
    }
    pthread_mutex_unlock(&ctx->journal_mu);
    return err;
}

void ns_persist_attach_state_lock(NsPersistCtx *ctx, pthread_rwlock_t *lock) {
    if (!ctx) {
        return;
    }
    ctx->state_lock = lock;
}

static int ns_read_file(const char *path, uint8_t **buf, size_t *len) {
    FILE *fp = fopen(path, "rb");
    if (!fp) {
        return -1;
    }
    if (fseek(fp, 0, SEEK_END) != 0) {
        fclose(fp);
        return -1;
    }
    long sz = ftell(fp);
    if (sz <= 0) {
        fclose(fp);
        return -1;
    }
    rewind(fp);
    uint8_t *data = malloc((size_t)sz);
    if (!data) {
        fclose(fp);
        return -1;
    }
    size_t read = fread(data, 1, (size_t)sz, fp);
    fclose(fp);
    if (read != (size_t)sz) {
        free(data);
        return -1;
    }
    *buf = data;
    *len = read;
    return 0;
}

static int ns_persist_load_snapshot(NsPersistCtx *ctx) {
    uint8_t *buf = NULL;
    size_t len = 0;
    if (ns_read_file(ctx->config->snapshot_path, &buf, &len) != 0) {
        return 0;
    }
    Ns__NsPersistentState *msg = ns__ns_persistent_state__unpack(NULL, len, buf);
    free(buf);
    if (!msg) {
        return -1;
    }
    int rc = ns_state_from_proto(ctx->state, msg, ctx->logger);
    ns__ns_persistent_state__free_unpacked(msg, NULL);
    return rc;
}

static int ns_apply_entry(NsState *state, const NsJournalEntry *entry) {
    switch (entry->op) {
    case NS_JOURNAL_OP_ADD_USER:
        return ns_state_add_user(state, entry->data.add_user.user_id,
                                 entry->data.add_user.username) ? 0 : -1;
    case NS_JOURNAL_OP_ADD_FILE:
        return ns_state_add_file(state, entry->data.add_file.file_id,
                                 entry->data.add_file.filename,
                                 entry->data.add_file.owner_user_id,
                                 entry->data.add_file.owner_username) ? 0 : -1;
    case NS_JOURNAL_OP_SET_ACL:
        return ns_state_set_access(state, entry->data.set_acl.file_id,
                                   entry->data.set_acl.user_id,
                                   entry->data.set_acl.can_write) ? 0 : -1;
    case NS_JOURNAL_OP_REMOVE_ACL:
        ns_state_remove_access(state, entry->data.remove_acl.file_id,
                               entry->data.remove_acl.user_id);
        return 0;
    case NS_JOURNAL_OP_REGISTER_SERVER:
        return 0;
    case NS_JOURNAL_OP_UPDATE_FILE_SUMMARY: {
        NsFile *file = ns_state_get_file_by_id(state, entry->data.update_file.file_id);
        if (!file) {
            return 0;
        }
        file->summary.size_bytes = entry->data.update_file.size_bytes;
        file->summary.word_count = entry->data.update_file.word_count;
        file->summary.char_count = entry->data.update_file.char_count;
        file->summary.created_unix = entry->data.update_file.created_unix;
        file->summary.updated_unix = entry->data.update_file.updated_unix;
        file->summary.last_access_unix = entry->data.update_file.last_access_unix;
        file->summary.version = entry->data.update_file.version;
        /* Placements are runtime-only; do not restore server mapping from journal */
        ns_state_clear_file_primary_server(file);
        return 0;
    }
    case NS_JOURNAL_OP_DELETE_FILE:
        ns_state_remove_file(state, entry->data.delete_file.file_id);
        ns_state_clear_acls(state, entry->data.delete_file.file_id);
        return 0;
    default:
        return -1;
    }
}

static int ns_persist_replay_journal(NsPersistCtx *ctx) {
    FILE *fp = fopen(ctx->config->journal_path, "r");
    if (!fp) {
        return 0;
    }
    char *line = NULL;
    size_t cap = 0;
    ssize_t n;
    int rc = 0;
    while ((n = getline(&line, &cap, fp)) != -1) {
        (void)n;
        NsJournalEntry entry;
        memset(&entry, 0, sizeof(entry));
        if (ns_parse_journal_line(line, &entry) == 0) {
            if (ns_apply_entry(ctx->state, &entry) != 0) {
                NS_LOG_WARN(ctx->logger, "Failed to apply journal op %d", entry.op);
                rc = -1;
            }
        }
        ns_journal_entry_reset(&entry);
    }
    free(line);
    fclose(fp);
    return rc;
}

static int ns_write_file_atomic(const char *path, const uint8_t *buf, size_t len) {
    char tmp[PATH_MAX];
    snprintf(tmp, sizeof(tmp), "%s.tmp", path);
    FILE *fp = fopen(tmp, "wb");
    if (!fp) {
        return -1;
    }
    size_t written = fwrite(buf, 1, len, fp);
    if (written != len) {
        fclose(fp);
        unlink(tmp);
        return -1;
    }
    fflush(fp);
    fsync(fileno(fp));
    fclose(fp);
    if (rename(tmp, path) != 0) {
        unlink(tmp);
        return -1;
    }
    return 0;
}

static int ns_persist_write_snapshot(NsPersistCtx *ctx) {
    NsStateProtoWrapper wrapper;
    if (ctx->state_lock) {
        pthread_rwlock_rdlock(ctx->state_lock);
    }
    int build_rc = ns_state_proto_build(ctx->state, &wrapper, ctx->logger);
    if (ctx->state_lock) {
        pthread_rwlock_unlock(ctx->state_lock);
    }
    if (build_rc != 0) {
        return -1;
    }
    size_t packed = ns__ns_persistent_state__get_packed_size(&wrapper.proto);
    uint8_t *buf = malloc(packed);
    if (!buf) {
        ns_state_proto_free(&wrapper);
        return -1;
    }
    ns__ns_persistent_state__pack(&wrapper.proto, buf);
    int rc = ns_write_file_atomic(ctx->config->snapshot_path, buf, packed);
    free(buf);
    ns_state_proto_free(&wrapper);
    if (rc == 0) {
        if (ns_persist_reset_journal(ctx) != 0) {
            NS_LOG_WARN(ctx->logger, "Failed to rotate journal after snapshot");
        }
    }
    return rc;
}

static bool ns_parse_u64(const char *line, const char *key, uint64_t *out) {
    char pattern[64];
    snprintf(pattern, sizeof(pattern), "\"%s\":", key);
    const char *pos = strstr(line, pattern);
    if (!pos) {
        return false;
    }
    pos += strlen(pattern);
    while (*pos == ' ') {
        ++pos;
    }
    char *end = NULL;
    unsigned long long value = strtoull(pos, &end, 10);
    if (pos == end) {
        return false;
    }
    *out = value;
    return true;
}

static bool ns_parse_i64(const char *line, const char *key, int64_t *out) {
    char pattern[64];
    snprintf(pattern, sizeof(pattern), "\"%s\":", key);
    const char *pos = strstr(line, pattern);
    if (!pos) {
        return false;
    }
    pos += strlen(pattern);
    while (*pos == ' ') {
        ++pos;
    }
    char *end = NULL;
    long long value = strtoll(pos, &end, 10);
    if (pos == end) {
        return false;
    }
    *out = value;
    return true;
}

static bool ns_parse_string(const char *line, const char *key, char *out, size_t out_len) {
    char pattern[64];
    snprintf(pattern, sizeof(pattern), "\"%s\":\"", key);
    const char *pos = strstr(line, pattern);
    if (!pos) {
        return false;
    }
    pos += strlen(pattern);
    size_t written = 0;
    while (*pos) {
        char ch = *pos++;
        if (ch == '\\') {
            if (!*pos) {
                return false;
            }
            ch = *pos++;
            switch (ch) {
            case '"':
            case '\\':
            case '/':
                break;
            case 'b':
                ch = '\b';
                break;
            case 'f':
                ch = '\f';
                break;
            case 'n':
                ch = '\n';
                break;
            case 'r':
                ch = '\r';
                break;
            case 't':
                ch = '\t';
                break;
            default:
                break;
            }
        } else if (ch == '"') {
            if (out_len == 0) {
                return false;
            }
            if (written >= out_len) {
                out[out_len - 1] = '\0';
            } else {
                out[written] = '\0';
            }
            return true;
        }
        if (!out || out_len == 0) {
            continue;
        }
        if (written + 1 >= out_len) {
            out[out_len - 1] = '\0';
            return false;
        }
        out[written++] = ch;
    }
    return false;
}

static int ns_parse_journal_line(const char *line, NsJournalEntry *entry) {
    char op[32];
    if (!ns_parse_string(line, "op", op, sizeof(op))) {
        return -1;
    }
    if (strcmp(op, "add_user") == 0) {
        entry->op = NS_JOURNAL_OP_ADD_USER;
        if (!ns_parse_u64(line, "user_id", &entry->data.add_user.user_id)) {
            return -1;
        }
        if (!ns_parse_string(line, "username", entry->data.add_user.username,
                             sizeof(entry->data.add_user.username))) {
            return -1;
        }
    } else if (strcmp(op, "add_file") == 0) {
        entry->op = NS_JOURNAL_OP_ADD_FILE;
        if (!ns_parse_u64(line, "file_id", &entry->data.add_file.file_id) ||
            !ns_parse_u64(line, "owner_user_id", &entry->data.add_file.owner_user_id)) {
            return -1;
        }
        if (!ns_parse_string(line, "filename", entry->data.add_file.filename,
                             sizeof(entry->data.add_file.filename))) {
            return -1;
        }
        if (!ns_parse_string(line, "owner", entry->data.add_file.owner_username,
                             sizeof(entry->data.add_file.owner_username))) {
            entry->data.add_file.owner_username[0] = '\0';
        }
    } else if (strcmp(op, "set_acl") == 0) {
        entry->op = NS_JOURNAL_OP_SET_ACL;
        if (!ns_parse_u64(line, "file_id", &entry->data.set_acl.file_id) ||
            !ns_parse_u64(line, "user_id", &entry->data.set_acl.user_id)) {
            return -1;
        }
        uint64_t val = 0;
        ns_parse_u64(line, "can_write", &val);
        entry->data.set_acl.can_write = (val != 0);
    } else if (strcmp(op, "remove_acl") == 0) {
        entry->op = NS_JOURNAL_OP_REMOVE_ACL;
        if (!ns_parse_u64(line, "file_id", &entry->data.remove_acl.file_id) ||
            !ns_parse_u64(line, "user_id", &entry->data.remove_acl.user_id)) {
            return -1;
        }
    } else if (strcmp(op, "register_server") == 0) {
        entry->op = NS_JOURNAL_OP_REGISTER_SERVER;
        if (!ns_parse_u64(line, "server_id", &entry->data.register_server.server_id)) {
            return -1;
        }
        uint64_t tmp = 0;
        if (!ns_parse_string(line, "client_addr", entry->data.register_server.client_addr,
                             sizeof(entry->data.register_server.client_addr))) {
            return -1;
        }
        ns_parse_u64(line, "client_port", &tmp);
        entry->data.register_server.client_port = (uint32_t)tmp;
        if (!ns_parse_string(line, "control_addr", entry->data.register_server.control_addr,
                             sizeof(entry->data.register_server.control_addr))) {
            return -1;
        }
        ns_parse_u64(line, "control_port", &tmp);
        entry->data.register_server.control_port = (uint32_t)tmp;
    } else if (strcmp(op, "update_file") == 0) {
        entry->op = NS_JOURNAL_OP_UPDATE_FILE_SUMMARY;
        if (!ns_parse_u64(line, "file_id", &entry->data.update_file.file_id) ||
            !ns_parse_u64(line, "size", &entry->data.update_file.size_bytes) ||
            !ns_parse_u64(line, "words", &entry->data.update_file.word_count) ||
            !ns_parse_u64(line, "chars", &entry->data.update_file.char_count) ||
            !ns_parse_i64(line, "created", &entry->data.update_file.created_unix) ||
            !ns_parse_i64(line, "updated", &entry->data.update_file.updated_unix) ||
            !ns_parse_i64(line, "access", &entry->data.update_file.last_access_unix) ||
            !ns_parse_u64(line, "version", &entry->data.update_file.version) ||
            !ns_parse_u64(line, "server_id", &entry->data.update_file.server_id)) {
            return -1;
        }
    } else if (strcmp(op, "delete_file") == 0) {
        entry->op = NS_JOURNAL_OP_DELETE_FILE;
        if (!ns_parse_u64(line, "file_id", &entry->data.delete_file.file_id)) {
            return -1;
        }
    } else {
        return -1;
    }
    return 0;
}
