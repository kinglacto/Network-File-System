#include "ss_runtime.h"

#include <errno.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#include "nfs.pb-c.h"
#include "ss_catalog.h"
#include "ss_context.h"
#include "ss_errors.h"
#include "ss_file_manager.h"
#include "ss_log.h"
#include "ss_net.h"
#include "ss_opcodes.h"
#include "ss_transport.h"
#include "ss_uuid.h"
#include "ss_worker.h"

#define BASE_WORKER_COUNT 10
#define CLIENT_BACKLOG 128
#define COMPACTION_INTERVAL_SEC 180
#define COMPACTION_THRESHOLD_BYTES (256 * 1024)

typedef struct {
    SsContext ctx;
    SsWorkerPool *worker_pool;
    pthread_t acceptor_thread;
    pthread_t control_thread;
    pthread_t maintenance_thread;
} SsRuntime;

typedef struct {
    SsRuntime *runtime;
    int control_fd;
} ControlLoop;

static void ss_runtime_cleanup(SsRuntime *rt);
static void *acceptor_thread_main(void *arg);
static void *control_thread_main(void *arg);
static void *maintenance_thread_main(void *arg);
static int control_handshake(SsRuntime *rt, int fd);
static int send_register(SsRuntime *rt, int fd);
static int send_heartbeat(SsRuntime *rt, int fd);
static int64_t now_monotonic_ms(void);
static int handle_control_frame(SsRuntime *rt, int fd, const SsFrameHeader *hdr, uint8_t *payload);
static int handle_ss_create(SsRuntime *rt, int fd, const SsFrameHeader *hdr, const uint8_t *payload);
static int handle_ss_delete(SsRuntime *rt, int fd, const SsFrameHeader *hdr, const uint8_t *payload);
static int handle_ss_list_files(SsRuntime *rt, int fd, const SsFrameHeader *hdr);
static int handle_ss_fetch_file(SsRuntime *rt, int fd, const SsFrameHeader *hdr, const uint8_t *payload);
static int handle_ss_metadata_request(SsRuntime *rt, int fd, const SsFrameHeader *hdr, const uint8_t *payload);
static int send_status_response(SsRuntime *rt, int fd, uint16_t opcode, const uint8_t corr_id[16], uint32_t code, const char *message);
static void *maintenance_thread_main(void *arg);
static size_t compute_storage_usage(SsRuntime *rt, uint64_t *used_bytes_out);
static void refresh_used_bytes(SsRuntime *rt);

static int heartbeat_interval_sec(void) {
    static int cached = 0;
    if (cached > 0) {
        return cached;
    }
    const char *env = getenv("HEARTBEAT");
    if (env && *env) {
        char *end = NULL;
        long v = strtol(env, &end, 10);
        if (end != env && v > 0 && v < 3600) {
            cached = (int)v;
            ss_log_msg("INFO", "Using HEARTBEAT=%lds for NS heartbeat interval", v);
            return cached;
        }
        ss_log_msg("WARN", "Ignoring invalid HEARTBEAT value: %s", env);
    }
    cached = 15;
    return cached;
}

int ss_runtime_run(const SsConfig *cfg, SsServerMeta *meta) {
    SsRuntime rt;
    memset(&rt, 0, sizeof(rt));
    rt.worker_pool = NULL;
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = SIG_IGN;
    if (sigaction(SIGPIPE, &sa, NULL) != 0) {
        ss_log_msg("ERROR", "Failed to ignore SIGPIPE: %s", strerror(errno));
        return -1;
    }
    if (ss_context_init(&rt.ctx, cfg, meta) != 0) {
        ss_log_msg("ERROR", "Failed to initialize context");
        return -1;
    }
    refresh_used_bytes(&rt);
    rt.ctx.client_listen_fd = ss_net_listen(cfg->client_bind_addr, cfg->client_bind_port, CLIENT_BACKLOG);
    if (rt.ctx.client_listen_fd < 0) {
        ss_log_msg("ERROR", "Failed to listen on %s:%u", cfg->client_bind_addr, cfg->client_bind_port);
        ss_runtime_cleanup(&rt);
        return -1;
    }
    if (ss_worker_pool_init(&rt.worker_pool, &rt.ctx, BASE_WORKER_COUNT) != 0) {
        ss_log_msg("ERROR", "Failed to initialize worker pool");
        ss_runtime_cleanup(&rt);
        return -1;
    }
    if (pthread_create(&rt.acceptor_thread, NULL, acceptor_thread_main, &rt) != 0) {
        ss_log_msg("ERROR", "Failed to create acceptor thread");
        ss_runtime_cleanup(&rt);
        return -1;
    }
    if (pthread_create(&rt.maintenance_thread, NULL, maintenance_thread_main, &rt) != 0) {
        ss_log_msg("ERROR", "Failed to create maintenance thread");
        ss_runtime_cleanup(&rt);
        return -1;
    }
    if (pthread_create(&rt.control_thread, NULL, control_thread_main, &rt) != 0) {
        ss_log_msg("ERROR", "Failed to create control thread");
        ss_runtime_cleanup(&rt);
        return -1;
    }
    pthread_join(rt.control_thread, NULL);
    pthread_join(rt.maintenance_thread, NULL);
    ss_context_request_shutdown(&rt.ctx);
    if (rt.ctx.client_listen_fd >= 0) {
        ss_log_msg("INFO", "Shutting down client listener fd=%d", rt.ctx.client_listen_fd);
        close(rt.ctx.client_listen_fd);
        rt.ctx.client_listen_fd = -1;
    }
    pthread_join(rt.acceptor_thread, NULL);
    ss_runtime_cleanup(&rt);
    return 0;
}

static void ss_runtime_cleanup(SsRuntime *rt) {
    if (rt->worker_pool) {
        ss_worker_pool_shutdown(rt->worker_pool);
        ss_worker_pool_destroy(rt->worker_pool);
        rt->worker_pool = NULL;
    }
    ss_context_destroy(&rt->ctx);
}

static void *acceptor_thread_main(void *arg) {
    SsRuntime *rt = (SsRuntime *)arg;
    SsContext *ctx = &rt->ctx;
    while (!ss_context_is_shutting_down(ctx)) {
        SsClientConn conn;
        memset(&conn, 0, sizeof(conn));
        uint16_t port = 0;
        conn.fd = ss_net_accept(ctx->client_listen_fd, conn.remote_ip, sizeof(conn.remote_ip), &port);
        conn.remote_port = port;
        if (conn.fd < 0) {
            if (errno == EINTR) {
                continue;
            }
            usleep(100000);
            continue;
        }
        if (ss_worker_pool_enqueue(rt->worker_pool, &conn) != 0) {
            close(conn.fd);
        }
    }
    return NULL;
}

static void *control_thread_main(void *arg) {
    SsRuntime *rt = (SsRuntime *)arg;
    const SsConfig *cfg = &rt->ctx.config;
    while (!ss_context_is_shutting_down(&rt->ctx)) {
        int fd = ss_net_connect(cfg->ns_host, cfg->ns_port, 3000);
        if (fd < 0) {
            ss_log_msg("WARN", "Unable to connect to NS %s:%u (%s)", cfg->ns_host, cfg->ns_port, strerror(errno));
            sleep(1);
            continue;
        }
        ss_log_msg("DEBUG", "Connected to NS %s:%u, starting handshake", cfg->ns_host, cfg->ns_port);
        if (control_handshake(rt, fd) != 0) {
            close(fd);
            sleep(1);
            continue;
        }
        ss_log_msg("INFO", "Handshake with NS succeeded, server_id=%llu", (unsigned long long)ss_context_get_server_id(&rt->ctx));
        ss_context_set_ns_fd(&rt->ctx, fd);
        /* After successful handshake, set a short recv timeout so we wake up to send heartbeats. */
        ss_net_set_timeouts(fd, 1000, 1000);
        int64_t last_hb = 0;
        while (!ss_context_is_shutting_down(&rt->ctx)) {
            int64_t now = now_monotonic_ms();
            if (now - last_hb >= (int64_t)heartbeat_interval_sec() * 1000) {
                if (send_heartbeat(rt, fd) != 0) {
                    ss_log_msg("WARN", "Heartbeat send failed (%s)", strerror(errno));
                    break;
                }
                last_hb = now;
            }
            SsFrameHeader hdr;
            uint8_t *payload = NULL;
            int rc = ss_transport_recv(fd, &hdr, &payload);
            if (rc != 0) {
                if (errno == EAGAIN || errno == EWOULDBLOCK) {
                    continue;
                }
                ss_log_msg("WARN", "Control channel recv error: %s", strerror(errno));
                free(payload);
                break;
            }
            ss_log_msg("DEBUG", "Control channel received opcode=0x%04x flags=0x%04x", hdr.opcode, hdr.flags);
            if (handle_control_frame(rt, fd, &hdr, payload) != 0) {
                free(payload);
                break;
            }
            free(payload);
        }
        ss_log_msg("INFO", "Closing control channel to NS");
        ss_context_set_ns_fd(&rt->ctx, -1);
        close(fd);
        sleep(1);
    }
    return NULL;
}

static int control_handshake(SsRuntime *rt, int fd) {
    if (send_register(rt, fd) != 0) {
        ss_log_msg("WARN", "Handshake: failed to send register (%s)", strerror(errno));
        return -1;
    }
    ss_log_msg("DEBUG", "Handshake: waiting for register response (blocking)");
    while (1) {
        SsFrameHeader hdr;
        uint8_t *payload = NULL;
        int rc = ss_transport_recv(fd, &hdr, &payload);
        if (rc != 0) {
            ss_log_msg("WARN", "Handshake: recv error (%s)", strerror(errno));
            free(payload);
            return -1;
        }
        ss_log_msg("DEBUG", "Handshake: received opcode=0x%04x flags=0x%04x", hdr.opcode, hdr.flags);
        if (!(hdr.flags & SS_FLAG_RESP) || hdr.opcode != OP_SS_REGISTER) {
            ss_log_msg("WARN", "Handshake: unexpected frame opcode=0x%04x flags=0x%04x", hdr.opcode, hdr.flags);
            free(payload);
            errno = EPROTO;
            return -1;
        }
        Nfs__SsRegisterResp *resp = nfs__ss_register_resp__unpack(NULL, hdr.payload_len, payload);
        free(payload);
        if (!resp) {
            ss_log_msg("WARN", "Handshake: failed to unpack register response");
            errno = EPROTO;
            return -1;
        }
        uint32_t code = resp->status ? resp->status->error_code : SS_ERR_INTERNAL;
        ss_log_msg("INFO", "Handshake: register response code=%u assigned_server_id=%llu",
                   code, (unsigned long long)resp->assigned_server_id);
    if (code != SS_ERR_OK) {
            nfs__ss_register_resp__free_unpacked(resp, NULL);
            errno = EPROTO;
            return -1;
        }
        if (resp->assigned_server_id != 0) {
            ss_context_set_server_id(&rt->ctx, resp->assigned_server_id);
        }
        nfs__ss_register_resp__free_unpacked(resp, NULL);
        return 0;
    }
}

static int send_register(SsRuntime *rt, int fd) {
    SsContext *ctx = &rt->ctx;
    SsFileMetadata *metas = NULL;
    size_t count = 0;
    ss_file_list_metadata(&ctx->file_manager, &metas, &count);
    Nfs__FileSummary *objects = NULL;
    Nfs__FileSummary **pointers = NULL;
    if (count > 0) {
        objects = calloc(count, sizeof(Nfs__FileSummary));
        pointers = calloc(count, sizeof(Nfs__FileSummary *));
        if (!objects || !pointers) {
            free(objects);
            free(pointers);
            free(metas);
            return -1;
        }
        for (size_t i = 0; i < count; ++i) {
            nfs__file_summary__init(&objects[i]);
            objects[i].file_id = metas[i].file_id;
            objects[i].filename = metas[i].filename;
            objects[i].owner = metas[i].owner;
            objects[i].size_bytes = metas[i].size_bytes;
            objects[i].word_count = metas[i].word_count;
            objects[i].char_count = metas[i].char_count;
            objects[i].created_unix = metas[i].created_unix;
            objects[i].updated_unix = metas[i].updated_unix;
            objects[i].last_access_unix = metas[i].last_access_unix;
            objects[i].version = metas[i].version;
            pointers[i] = &objects[i];
        }
    }
    Nfs__SsRegisterReq req = NFS__SS_REGISTER_REQ__INIT;
    /* Always request a fresh server_id from NS; SS does not reuse IDs across restarts. */
    req.server_id = 0;
    req.ss_client_addr = (char *)ctx->config.client_bind_addr;
    req.ss_client_port = ctx->config.client_bind_port;
    req.ss_control_addr = (char *)ctx->config.control_bind_addr;
    req.ss_control_port = ctx->config.control_bind_port;
    req.n_files = count;
    req.files = pointers;
    uint8_t corr_id[16];
    ss_uuid_v4(corr_id);
    int rc;
    pthread_mutex_lock(&ctx->ns_send_lock);
    rc = ss_transport_send_proto(fd, OP_SS_REGISTER, SS_FLAG_REQ, corr_id, &req.base);
    pthread_mutex_unlock(&ctx->ns_send_lock);
    free(objects);
    free(pointers);
    free(metas);
    return rc;
}

static int send_heartbeat(SsRuntime *rt, int fd) {
    SsContext *ctx = &rt->ctx;
    SsServerMeta snapshot;
    pthread_mutex_lock(&ctx->meta_lock);
    snapshot = ctx->meta;
    pthread_mutex_unlock(&ctx->meta_lock);
    if (ss_layout_refresh_free_bytes(&ctx->config, &snapshot) != 0) {
        snapshot.free_bytes = 0;
    }
    uint64_t used_bytes = 0;
    size_t file_count = compute_storage_usage(rt, &used_bytes);
    uint64_t busy = ss_context_busy(ctx);
    pthread_mutex_lock(&ctx->meta_lock);
    ctx->meta.free_bytes = snapshot.free_bytes;
    ctx->meta.used_bytes = used_bytes;
    ctx->meta.busy = busy;
    snapshot = ctx->meta;
    pthread_mutex_unlock(&ctx->meta_lock);
    ss_layout_save_server_meta(&ctx->config, &snapshot);
    Nfs__SsHeartbeat hb = NFS__SS_HEARTBEAT__INIT;
    hb.server_id = snapshot.server_id;
    hb.free_bytes = snapshot.free_bytes;
    hb.files = file_count;
    hb.busy = snapshot.busy;
    uint8_t corr_id[16];
    ss_uuid_v4(corr_id);
    int rc;
    pthread_mutex_lock(&ctx->ns_send_lock);
    rc = ss_transport_send_proto(fd, OP_SS_HEARTBEAT, SS_FLAG_REQ, corr_id, &hb.base);
    pthread_mutex_unlock(&ctx->ns_send_lock);
    return rc;
}

static int64_t now_monotonic_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static int handle_control_frame(SsRuntime *rt, int fd, const SsFrameHeader *hdr, uint8_t *payload) {
    if (hdr->flags & SS_FLAG_REQ) {
        switch (hdr->opcode) {
            case OP_SS_CREATE:
                return handle_ss_create(rt, fd, hdr, payload);
            case OP_SS_DELETE:
                return handle_ss_delete(rt, fd, hdr, payload);
            case OP_SS_LIST_FILES:
                return handle_ss_list_files(rt, fd, hdr);
            case OP_SS_FETCH_FILE:
                return handle_ss_fetch_file(rt, fd, hdr, payload);
            case OP_SS_FILE_METADATA_REQUEST:
                return handle_ss_metadata_request(rt, fd, hdr, payload);
            default:
                return send_status_response(rt, fd, hdr->opcode, hdr->corr_id, SS_ERR_NOT_IMPLEMENTED, "Opcode not supported");
        }
    }
    return 0;
}

static int handle_ss_create(SsRuntime *rt, int fd, const SsFrameHeader *hdr, const uint8_t *payload) {
    Nfs__SsCreateReq *req = nfs__ss_create_req__unpack(NULL, hdr->payload_len, payload);
    if (!req) {
        return send_status_response(rt, fd, OP_SS_CREATE, hdr->corr_id, SS_ERR_BAD_REQUEST, "Invalid payload");
    }
    uint32_t code = SS_ERR_OK;
    if (!req->filename || !req->owner) {
        code = SS_ERR_BAD_REQUEST;
    } else if (req->server_id != 0 && req->server_id != ss_context_get_server_id(&rt->ctx)) {
        code = SS_ERR_FORBIDDEN;
    } else if (ss_file_create(&rt->ctx.file_manager, req->file_id, req->filename, req->owner) != 0) {
        code = (errno == EEXIST) ? SS_ERR_NAME_EXISTS : SS_ERR_INTERNAL;
    } else if (ss_catalog_add(&rt->ctx.catalog, req->file_id, req->filename) != 0) {
        code = SS_ERR_INTERNAL;
    }
    nfs__ss_create_req__free_unpacked(req, NULL);
    if (code == SS_ERR_OK) {
        refresh_used_bytes(rt);
    }
    return send_status_response(rt, fd, OP_SS_CREATE, hdr->corr_id, code, code == SS_ERR_OK ? "OK" : "ERROR");
}

static int handle_ss_delete(SsRuntime *rt, int fd, const SsFrameHeader *hdr, const uint8_t *payload) {
    Nfs__SsDeleteReq *req = nfs__ss_delete_req__unpack(NULL, hdr->payload_len, payload);
    if (!req) {
        return send_status_response(rt, fd, OP_SS_DELETE, hdr->corr_id, SS_ERR_BAD_REQUEST, "Invalid payload");
    }
    uint32_t code = SS_ERR_OK;
    if (req->server_id != 0 && req->server_id != ss_context_get_server_id(&rt->ctx)) {
        code = SS_ERR_FORBIDDEN;
    } else {
        FileState *state = ss_file_manager_get(&rt->ctx.file_manager, req->file_id);
        int locked = 0;
        if (state) {
            pthread_mutex_lock(&state->state_lock);
            if (state->deleting) {
                locked = 1;
            } else {
                state->deleting = 1;
                if (state->active_readers > 0) {
                    locked = 1;
                    state->deleting = 0;
                }
            }
            pthread_mutex_unlock(&state->state_lock);
        }
        if (!locked && ss_sentence_lock_has_file(&rt->ctx, req->file_id)) {
            locked = 1;
        }
        if (locked) {
            code = SS_ERR_FILE_LOCKED;
        } else {
            int rc = ss_file_delete(&rt->ctx.file_manager, req->file_id);
            if (rc != 0) {
                code = (errno == ENOENT) ? SS_ERR_NOT_FOUND : SS_ERR_INTERNAL;
                if (state) {
                    pthread_mutex_lock(&state->state_lock);
                    state->deleting = 0;
                    pthread_mutex_unlock(&state->state_lock);
                }
            } else if (ss_catalog_remove(&rt->ctx.catalog, req->file_id) != 0) {
                code = SS_ERR_INTERNAL;
                if (state) {
                    pthread_mutex_lock(&state->state_lock);
                    state->deleting = 0;
                    pthread_mutex_unlock(&state->state_lock);
                }
            }
        }
    }
    nfs__ss_delete_req__free_unpacked(req, NULL);
    if (code == SS_ERR_OK) {
        refresh_used_bytes(rt);
    }
    return send_status_response(rt, fd, OP_SS_DELETE, hdr->corr_id, code, code == SS_ERR_OK ? "OK" : "ERROR");
}

static int handle_ss_list_files(SsRuntime *rt, int fd, const SsFrameHeader *hdr) {
    SsFileMetadata *metas = NULL;
    size_t count = 0;
    uint32_t code = SS_ERR_OK;
    if (ss_file_list_metadata(&rt->ctx.file_manager, &metas, &count) != 0) {
        code = SS_ERR_INTERNAL;
    }
    Nfs__SsListFilesResp resp = NFS__SS_LIST_FILES_RESP__INIT;
    Nfs__Status status = NFS__STATUS__INIT;
    status.error_code = code;
    status.error_message = (code == SS_ERR_OK) ? (char *)"OK" : (char *)"ERROR";
    resp.status = &status;
    Nfs__FileSummary *objects = NULL;
    Nfs__FileSummary **ptrs = NULL;
    if (code == SS_ERR_OK && count > 0) {
        objects = calloc(count, sizeof(Nfs__FileSummary));
        ptrs = calloc(count, sizeof(Nfs__FileSummary *));
        if (!objects || !ptrs) {
            code = SS_ERR_INTERNAL;
            status.error_code = code;
            status.error_message = (char *)"ERROR";
            free(objects);
            free(ptrs);
            objects = NULL;
            ptrs = NULL;
            count = 0;
        } else {
            for (size_t i = 0; i < count; ++i) {
                nfs__file_summary__init(&objects[i]);
                objects[i].file_id = metas[i].file_id;
                objects[i].filename = metas[i].filename;
                objects[i].owner = metas[i].owner;
                objects[i].size_bytes = metas[i].size_bytes;
                objects[i].word_count = metas[i].word_count;
                objects[i].char_count = metas[i].char_count;
                objects[i].created_unix = metas[i].created_unix;
                objects[i].updated_unix = metas[i].updated_unix;
                objects[i].last_access_unix = metas[i].last_access_unix;
                objects[i].version = metas[i].version;
                ptrs[i] = &objects[i];
            }
        }
    }
    resp.n_files = count;
    resp.files = ptrs;
    int rc;
    pthread_mutex_lock(&rt->ctx.ns_send_lock);
    rc = ss_transport_send_proto(fd, OP_SS_LIST_FILES, SS_FLAG_RESP | (code ? SS_FLAG_ERROR : 0), hdr->corr_id, &resp.base);
    pthread_mutex_unlock(&rt->ctx.ns_send_lock);
    free(objects);
    free(ptrs);
    free(metas);
    return rc;
}

static int handle_ss_fetch_file(SsRuntime *rt, int fd, const SsFrameHeader *hdr, const uint8_t *payload) {
    Nfs__SsFetchFileReq *req = nfs__ss_fetch_file_req__unpack(NULL, hdr->payload_len, payload);
    if (!req) {
        return send_status_response(rt, fd, OP_SS_FETCH_FILE, hdr->corr_id, SS_ERR_BAD_REQUEST, "Invalid payload");
    }
    uint32_t code = SS_ERR_OK;
    FileState *state = ss_file_manager_get(&rt->ctx.file_manager, req->file_id);
    if (!state) {
        code = SS_ERR_NOT_FOUND;
    } else if (ss_file_state_ensure_loaded(state) != 0) {
        code = SS_ERR_INTERNAL;
    }
    char *data = NULL;
    size_t len = 0;
    int guard_locked = 0;
    if (code == SS_ERR_OK) {
        pthread_rwlock_rdlock(&state->guard);
        guard_locked = 1;
        if (ss_file_materialize(state, &data, &len) != 0) {
            code = SS_ERR_INTERNAL;
        }
    }
    if (code == SS_ERR_OK) {
        size_t offset = 0;
        while (offset < len) {
            size_t chunk = len - offset;
            if (chunk > 65536) chunk = 65536;
            Nfs__SsFetchChunk chunk_msg = NFS__SS_FETCH_CHUNK__INIT;
            chunk_msg.data.data = (uint8_t *)(data + offset);
            chunk_msg.data.len = chunk;
            int rc;
            pthread_mutex_lock(&rt->ctx.ns_send_lock);
            rc = ss_transport_send_proto(fd, OP_SS_FETCH_FILE, SS_FLAG_RESP | SS_FLAG_MORE, hdr->corr_id, &chunk_msg.base);
            pthread_mutex_unlock(&rt->ctx.ns_send_lock);
            if (rc != 0) {
                free(data);
                nfs__ss_fetch_file_req__free_unpacked(req, NULL);
                return rc;
            }
            offset += chunk;
        }
    }
    if (state && guard_locked) {
        pthread_rwlock_unlock(&state->guard);
    }
    Nfs__SsFetchDone done = NFS__SS_FETCH_DONE__INIT;
    Nfs__Status status = NFS__STATUS__INIT;
    status.error_code = code;
    status.error_message = (code == SS_ERR_OK) ? (char *)"OK" : (char *)"ERROR";
    done.status = &status;
    if (state) {
        done.version = state->metadata.version;
    }
    int rc;
    pthread_mutex_lock(&rt->ctx.ns_send_lock);
    rc = ss_transport_send_proto(fd, OP_SS_FETCH_FILE, SS_FLAG_RESP | (code ? SS_FLAG_ERROR : 0), hdr->corr_id, &done.base);
    pthread_mutex_unlock(&rt->ctx.ns_send_lock);
    free(data);
    nfs__ss_fetch_file_req__free_unpacked(req, NULL);
    return rc;
}

static int handle_ss_metadata_request(SsRuntime *rt, int fd, const SsFrameHeader *hdr, const uint8_t *payload) {
    Nfs__SsFileMetadataRequest *req = nfs__ss_file_metadata_request__unpack(NULL, hdr->payload_len, payload);
    if (!req) {
        return send_status_response(rt, fd, OP_SS_FILE_METADATA_REQUEST, hdr->corr_id, SS_ERR_BAD_REQUEST, "Invalid payload");
    }
    uint32_t code = SS_ERR_OK;
    FileState *state = ss_file_manager_get(&rt->ctx.file_manager, req->file_id);
    if (!state) {
        code = SS_ERR_NOT_FOUND;
    } else if (ss_file_load_metadata(state) != 0) {
        code = SS_ERR_INTERNAL;
    }
    Nfs__SsFileMetadataResp resp = NFS__SS_FILE_METADATA_RESP__INIT;
    Nfs__Status status = NFS__STATUS__INIT;
    status.error_code = code;
    status.error_message = (code == SS_ERR_OK) ? (char *)"OK" : (char *)"ERROR";
    resp.status = &status;
    Nfs__FileSummary summary = NFS__FILE_SUMMARY__INIT;
    if (code == SS_ERR_OK) {
        summary.file_id = state->metadata.file_id;
        summary.filename = state->metadata.filename;
        summary.owner = state->metadata.owner;
        summary.size_bytes = state->metadata.size_bytes;
        summary.word_count = state->metadata.word_count;
        summary.char_count = state->metadata.char_count;
        summary.created_unix = state->metadata.created_unix;
        summary.updated_unix = state->metadata.updated_unix;
        summary.last_access_unix = state->metadata.last_access_unix;
        summary.version = state->metadata.version;
        resp.summary = &summary;
    }
    int rc;
    pthread_mutex_lock(&rt->ctx.ns_send_lock);
    rc = ss_transport_send_proto(fd, OP_SS_FILE_METADATA_RESP, SS_FLAG_RESP | (code ? SS_FLAG_ERROR : 0), hdr->corr_id, &resp.base);
    pthread_mutex_unlock(&rt->ctx.ns_send_lock);
    nfs__ss_file_metadata_request__free_unpacked(req, NULL);
    return rc;
}

static int send_status_response(SsRuntime *rt, int fd, uint16_t opcode, const uint8_t corr_id[16], uint32_t code, const char *message) {
    Nfs__Status status = NFS__STATUS__INIT;
    status.error_code = code;
    status.error_message = (char *)(message ? message : "");
    Nfs__Empty empty = NFS__EMPTY__INIT;
    ProtobufCMessage *msg = NULL;
    switch (opcode) {
        case OP_SS_CREATE: {
            Nfs__SsCreateResp resp = NFS__SS_CREATE_RESP__INIT;
            resp.status = &status;
            msg = &resp.base;
            int rc;
            pthread_mutex_lock(&rt->ctx.ns_send_lock);
            rc = ss_transport_send_proto(fd, opcode, SS_FLAG_RESP | (code ? SS_FLAG_ERROR : 0), corr_id, msg);
            pthread_mutex_unlock(&rt->ctx.ns_send_lock);
            return rc;
        }
        case OP_SS_DELETE: {
            Nfs__SsDeleteResp resp = NFS__SS_DELETE_RESP__INIT;
            resp.status = &status;
            msg = &resp.base;
            int rc;
            pthread_mutex_lock(&rt->ctx.ns_send_lock);
            rc = ss_transport_send_proto(fd, opcode, SS_FLAG_RESP | (code ? SS_FLAG_ERROR : 0), corr_id, msg);
            pthread_mutex_unlock(&rt->ctx.ns_send_lock);
            return rc;
        }
        case OP_SS_FILE_METADATA_REQUEST: {
            Nfs__SsFileMetadataResp resp = NFS__SS_FILE_METADATA_RESP__INIT;
            resp.status = &status;
            msg = &resp.base;
            int rc;
            pthread_mutex_lock(&rt->ctx.ns_send_lock);
            rc = ss_transport_send_proto(fd, OP_SS_FILE_METADATA_RESP, SS_FLAG_RESP | (code ? SS_FLAG_ERROR : 0), corr_id, msg);
            pthread_mutex_unlock(&rt->ctx.ns_send_lock);
            return rc;
        }
        default:
            break;
    }
    int rc;
    pthread_mutex_lock(&rt->ctx.ns_send_lock);
    rc = ss_transport_send_proto(fd, opcode, SS_FLAG_RESP | (code ? SS_FLAG_ERROR : 0), corr_id, &empty.base);
    pthread_mutex_unlock(&rt->ctx.ns_send_lock);
    return rc;
}

static void *maintenance_thread_main(void *arg) {
    SsRuntime *rt = (SsRuntime *)arg;
    while (!ss_context_is_shutting_down(&rt->ctx)) {
        for (int i = 0; i < COMPACTION_INTERVAL_SEC && !ss_context_is_shutting_down(&rt->ctx); ++i) {
            sleep(1);
        }
        if (ss_context_is_shutting_down(&rt->ctx)) {
            break;
        }
        SsFileMetadata *metas = NULL;
        size_t count = 0;
        if (ss_file_list_metadata(&rt->ctx.file_manager, &metas, &count) != 0) {
            continue;
        }
        for (size_t i = 0; i < count && !ss_context_is_shutting_down(&rt->ctx); ++i) {
            uint64_t file_id = metas[i].file_id;
            FileState *state = ss_file_manager_get(&rt->ctx.file_manager, file_id);
            if (!state) {
                continue;
            }
            pthread_rwlock_rdlock(&state->guard);
            uint64_t append_sz = state->append_size;
            pthread_rwlock_unlock(&state->guard);
            if (append_sz < COMPACTION_THRESHOLD_BYTES) {
                continue;
            }
            if (ss_sentence_lock_has_file(&rt->ctx, file_id)) {
                ss_log_msg("DEBUG", "Compaction skipping file=%llu locked", (unsigned long long)file_id);
                continue;
            }
            ss_log_msg("INFO", "Compaction triggered on file=%llu append=%llu", (unsigned long long)file_id, (unsigned long long)append_sz);
            int rc = ss_file_compact(&rt->ctx, &rt->ctx.file_manager, file_id);
            ss_log_msg(rc == 0 ? "INFO" : "WARN",
                       "Compaction %s file=%llu append=%llu rc=%d",
                       rc == 0 ? "completed" : "failed",
                       (unsigned long long)file_id,
                       (unsigned long long)append_sz,
                       rc);
        }
        free(metas);
    }
    return NULL;
}

static size_t compute_storage_usage(SsRuntime *rt, uint64_t *used_bytes_out) {
    SsFileMetadata *metas = NULL;
    size_t count = 0;
    uint64_t used = 0;
    if (ss_file_list_metadata(&rt->ctx.file_manager, &metas, &count) == 0) {
        for (size_t i = 0; i < count; ++i) {
            used += metas[i].size_bytes;
        }
        free(metas);
    } else if (metas) {
        free(metas);
    }
    if (used_bytes_out) {
        *used_bytes_out = used;
    }
    return count;
}

static void refresh_used_bytes(SsRuntime *rt) {
    uint64_t used = 0;
    (void)compute_storage_usage(rt, &used);
    SsContext *ctx = &rt->ctx;
    pthread_mutex_lock(&ctx->meta_lock);
    ctx->meta.used_bytes = used;
    SsServerMeta snapshot = ctx->meta;
    pthread_mutex_unlock(&ctx->meta_lock);
    ss_layout_save_server_meta(&ctx->config, &snapshot);
}
