#include "ss/server.h"

#include "ss/messages.h"
#include "ss/journal.h"
#include "ss/util.h"
#include "ss/proto.h"
#include "ss/worker.h"
#include "ss/crc32c.h"
#include "ss/session.h"
#include "ss/storage.h"

#include <arpa/inet.h>
#include <netdb.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/statvfs.h>
#include <time.h>
#include <stdlib.h>
#include <errno.h>
#include <unistd.h>
#include <fcntl.h>

#define SS_DEFAULT_BACKLOG 128
#define SS_READ_CHUNK_MAX 65536
#define SS_FIXED_WORKERS 10
#define SS_STREAM_DELAY_NS 100000000ULL
#define SS_WRITE_LOCK_TIMEOUT_MS 60000
#define SS_DEFAULT_BIND_ADDR "127.0.0.1"

typedef struct {
    ss_server_t *server;
} ss_acceptor_ctx_t;

typedef struct ss_file_notify {
    uint64_t file_id;
    ss_file_metadata_t meta;
    struct ss_file_notify *next;
} ss_file_notify_t;

static int recv_frame(int fd, ss_frame_header_t *hdr, uint8_t **payload_out);

static bool check_audience(ss_server_t *server, const ss_jwt_claims_t *claims) {
    if (!server->storage.server_id) return true;
    char expected[64];
    snprintf(expected, sizeof(expected), "SS:%" PRIu64, server->storage.server_id);
    return strcmp(claims->audience, expected) == 0;
}

static bool check_operation(const ss_jwt_claims_t *claims, const char *expected) {
    return strcmp(claims->operation, expected) == 0;
}

static int encode_status_field(ss_pb_writer_t *writer, ss_error_t code, const char *message) {
    ss_status_t status = {.error_code = code, .error_message = (char *)message};
    ss_pb_writer_t status_writer;
    if (ss_pb_writer_init(&status_writer, 32) != 0) return -1;
    if (ss_encode_status(&status_writer, &status) != 0) {
        ss_pb_writer_free(&status_writer);
        return -1;
    }
    if (ss_pb_write_varint(writer, (1 << 3) | 2) != 0 ||
        ss_pb_write_length_prefixed(writer, status_writer.data, status_writer.len) != 0) {
        ss_pb_writer_free(&status_writer);
        return -1;
    }
    ss_pb_writer_free(&status_writer);
    return 0;
}

static int send_status_resp(int fd, uint16_t opcode, const uint8_t corr_id[SS_CORRID_LEN], ss_error_t code,
                            const char *message) {
    ss_pb_writer_t writer;
    if (ss_pb_writer_init(&writer, 32) != 0) return -1;
    if (encode_status_field(&writer, code, message) != 0) {
        ss_pb_writer_free(&writer);
        return -1;
    }
    int rc = ss_proto_send(fd, opcode, SS_FLAG_RESP, corr_id, writer.data, writer.len);
    ss_pb_writer_free(&writer);
    return rc;
}

static int send_status_u64_resp(int fd, uint16_t opcode, const uint8_t corr_id[SS_CORRID_LEN], ss_error_t code,
                                const char *message, uint32_t field_no, uint64_t value) {
    ss_pb_writer_t writer;
    if (ss_pb_writer_init(&writer, 64) != 0) return -1;
    if (encode_status_field(&writer, code, message) != 0) {
        ss_pb_writer_free(&writer);
        return -1;
    }
    if (field_no > 0) {
        if (ss_pb_write_varint(&writer, (field_no << 3) | 0) != 0 ||
            ss_pb_write_varint(&writer, value) != 0) {
            ss_pb_writer_free(&writer);
            return -1;
        }
    }
    int rc = ss_proto_send(fd, opcode, SS_FLAG_RESP, corr_id, writer.data, writer.len);
    ss_pb_writer_free(&writer);
    return rc;
}

static int send_error(int fd, const uint8_t corr_id[SS_CORRID_LEN], uint16_t opcode, ss_error_t code,
                      const char *message) {
    return send_status_resp(fd, opcode, corr_id, code, message);
}

static void random_bytes(uint8_t *buf, size_t len) {
    int fd = open("/dev/urandom", O_RDONLY);
    if (fd >= 0) {
        size_t offset = 0;
        while (offset < len) {
            ssize_t n = read(fd, buf + offset, len - offset);
            if (n < 0) {
                if (errno == EINTR) continue;
                break;
            }
            if (n == 0) break;
            offset += (size_t)n;
        }
        close(fd);
        if (offset == len) return;
    }
    for (size_t i = 0; i < len; ++i) {
        buf[i] = (uint8_t)(rand() & 0xFF);
    }
}

static void queue_file_update(ss_server_t *server, ss_file_t *file) {
    ss_file_notify_t *evt = calloc(1, sizeof(*evt));
    if (!evt) return;
    evt->file_id = file->file_id;
    evt->meta = file->meta;
    pthread_mutex_lock(&server->notify_lock);
    if (server->notify_tail) {
        server->notify_tail->next = evt;
    } else {
        server->notify_head = evt;
    }
    server->notify_tail = evt;
    pthread_cond_signal(&server->notify_cond);
    pthread_mutex_unlock(&server->notify_lock);
}

static ss_file_notify_t *dequeue_updates(ss_server_t *server) {
    pthread_mutex_lock(&server->notify_lock);
    ss_file_notify_t *head = server->notify_head;
    server->notify_head = server->notify_tail = NULL;
    pthread_mutex_unlock(&server->notify_lock);
    return head;
}

static uint64_t count_loaded_files(ss_storage_t *store) {
    uint64_t count = 0;
    pthread_rwlock_rdlock(&store->files_lock);
    for (size_t i = 0; i < SS_FILE_BUCKETS; ++i) {
        for (ss_file_entry_t *entry = store->files[i]; entry; entry = entry->next) {
            count++;
        }
    }
    pthread_rwlock_unlock(&store->files_lock);
    return count;
}

static void fill_summary_from_meta(const ss_file_metadata_t *meta, ss_file_summary_msg_t *summary) {
    summary->file_id = meta->file_id;
    snprintf(summary->filename, sizeof(summary->filename), "%s", meta->filename);
    snprintf(summary->owner, sizeof(summary->owner), "%s", meta->owner);
    summary->size_bytes = meta->size_bytes;
    summary->word_count = meta->word_count;
    summary->char_count = meta->char_count;
    summary->created_unix = meta->created_unix;
    summary->updated_unix = meta->updated_unix;
    summary->last_access_unix = meta->last_access_unix;
    summary->version = meta->version;
}

static bool file_has_active_sessions(ss_server_t *server, uint64_t file_id) {
    return ss_session_has_locks(&server->sessions, file_id) ||
           ss_session_has_sessions(&server->sessions, file_id);
}

static int handle_ss_create_req(ss_server_t *server, const ss_frame_header_t *hdr, uint8_t *payload);
static int handle_ss_delete_req(ss_server_t *server, const ss_frame_header_t *hdr, uint8_t *payload);
static int handle_ss_list_req(ss_server_t *server, const ss_frame_header_t *hdr, uint8_t *payload);
static int handle_ss_fetch_req(ss_server_t *server, const ss_frame_header_t *hdr, uint8_t *payload);
static int handle_ss_metadata_req(ss_server_t *server, const ss_frame_header_t *hdr, uint8_t *payload);
static int handle_ss_sync_request(ss_server_t *server, const ss_frame_header_t *hdr, uint8_t *payload);
static int handle_ss_sync_pull(ss_server_t *server, int fd, const ss_frame_header_t *hdr, const uint8_t *payload);
static int parse_sync_chunk(const uint8_t *payload, uint32_t len, const uint8_t **data_out, uint32_t *len_out);
static int connect_to_host(const char *addr, uint16_t port);
static int apply_sync_to_file(ss_server_t *server, ss_file_t *file, const ss_file_summary_msg_t *summary,
                              const char *tmp_path, uint64_t *new_version_out);
static int perform_sync_with_primary(ss_server_t *server, const ss_ns_sync_request_t *req, char **note_out,
                                     uint64_t *new_version_out);

static int parse_sync_chunk(const uint8_t *payload, uint32_t len, const uint8_t **data_out, uint32_t *len_out) {
    if (!payload || !data_out || !len_out) return -1;
    ss_pb_reader_t r;
    ss_pb_reader_init(&r, payload, len);
    uint64_t key;
    if (ss_pb_read_varint(&r, &key) != 0) return -1;
    uint32_t field = key >> 3;
    uint32_t wire = key & 7;
    if (field != 1 || wire != 2) return -1;
    uint64_t chunk_len = 0;
    if (ss_pb_read_varint(&r, &chunk_len) != 0) return -1;
    if (r.pos + chunk_len > r.len) return -1;
    *data_out = r.data + r.pos;
    *len_out = (uint32_t)chunk_len;
    return 0;
}

static int connect_to_host(const char *addr, uint16_t port) {
    char port_str[16];
    snprintf(port_str, sizeof(port_str), "%u", port);
    struct addrinfo hints = {
        .ai_family = AF_UNSPEC,
        .ai_socktype = SOCK_STREAM,
    };
    struct addrinfo *res = NULL;
    int rc = getaddrinfo(addr, port_str, &hints, &res);
    if (rc != 0) {
        return -1;
    }
    int sock = -1;
    for (struct addrinfo *ai = res; ai; ai = ai->ai_next) {
        sock = socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
        if (sock < 0) continue;
        ss_set_cloexec(sock);
        if (connect(sock, ai->ai_addr, ai->ai_addrlen) == 0) {
            break;
        }
        close(sock);
        sock = -1;
    }
    freeaddrinfo(res);
    return sock;
}

static int apply_sync_to_file(ss_server_t *server, ss_file_t *file, const ss_file_summary_msg_t *summary,
                              const char *tmp_path, uint64_t *new_version_out) {
    if (!file || !summary || !tmp_path) return -1;
    pthread_rwlock_wrlock(&file->guard);
    if (file_has_active_sessions(server, file->file_id)) {
        pthread_rwlock_unlock(&file->guard);
        return SS_ERR_FILE_LOCKED;
    }
    char original_path[SS_MAX_PATH];
    if (snprintf(original_path, sizeof(original_path), "%s/original.txt", file->path) < 0 ||
        strlen(original_path) >= sizeof(original_path)) {
        pthread_rwlock_unlock(&file->guard);
        return -1;
    }
    if (rename(tmp_path, original_path) != 0) {
        pthread_rwlock_unlock(&file->guard);
        return -1;
    }
    char append_path[SS_MAX_PATH];
    if (snprintf(append_path, sizeof(append_path), "%s/append.txt", file->path) < 0 ||
        strlen(append_path) >= sizeof(append_path)) {
        pthread_rwlock_unlock(&file->guard);
        return -1;
    }
    int append_fd = open(append_path, O_WRONLY | O_TRUNC | O_CREAT, 0644);
    if (append_fd >= 0) {
        ss_fsync_fd(append_fd);
        close(append_fd);
    }
    char journal_path[SS_MAX_PATH];
    if (snprintf(journal_path, sizeof(journal_path), "%s/.journal", file->path) < 0 ||
        strlen(journal_path) >= sizeof(journal_path)) {
        pthread_rwlock_unlock(&file->guard);
        return -1;
    }
    int journal_fd = open(journal_path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (journal_fd < 0) {
        pthread_rwlock_unlock(&file->guard);
        return -1;
    }
    uint8_t header[8] = {'J', 'N', 'L', '1', SS_JNL_EMPTY, 0, 0, 0};
    if (write(journal_fd, header, sizeof(header)) != (ssize_t)sizeof(header) || ss_fsync_fd(journal_fd) != 0) {
        close(journal_fd);
        pthread_rwlock_unlock(&file->guard);
        return -1;
    }
    close(journal_fd);
    file->meta.file_id = summary->file_id;
    snprintf(file->meta.filename, sizeof(file->meta.filename), "%s", summary->filename);
    snprintf(file->meta.owner, sizeof(file->meta.owner), "%s", summary->owner);
    file->meta.size_bytes = summary->size_bytes;
    file->meta.word_count = summary->word_count;
    file->meta.char_count = summary->char_count;
    file->meta.created_unix = summary->created_unix;
    file->meta.updated_unix = summary->updated_unix;
    file->meta.last_access_unix = summary->last_access_unix;
    file->meta.version = summary->version;
    if (ss_storage_save_metadata(&server->storage, file) != 0) {
        pthread_rwlock_unlock(&file->guard);
        return -1;
    }
    file->tree_loaded = false;
    if (ss_storage_rebuild_ptree(&server->storage, file) != 0) {
        pthread_rwlock_unlock(&file->guard);
        return -1;
    }
    if (new_version_out) {
        *new_version_out = file->meta.version;
    }
    pthread_rwlock_unlock(&file->guard);
    return 0;
}

static int perform_sync_with_primary(ss_server_t *server, const ss_ns_sync_request_t *req, char **note_out,
                                     uint64_t *new_version_out) {
    int result = -1;
    char *note = NULL;
    int primary_sock = -1;
    int tmp_fd = -1;
    char tmp_path[SS_MAX_PATH] = {0};
    ss_file_summary_msg_t summary = {0};
    ss_status_t done_status = {.error_code = SS_OK, .error_message = NULL};
    uint64_t remote_version = 0;
    bool meta_received = false;
    bool done = false;
    if (!req->ticket.server_addr) {
        note = strdup("missing address");
        goto cleanup;
    }
    primary_sock = connect_to_host(req->ticket.server_addr, (uint16_t)req->ticket.server_port);
    if (primary_sock < 0) {
        note = strdup("connect failed");
        goto cleanup;
    }
    ss_ss_sync_pull_req_t pull = {.jwt = req->ticket.jwt, .file_id = req->file_id};
    ss_pb_writer_t writer;
    if (ss_pb_writer_init(&writer, 128) != 0) {
        note = strdup("alloc failed");
        goto cleanup;
    }
    if (ss_encode_ss_sync_pull_req(&writer, &pull) != 0) {
        ss_pb_writer_free(&writer);
        note = strdup("encode failed");
        goto cleanup;
    }
    uint8_t corr_id[SS_CORRID_LEN];
    random_bytes(corr_id, sizeof(corr_id));
    if (ss_proto_send(primary_sock, OP_SS_SYNC_PULL, SS_FLAG_REQ, corr_id, writer.data, writer.len) != 0) {
        ss_pb_writer_free(&writer);
        note = strdup("send failed");
        goto cleanup;
    }
    ss_pb_writer_free(&writer);
    char dir_path[SS_MAX_PATH];
    if (snprintf(dir_path, sizeof(dir_path), "%s/%" PRIu64, server->storage.config.data_root,
                 req->file_id) < 0 ||
        strlen(dir_path) >= sizeof(dir_path)) {
        note = strdup("path error");
        goto cleanup;
    }
    if (ss_mkdir_p(dir_path, 0755) != 0) {
        struct stat st;
        if (stat(dir_path, &st) != 0 || !S_ISDIR(st.st_mode)) {
            note = strdup("dir fail");
            goto cleanup;
        }
    }
    if (snprintf(tmp_path, sizeof(tmp_path), "%s/original.sync", dir_path) < 0 ||
        strlen(tmp_path) >= sizeof(tmp_path)) {
        note = strdup("tmp path fail");
        goto cleanup;
    }
    tmp_fd = open(tmp_path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (tmp_fd < 0) {
        note = strdup("tmp open fail");
        goto cleanup;
    }
    while (!done) {
        ss_frame_header_t resp_hdr;
        uint8_t *payload = NULL;
        if (recv_frame(primary_sock, &resp_hdr, &payload) != 0) {
            free(payload);
            note = strdup("recv fail");
            goto cleanup;
        }
        if (resp_hdr.opcode != OP_SS_SYNC_PULL) {
            free(payload);
            note = strdup("bad opcode");
            goto cleanup;
        }
        if (!meta_received) {
            if (!(resp_hdr.flags & SS_FLAG_MORE)) {
                free(payload);
                note = strdup("missing meta");
                goto cleanup;
            }
            if (ss_decode_ss_sync_pull_meta(payload, resp_hdr.payload_len, &summary) != 0) {
                free(payload);
                note = strdup("meta decode fail");
                goto cleanup;
            }
            meta_received = true;
            free(payload);
            continue;
        }
        if (resp_hdr.flags & SS_FLAG_MORE) {
            const uint8_t *chunk_data = NULL;
            uint32_t chunk_len = 0;
            if (parse_sync_chunk(payload, resp_hdr.payload_len, &chunk_data, &chunk_len) != 0) {
                free(payload);
                note = strdup("chunk decode fail");
                goto cleanup;
            }
            size_t written = 0;
            while (written < chunk_len) {
                ssize_t n = write(tmp_fd, chunk_data + written, chunk_len - written);
                if (n < 0) {
                    if (errno == EINTR) continue;
                    free(payload);
                    note = strdup("write fail");
                    goto cleanup;
                }
                written += (size_t)n;
            }
            free(payload);
        } else {
            if (ss_decode_ss_sync_pull_done(payload, resp_hdr.payload_len, &done_status, &remote_version) != 0) {
                free(payload);
                note = strdup("done decode fail");
                goto cleanup;
            }
            free(payload);
            done = true;
            if (done_status.error_code != SS_OK) {
                note = done_status.error_message ? strdup(done_status.error_message) : strdup("primary error");
                goto cleanup;
            }
        }
    }
    if (!meta_received) {
        note = strdup("no meta");
        goto cleanup;
    }
    if (fsync(tmp_fd) != 0) {
        note = strdup("tmp fsync fail");
        goto cleanup;
    }
    close(tmp_fd);
    tmp_fd = -1;
    ss_file_t *file = ss_storage_get_file(&server->storage, req->file_id);
    if (!file) {
        if (ss_storage_create_file(&server->storage, req->file_id, summary.filename, summary.owner) != 0) {
            note = strdup("file create fail");
            goto cleanup;
        }
        file = ss_storage_get_file(&server->storage, req->file_id);
        if (!file) {
            note = strdup("file load fail");
            goto cleanup;
        }
    }
    uint64_t new_version = 0;
    int apply_rc = apply_sync_to_file(server, file, &summary, tmp_path, &new_version);
    if (apply_rc != 0) {
        note = (apply_rc == SS_ERR_FILE_LOCKED) ? strdup("file busy") : strdup("apply fail");
        goto cleanup;
    }
    queue_file_update(server, file);
    if (new_version_out) {
        *new_version_out = new_version;
    }
    result = 0;

cleanup:
    if (tmp_fd >= 0) close(tmp_fd);
    if (result != 0 && tmp_path[0]) unlink(tmp_path);
    if (primary_sock >= 0) close(primary_sock);
    ss_status_free(&done_status);
    if (note_out) {
        *note_out = note;
    } else if (note) {
        free(note);
    }
    return result;
}

static void close_ns_socket(ss_server_t *server) {
    if (server->ns_sock >= 0) {
        close(server->ns_sock);
        server->ns_sock = -1;
    }
}

static int connect_to_ns(ss_server_t *server) {
    char port_str[16];
    snprintf(port_str, sizeof(port_str), "%u", server->config.ns_port);
    struct addrinfo hints = {
        .ai_family = AF_UNSPEC,
        .ai_socktype = SOCK_STREAM,
    };
    struct addrinfo *res = NULL;
    int rc = getaddrinfo(server->config.ns_addr, port_str, &hints, &res);
    if (rc != 0) {
        return -1;
    }
    int sock = -1;
    for (struct addrinfo *ai = res; ai; ai = ai->ai_next) {
        sock = socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
        if (sock < 0) continue;
        ss_set_cloexec(sock);
        if (connect(sock, ai->ai_addr, ai->ai_addrlen) == 0) {
            break;
        }
        close(sock);
        sock = -1;
    }
    freeaddrinfo(res);
    if (sock < 0) {
        return -1;
    }
    server->ns_sock = sock;
    return 0;
}

static int parse_register_response(ss_server_t *server, const uint8_t *payload, uint32_t len) {
    ss_pb_reader_t r;
    ss_pb_reader_init(&r, payload, len);
    ss_status_t status = {.error_code = SS_OK};
    uint64_t assigned_id = 0;
    while (r.pos < r.len) {
        uint64_t key;
        if (ss_pb_read_varint(&r, &key) != 0) break;
        uint32_t field = key >> 3;
        uint32_t wire = key & 7;
        if (field == 1 && wire == 2) {
            uint8_t *buf = NULL;
            uint32_t blen = 0;
            if (ss_pb_read_length_prefixed(&r, &buf, &blen) != 0) break;
            ss_pb_reader_t sr;
            ss_pb_reader_init(&sr, buf, blen);
            uint64_t skey;
            while (sr.pos < sr.len) {
                if (ss_pb_read_varint(&sr, &skey) != 0) break;
                uint32_t sfield = skey >> 3;
                uint32_t swire = skey & 7;
                ss_decode_status(&sr, sfield, swire, &status);
            }
            free(buf);
        } else if (field == 2 && wire == 0) {
            ss_pb_read_varint(&r, &assigned_id);
        } else {
            if (ss_pb_skip_field(&r, wire) != 0) break;
        }
    }
    int rc = (status.error_code == SS_OK) ? 0 : -1;
    ss_status_free(&status);
    if (rc == 0 && assigned_id) {
        server->storage.server_id = assigned_id;
    }
    return rc;
}

static int send_register(ss_server_t *server) {
    if (server->ns_sock < 0) return -1;
    ss_file_metadata_t *files = NULL;
    size_t file_count = 0;
    if (ss_storage_list_all(&server->storage, &files, &file_count) != 0) {
        files = NULL;
        file_count = 0;
    }
    ss_pb_writer_t writer;
    if (ss_pb_writer_init(&writer, 256) != 0) {
        free(files);
        return -1;
    }
    if (server->storage.server_id) {
        ss_pb_write_varint(&writer, (1 << 3) | 0);
        ss_pb_write_varint(&writer, server->storage.server_id);
    }
    ss_pb_write_varint(&writer, (2 << 3) | 2);
    ss_pb_write_length_prefixed(&writer, SS_DEFAULT_BIND_ADDR, strlen(SS_DEFAULT_BIND_ADDR));
    ss_pb_write_varint(&writer, (3 << 3) | 0);
    ss_pb_write_varint(&writer, server->config.client_port);
    ss_pb_write_varint(&writer, (4 << 3) | 2);
    ss_pb_write_length_prefixed(&writer, SS_DEFAULT_BIND_ADDR, strlen(SS_DEFAULT_BIND_ADDR));
    ss_pb_write_varint(&writer, (5 << 3) | 0);
    ss_pb_write_varint(&writer, server->config.control_port);
    for (size_t i = 0; i < file_count; ++i) {
        ss_file_summary_msg_t summary;
        fill_summary_from_meta(&files[i], &summary);
        ss_encode_file_summary_field(&writer, 6, &summary);
    }
    free(files);
    uint8_t corr_id[SS_CORRID_LEN];
    random_bytes(corr_id, sizeof(corr_id));
    int rc = ss_proto_send(server->ns_sock, OP_SS_REGISTER, SS_FLAG_REQ, corr_id, writer.data, writer.len);
    ss_pb_writer_free(&writer);
    if (rc != 0) return -1;
    ss_frame_header_t hdr;
    uint8_t *payload = NULL;
    if (recv_frame(server->ns_sock, &hdr, &payload) != 0) {
        free(payload);
        return -1;
    }
    int parse_rc = parse_register_response(server, payload, hdr.payload_len);
    free(payload);
    return parse_rc;
}

static int send_heartbeat(ss_server_t *server) {
    if (server->ns_sock < 0 || !server->storage.server_id) return -1;
    struct statvfs sv;
    uint64_t free_bytes = 0;
    if (statvfs(server->config.data_root, &sv) == 0) {
        free_bytes = (uint64_t)sv.f_bavail * sv.f_frsize;
    }
    uint64_t files = count_loaded_files(&server->storage);
    uint64_t busy = atomic_load_explicit(&server->busy, memory_order_relaxed);
    ss_pb_writer_t writer;
    if (ss_pb_writer_init(&writer, 64) != 0) return -1;
    ss_pb_write_varint(&writer, (1 << 3) | 0);
    ss_pb_write_varint(&writer, server->storage.server_id);
    ss_pb_write_varint(&writer, (2 << 3) | 0);
    ss_pb_write_varint(&writer, free_bytes);
    ss_pb_write_varint(&writer, (3 << 3) | 0);
    ss_pb_write_varint(&writer, files);
    ss_pb_write_varint(&writer, (4 << 3) | 0);
    ss_pb_write_varint(&writer, busy);
    uint8_t corr_id[SS_CORRID_LEN];
    random_bytes(corr_id, sizeof(corr_id));
    int rc = ss_proto_send(server->ns_sock, OP_SS_HEARTBEAT, SS_FLAG_REQ | SS_FLAG_HEARTBEAT, corr_id, writer.data,
                           writer.len);
    ss_pb_writer_free(&writer);
    if (rc != 0) return -1;
    ss_frame_header_t hdr;
    uint8_t *payload = NULL;
    if (recv_frame(server->ns_sock, &hdr, &payload) == 0) {
        free(payload);
    } else {
        free(payload);
        return -1;
    }
    server->last_heartbeat = time(NULL);
    return 0;
}

static int send_file_update_event(ss_server_t *server, ss_file_notify_t *evt) {
    if (!evt) return -1;
    if (server->ns_sock < 0 || !server->storage.server_id) return 0;
    ss_pb_writer_t writer;
    if (ss_pb_writer_init(&writer, 256) != 0) return -1;
    ss_pb_write_varint(&writer, (1 << 3) | 0);
    ss_pb_write_varint(&writer, server->storage.server_id);
    ss_pb_write_varint(&writer, (2 << 3) | 0);
    ss_pb_write_varint(&writer, evt->file_id);
    ss_file_summary_msg_t summary;
    fill_summary_from_meta(&evt->meta, &summary);
    ss_encode_file_summary_field(&writer, 3, &summary);
    uint8_t corr_id[SS_CORRID_LEN];
    random_bytes(corr_id, sizeof(corr_id));
    int rc = ss_proto_send(server->ns_sock, OP_SS_FILE_UPDATE_NOTIFY, SS_FLAG_REQ, corr_id, writer.data, writer.len);
    ss_pb_writer_free(&writer);
    if (rc != 0) return -1;
    ss_frame_header_t hdr;
    uint8_t *payload = NULL;
    if (recv_frame(server->ns_sock, &hdr, &payload) == 0) {
        free(payload);
        return 0;
    }
    free(payload);
    return -1;
}

static int handle_ns_frame(ss_server_t *server, ss_frame_header_t *hdr, uint8_t *payload) {
    if (!(hdr->flags & SS_FLAG_REQ)) {
        return 0;
    }
    int rc = 0;
    switch (hdr->opcode) {
        case OP_SS_CREATE:
            rc = handle_ss_create_req(server, hdr, payload);
            break;
        case OP_SS_DELETE:
            rc = handle_ss_delete_req(server, hdr, payload);
            break;
        case OP_SS_LIST_FILES:
            rc = handle_ss_list_req(server, hdr, payload);
            break;
        case OP_SS_FETCH_FILE:
            rc = handle_ss_fetch_req(server, hdr, payload);
            break;
        case OP_SS_FILE_METADATA_REQUEST:
            rc = handle_ss_metadata_req(server, hdr, payload);
            break;
        case OP_SS_SYNC_REQUEST:
            rc = handle_ss_sync_request(server, hdr, payload);
            break;
        default:
            send_status_resp(server->ns_sock, hdr->opcode, hdr->corr_id, SS_ERR_NOT_IMPLEMENTED, "not implemented");
            break;
    }
    return rc;
}

static void send_basic_error(ss_server_t *server, const ss_frame_header_t *hdr, ss_error_t code,
                             const char *message) {
    send_status_resp(server->ns_sock, hdr->opcode, hdr->corr_id, code, message);
}

static int handle_ss_create_req(ss_server_t *server, const ss_frame_header_t *hdr, uint8_t *payload) {
    ss_ns_create_req_t req;
    if (ss_decode_ss_create_req(payload, hdr->payload_len, &req) != 0) {
        send_basic_error(server, hdr, SS_ERR_BAD_REQUEST, "invalid create request");
        return -1;
    }
    if (req.server_id != server->storage.server_id) {
        send_basic_error(server, hdr, SS_ERR_FORBIDDEN, "wrong server");
        ss_ns_create_req_free(&req);
        return -1;
    }
    int rc = ss_storage_create_file(&server->storage, req.file_id, req.filename, req.owner);
    if (rc != 0) {
        send_basic_error(server, hdr, SS_ERR_CONFLICT, "create failed");
        ss_ns_create_req_free(&req);
        return -1;
    }
    send_basic_error(server, hdr, SS_OK, NULL);
    ss_file_t *file = ss_storage_get_file(&server->storage, req.file_id);
    if (file) {
        pthread_rwlock_rdlock(&file->guard);
        queue_file_update(server, file);
        pthread_rwlock_unlock(&file->guard);
    }
    ss_ns_create_req_free(&req);
    return 0;
}

static int handle_ss_delete_req(ss_server_t *server, const ss_frame_header_t *hdr, uint8_t *payload) {
    ss_ns_delete_req_t req;
    if (ss_decode_ss_delete_req(payload, hdr->payload_len, &req) != 0) {
        send_basic_error(server, hdr, SS_ERR_BAD_REQUEST, "invalid delete request");
        return -1;
    }
    if (req.server_id != server->storage.server_id) {
        send_basic_error(server, hdr, SS_ERR_FORBIDDEN, "wrong server");
        ss_ns_delete_req_free(&req);
        return -1;
    }
    if (file_has_active_sessions(server, req.file_id)) {
        send_basic_error(server, hdr, SS_ERR_FILE_LOCKED, "file busy");
        ss_ns_delete_req_free(&req);
        return -1;
    }
    if (ss_storage_delete_file(&server->storage, req.file_id) != 0) {
        send_basic_error(server, hdr, SS_ERR_NOT_FOUND, "delete failed");
        ss_ns_delete_req_free(&req);
        return -1;
    }
    send_basic_error(server, hdr, SS_OK, NULL);
    ss_ns_delete_req_free(&req);
    return 0;
}

static int send_list_response(ss_server_t *server, const ss_frame_header_t *hdr,
                              ss_file_metadata_t *files, size_t count) {
    ss_file_summary_msg_t *summaries = NULL;
    if (count > 0) {
        summaries = calloc(count, sizeof(*summaries));
        if (!summaries) return -1;
        for (size_t i = 0; i < count; ++i) {
            fill_summary_from_meta(&files[i], &summaries[i]);
        }
    }
    ss_pb_writer_t writer;
    if (ss_pb_writer_init(&writer, 256) != 0) {
        free(summaries);
        return -1;
    }
    if (ss_encode_list_files_resp(&writer, summaries, count, SS_OK, NULL) != 0) {
        ss_pb_writer_free(&writer);
        free(summaries);
        return -1;
    }
    int rc = ss_proto_send(server->ns_sock, OP_SS_LIST_FILES, SS_FLAG_RESP, hdr->corr_id, writer.data, writer.len);
    ss_pb_writer_free(&writer);
    free(summaries);
    return rc;
}

static int handle_ss_list_req(ss_server_t *server, const ss_frame_header_t *hdr, uint8_t *payload) {
    ss_ns_list_req_t req;
    if (ss_decode_ss_list_req(payload, hdr->payload_len, &req) != 0) {
        send_basic_error(server, hdr, SS_ERR_BAD_REQUEST, "invalid list request");
        return -1;
    }
    if (req.server_id != server->storage.server_id) {
        send_basic_error(server, hdr, SS_ERR_FORBIDDEN, "wrong server");
        return -1;
    }
    ss_file_metadata_t *files = NULL;
    size_t count = 0;
    if (ss_storage_list_all(&server->storage, &files, &count) != 0) {
        send_basic_error(server, hdr, SS_ERR_INTERNAL, "list failed");
        return -1;
    }
    int rc = send_list_response(server, hdr, files, count);
    free(files);
    if (rc != 0) {
        send_basic_error(server, hdr, SS_ERR_INTERNAL, "list failed");
    }
    return rc;
}

struct fetch_stream_ctx {
    ss_server_t *server;
    uint8_t corr_id[SS_CORRID_LEN];
};

static int fetch_stream_cb(const uint8_t *data, size_t len, void *ctx) {
    struct fetch_stream_ctx *stream = ctx;
    ss_pb_writer_t writer;
    if (ss_pb_writer_init(&writer, len + 16) != 0) {
        return -1;
    }
    if (ss_encode_fetch_chunk_payload(&writer, data, len) != 0) {
        ss_pb_writer_free(&writer);
        return -1;
    }
    int rc = ss_proto_send(stream->server->ns_sock, OP_SS_FETCH_FILE, SS_FLAG_RESP | SS_FLAG_MORE, stream->corr_id,
                           writer.data, writer.len);
    ss_pb_writer_free(&writer);
    return rc;
}

struct sync_pull_stream_ctx {
    ss_server_t *server;
    int fd;
    uint8_t corr_id[SS_CORRID_LEN];
};

static int sync_pull_stream_cb(const uint8_t *data, size_t len, void *ctx) {
    struct sync_pull_stream_ctx *stream = ctx;
    ss_pb_writer_t writer;
    if (ss_pb_writer_init(&writer, len + 16) != 0) {
        return -1;
    }
    if (ss_encode_fetch_chunk_payload(&writer, data, len) != 0) {
        ss_pb_writer_free(&writer);
        return -1;
    }
    int rc = ss_proto_send(stream->fd, OP_SS_SYNC_PULL, SS_FLAG_RESP | SS_FLAG_MORE, stream->corr_id, writer.data,
                           writer.len);
    ss_pb_writer_free(&writer);
    return rc;
}

static int handle_ss_fetch_req(ss_server_t *server, const ss_frame_header_t *hdr, uint8_t *payload) {
    ss_ns_fetch_req_t req;
    if (ss_decode_ss_fetch_req(payload, hdr->payload_len, &req) != 0) {
        send_basic_error(server, hdr, SS_ERR_BAD_REQUEST, "invalid fetch request");
        return -1;
    }
    if (req.server_id != server->storage.server_id) {
        send_basic_error(server, hdr, SS_ERR_FORBIDDEN, "wrong server");
        return -1;
    }
    ss_file_t *file = ss_storage_get_file(&server->storage, req.file_id);
    if (!file) {
        send_basic_error(server, hdr, SS_ERR_NOT_FOUND, "file not found");
        return -1;
    }
    pthread_rwlock_rdlock(&file->guard);
    uint64_t version = file->meta.version;
    struct fetch_stream_ctx stream_ctx = {.server = server};
    memcpy(stream_ctx.corr_id, hdr->corr_id, SS_CORRID_LEN);
    int rc = ss_storage_stream_file(&server->storage, file, fetch_stream_cb, &stream_ctx);
    pthread_rwlock_unlock(&file->guard);
    ss_pb_writer_t writer;
    if (ss_pb_writer_init(&writer, 64) != 0) {
        return -1;
    }
    ss_error_t code = rc == 0 ? SS_OK : SS_ERR_INTERNAL;
    const char *msg = (rc == 0) ? NULL : "fetch failed";
    if (ss_encode_fetch_done_payload(&writer, code, msg, version) != 0) {
        ss_pb_writer_free(&writer);
        return -1;
    }
    int send_rc = ss_proto_send(server->ns_sock, OP_SS_FETCH_FILE, SS_FLAG_RESP, hdr->corr_id, writer.data,
                                writer.len);
    ss_pb_writer_free(&writer);
    return (rc == 0) ? send_rc : -1;
}

static int handle_ss_metadata_req(ss_server_t *server, const ss_frame_header_t *hdr, uint8_t *payload) {
    ss_ns_metadata_req_t req;
    if (ss_decode_ss_metadata_req(payload, hdr->payload_len, &req) != 0) {
        send_basic_error(server, hdr, SS_ERR_BAD_REQUEST, "invalid metadata request");
        return -1;
    }
    if (req.server_id != server->storage.server_id) {
        send_basic_error(server, hdr, SS_ERR_FORBIDDEN, "wrong server");
        return -1;
    }
    ss_file_t *file = ss_storage_get_file(&server->storage, req.file_id);
    if (!file) {
        send_basic_error(server, hdr, SS_ERR_NOT_FOUND, "file not found");
        return -1;
    }
    pthread_rwlock_rdlock(&file->guard);
    ss_file_summary_msg_t summary;
    fill_summary_from_meta(&file->meta, &summary);
    ss_pb_writer_t writer;
    if (ss_pb_writer_init(&writer, 128) != 0) {
        pthread_rwlock_unlock(&file->guard);
        return -1;
    }
    if (ss_encode_metadata_resp(&writer, &summary, SS_OK, NULL) != 0) {
        pthread_rwlock_unlock(&file->guard);
        ss_pb_writer_free(&writer);
        return -1;
    }
    pthread_rwlock_unlock(&file->guard);
    int rc = ss_proto_send(server->ns_sock, OP_SS_FILE_METADATA_REQUEST, SS_FLAG_RESP, hdr->corr_id, writer.data,
                           writer.len);
    ss_pb_writer_free(&writer);
    return rc;
}

static int handle_ss_sync_pull(ss_server_t *server, int fd, const ss_frame_header_t *hdr, const uint8_t *payload) {
    ss_ss_sync_pull_req_t req;
    if (ss_decode_ss_sync_pull_req(payload, hdr->payload_len, &req) != 0) {
        send_error(fd, hdr->corr_id, OP_SS_SYNC_PULL, SS_ERR_BAD_REQUEST, "invalid sync pull");
        return -1;
    }
    ss_jwt_claims_t claims;
    if (ss_jwt_validate(&server->jwt, req.jwt, &claims) != 0 || claims.file_id != req.file_id ||
        !check_operation(&claims, SS_JWT_OP_SYNC) || !check_audience(server, &claims)) {
        ss_ss_sync_pull_req_free(&req);
        send_error(fd, hdr->corr_id, OP_SS_SYNC_PULL, SS_ERR_FORBIDDEN, "unauthorized");
        return -1;
    }
    ss_file_t *file = ss_storage_get_file(&server->storage, req.file_id);
    if (!file) {
        ss_ss_sync_pull_req_free(&req);
        send_error(fd, hdr->corr_id, OP_SS_SYNC_PULL, SS_ERR_NOT_FOUND, "file missing");
        return -1;
    }
    pthread_rwlock_rdlock(&file->guard);
    ss_file_summary_msg_t summary;
    fill_summary_from_meta(&file->meta, &summary);
    ss_pb_writer_t meta_writer;
    if (ss_pb_writer_init(&meta_writer, 128) != 0) {
        pthread_rwlock_unlock(&file->guard);
        ss_ss_sync_pull_req_free(&req);
        send_error(fd, hdr->corr_id, OP_SS_SYNC_PULL, SS_ERR_INTERNAL, "meta alloc failed");
        return -1;
    }
    ss_encode_file_summary_field(&meta_writer, 1, &summary);
    if (ss_proto_send(fd, OP_SS_SYNC_PULL, SS_FLAG_RESP | SS_FLAG_MORE, hdr->corr_id, meta_writer.data,
                      meta_writer.len) != 0) {
        ss_pb_writer_free(&meta_writer);
        pthread_rwlock_unlock(&file->guard);
        ss_ss_sync_pull_req_free(&req);
        return -1;
    }
    ss_pb_writer_free(&meta_writer);
    struct sync_pull_stream_ctx stream_ctx = {
        .server = server,
        .fd = fd,
    };
    memcpy(stream_ctx.corr_id, hdr->corr_id, SS_CORRID_LEN);
    int rc = ss_storage_stream_file(&server->storage, file, sync_pull_stream_cb, &stream_ctx);
    pthread_rwlock_unlock(&file->guard);
    ss_ss_sync_pull_req_free(&req);
    ss_pb_writer_t done_writer;
    if (ss_pb_writer_init(&done_writer, 64) != 0) {
        return -1;
    }
    ss_error_t status = (rc == 0) ? SS_OK : SS_ERR_INTERNAL;
    const char *msg = (rc == 0) ? NULL : "stream failed";
    ss_encode_fetch_done_payload(&done_writer, status, msg, summary.version);
    int send_rc = ss_proto_send(fd, OP_SS_SYNC_PULL, SS_FLAG_RESP, hdr->corr_id, done_writer.data, done_writer.len);
    ss_pb_writer_free(&done_writer);
    return (rc == 0) ? send_rc : -1;
}

static int handle_ss_sync_request(ss_server_t *server, const ss_frame_header_t *hdr, uint8_t *payload) {
    ss_ns_sync_request_t req;
    if (ss_decode_ss_sync_request(payload, hdr->payload_len, &req) != 0) {
        send_basic_error(server, hdr, SS_ERR_BAD_REQUEST, "invalid sync request");
        return -1;
    }
    char *note = NULL;
    uint64_t new_version = 0;
    int rc = perform_sync_with_primary(server, &req, &note, &new_version);
    bool success = (rc == 0);
    ss_pb_writer_t writer;
    if (ss_pb_writer_init(&writer, 128) != 0) {
        free(note);
        ss_ns_sync_request_free(&req);
        return -1;
    }
    ss_error_t status_code = success ? SS_OK : SS_ERR_INTERNAL;
    const char *status_msg = success ? NULL : (note ? note : "sync failed");
    const char *note_field = success ? NULL : (note ? note : "sync failed");
    if (ss_encode_sync_result_payload(&writer, req.file_id, success, note_field,
                                      new_version, status_code, status_msg) != 0) {
        ss_pb_writer_free(&writer);
        free(note);
        ss_ns_sync_request_free(&req);
        return -1;
    }
    ss_proto_send(server->ns_sock, OP_SS_SYNC_REQUEST, SS_FLAG_RESP, hdr->corr_id, writer.data, writer.len);
    ss_pb_writer_free(&writer);
    free(note);
    ss_ns_sync_request_free(&req);
    return rc;
}

static void free_notify_list(ss_file_notify_t *head) {
    while (head) {
        ss_file_notify_t *next = head->next;
        free(head);
        head = next;
    }
}

static int ensure_ns_registered(ss_server_t *server) {
    if (server->ns_sock >= 0) {
        return 0;
    }
    if (connect_to_ns(server) != 0) {
        return -1;
    }
    if (send_register(server) != 0) {
        close_ns_socket(server);
        return -1;
    }
    server->last_heartbeat = 0;
    return 0;
}

static void requeue_updates_front(ss_server_t *server, ss_file_notify_t *updates) {
    if (!updates) return;
    ss_file_notify_t *tail = updates;
    while (tail->next) tail = tail->next;
    pthread_mutex_lock(&server->notify_lock);
    tail->next = server->notify_head;
    server->notify_head = updates;
    if (!server->notify_tail) {
        server->notify_tail = tail;
    }
    pthread_cond_signal(&server->notify_cond);
    pthread_mutex_unlock(&server->notify_lock);
}

static void *ns_control_thread(void *arg) {
    ss_server_t *server = arg;
    while (!server->shutting_down) {
        if (ensure_ns_registered(server) != 0) {
            struct timespec ts = {.tv_sec = 0, .tv_nsec = 500000000};
            nanosleep(&ts, NULL);
            continue;
        }
        ss_file_notify_t *updates = dequeue_updates(server);
        while (updates) {
            ss_file_notify_t *next = updates->next;
            if (send_file_update_event(server, updates) != 0) {
                requeue_updates_front(server, updates);
                close_ns_socket(server);
                updates = NULL;
                break;
            }
            free(updates);
            updates = next;
        }
        time_t now_sec = time(NULL);
        if (server->ns_sock >= 0 &&
            (server->last_heartbeat == 0 || now_sec - server->last_heartbeat >= 5)) {
            if (send_heartbeat(server) != 0) {
                close_ns_socket(server);
                continue;
            }
        }
        struct pollfd pfd = {.fd = server->ns_sock, .events = POLLIN};
        int prc = poll(&pfd, 1, 200);
        if (prc > 0 && (pfd.revents & POLLIN)) {
            ss_frame_header_t hdr;
            uint8_t *payload = NULL;
            if (recv_frame(server->ns_sock, &hdr, &payload) != 0) {
                free(payload);
                close_ns_socket(server);
            } else {
                handle_ns_frame(server, &hdr, payload);
                free(payload);
            }
        } else if (prc < 0 && errno != EINTR) {
            close_ns_socket(server);
        } else if (prc == 0) {
            pthread_mutex_lock(&server->notify_lock);
            if (!server->notify_head && !server->shutting_down) {
                struct timespec ts;
                clock_gettime(CLOCK_REALTIME, &ts);
                ts.tv_nsec += 500000000;
                if (ts.tv_nsec >= 1000000000) {
                    ts.tv_sec++;
                    ts.tv_nsec -= 1000000000;
                }
                pthread_cond_timedwait(&server->notify_cond, &server->notify_lock, &ts);
            }
            pthread_mutex_unlock(&server->notify_lock);
        }
    }
    close_ns_socket(server);
    ss_file_notify_t *pending = dequeue_updates(server);
    free_notify_list(pending);
    return NULL;
}

static int recv_frame(int fd, ss_frame_header_t *hdr, uint8_t **payload_out) {
    if (ss_proto_read_header(fd, hdr) != 0) return -1;
    uint8_t *payload = NULL;
    if (hdr->payload_len > 0) {
        payload = malloc(hdr->payload_len);
        if (!payload) return -1;
        if (ss_proto_read_payload(fd, payload, hdr->payload_len) != 0) {
            free(payload);
            return -1;
        }
        uint32_t crc = ss_crc32c(0, payload, hdr->payload_len);
        if (crc != hdr->crc32c) {
            free(payload);
            return -1;
        }
    }
    *payload_out = payload;
    return 0;
}

static int create_listener(uint16_t port) {
    int fd = socket(AF_INET6, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    int opt = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    opt = 0;
    setsockopt(fd, IPPROTO_IPV6, IPV6_V6ONLY, &opt, sizeof(opt));
    struct sockaddr_in6 addr = {0};
    addr.sin6_family = AF_INET6;
    addr.sin6_addr = in6addr_any;
    addr.sin6_port = htons(port);
    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        close(fd);
        return -1;
    }
    if (listen(fd, SS_DEFAULT_BACKLOG) != 0) {
        close(fd);
        return -1;
    }
    return fd;
}

static int send_read_response(int fd, const uint8_t corr_id[SS_CORRID_LEN], const char *data, size_t len,
                              uint64_t version) {
    size_t offset = 0;
    while (offset < len) {
        size_t chunk = len - offset;
        if (chunk > SS_READ_CHUNK_MAX) chunk = SS_READ_CHUNK_MAX;
        ss_pb_writer_t chunk_writer;
        if (ss_pb_writer_init(&chunk_writer, chunk + 16) != 0) return -1;
        ss_pb_write_varint(&chunk_writer, (1 << 3) | 2);
        ss_pb_write_length_prefixed(&chunk_writer, data + offset, (uint32_t)chunk);
        uint16_t flags = SS_FLAG_RESP | SS_FLAG_MORE;
        if (offset + chunk == len) {
            flags = SS_FLAG_RESP;
        }
        if (ss_proto_send(fd, OP_CLIENT_READ, flags, corr_id, chunk_writer.data, chunk_writer.len) != 0) {
            ss_pb_writer_free(&chunk_writer);
            return -1;
        }
        ss_pb_writer_free(&chunk_writer);
        offset += chunk;
    }
    ss_status_t status = {.error_code = SS_OK};
    ss_pb_writer_t done_writer;
    if (ss_pb_writer_init(&done_writer, 64) != 0) return -1;
    ss_pb_write_varint(&done_writer, (1 << 3) | 2);
    ss_pb_writer_t status_writer;
    ss_pb_writer_init(&status_writer, 32);
    ss_encode_status(&status_writer, &status);
    ss_pb_write_length_prefixed(&done_writer, status_writer.data, status_writer.len);
    ss_pb_writer_free(&status_writer);
    ss_pb_write_varint(&done_writer, (2 << 3) | 0);
    ss_pb_write_varint(&done_writer, version);
    int rc = ss_proto_send(fd, OP_CLIENT_READ, SS_FLAG_RESP, corr_id, done_writer.data, done_writer.len);
    ss_pb_writer_free(&done_writer);
    return rc;
}

static int handle_client_read(ss_server_t *server, int fd, const uint8_t corr_id[SS_CORRID_LEN],
                              const uint8_t *payload, uint32_t payload_len) {
    ss_client_read_req_t req;
    if (ss_decode_client_read_req(payload, payload_len, &req) != 0) {
        return send_error(fd, corr_id, OP_CLIENT_READ, SS_ERR_BAD_REQUEST, "invalid read request");
    }
    ss_jwt_claims_t claims;
    if (ss_jwt_validate(&server->jwt, req.jwt, &claims) != 0) {
        ss_client_read_req_free(&req);
        return send_error(fd, corr_id, OP_CLIENT_READ, SS_ERR_UNAUTHORIZED, "invalid token");
    }
    if (claims.file_id != req.file_id || !check_operation(&claims, "READ") || !check_audience(server, &claims)) {
        ss_client_read_req_free(&req);
        return send_error(fd, corr_id, OP_CLIENT_READ, SS_ERR_FORBIDDEN, "unauthorized");
    }
    ss_file_t *file = ss_storage_get_file(&server->storage, req.file_id);
    if (!file) {
        ss_client_read_req_free(&req);
        return send_error(fd, corr_id, OP_CLIENT_READ, SS_ERR_NOT_FOUND, "file not found");
    }
    pthread_rwlock_rdlock(&file->guard);
    char *content = NULL;
    size_t content_len = 0;
    int rc = ss_storage_materialize(&server->storage, file, &content, &content_len);
    uint64_t version = file->meta.version;
    pthread_rwlock_unlock(&file->guard);
    ss_client_read_req_free(&req);
    if (rc != 0) {
        free(content);
        return send_error(fd, corr_id, OP_CLIENT_READ, SS_ERR_INTERNAL, "read failed");
    }
    rc = send_read_response(fd, corr_id, content, content_len, version);
    free(content);
    return rc;
}

static int handle_client_write_begin(ss_server_t *server, int fd, const uint8_t corr_id[SS_CORRID_LEN],
                                     const uint8_t *payload, uint32_t payload_len) {
    ss_client_write_begin_req_t req;
    if (ss_decode_client_write_begin_req(payload, payload_len, &req) != 0) {
        return send_status_resp(fd, OP_CLIENT_WRITE_BEGIN, corr_id, SS_ERR_BAD_REQUEST, "invalid request");
    }
    ss_jwt_claims_t claims;
    if (ss_jwt_validate(&server->jwt, req.jwt, &claims) != 0 || claims.file_id != req.file_id ||
        !check_operation(&claims, "WRITE") || !check_audience(server, &claims)) {
        ss_client_write_begin_free(&req);
        return send_status_resp(fd, OP_CLIENT_WRITE_BEGIN, corr_id, SS_ERR_FORBIDDEN, "unauthorized");
    }
    ss_file_t *file = ss_storage_get_file(&server->storage, req.file_id);
    if (!file) {
        ss_client_write_begin_free(&req);
        return send_status_resp(fd, OP_CLIENT_WRITE_BEGIN, corr_id, SS_ERR_NOT_FOUND, "file not found");
    }
    pthread_rwlock_rdlock(&file->guard);
    if (req.expected_version && req.expected_version != file->meta.version) {
        pthread_rwlock_unlock(&file->guard);
        ss_client_write_begin_free(&req);
        return send_status_resp(fd, OP_CLIENT_WRITE_BEGIN, corr_id, SS_ERR_CONFLICT, "stale version");
    }
    if (req.sentence_number == 0 || req.sentence_number > ss_piece_tree_size(file->tree)) {
        pthread_rwlock_unlock(&file->guard);
        ss_client_write_begin_free(&req);
        return send_status_resp(fd, OP_CLIENT_WRITE_BEGIN, corr_id, SS_ERR_BAD_REQUEST, "invalid sentence");
    }
    ss_ptree_node_t *node = ss_piece_tree_select(file->tree, req.sentence_number);
    if (!node) {
        pthread_rwlock_unlock(&file->guard);
        ss_client_write_begin_free(&req);
        return send_status_resp(fd, OP_CLIENT_WRITE_BEGIN, corr_id, SS_ERR_INTERNAL, "select failed");
    }
    char *sentence = NULL;
    size_t sentence_len = 0;
    if (ss_storage_read_sentence(&server->storage, file, node, &sentence, &sentence_len) != 0) {
        pthread_rwlock_unlock(&file->guard);
        ss_client_write_begin_free(&req);
        return send_status_resp(fd, OP_CLIENT_WRITE_BEGIN, corr_id, SS_ERR_INTERNAL, "read sentence failed");
    }
    pthread_rwlock_unlock(&file->guard);
    if (ss_session_lock_sentence(&server->sessions, req.file_id, node->node_id, fd, corr_id) != 0) {
        free(sentence);
        ss_client_write_begin_free(&req);
        return send_status_resp(fd, OP_CLIENT_WRITE_BEGIN, corr_id, SS_ERR_FILE_LOCKED, "sentence locked");
    }
    ss_write_session_t *session =
        ss_session_begin(&server->sessions, req.file_id, node->node_id, claims.user_id, req.expected_version, fd,
                         corr_id, node, sentence);
    free(sentence);
    ss_client_write_begin_free(&req);
    if (!session) {
        ss_session_unlock_sentence(&server->sessions, req.file_id, node->node_id, fd);
        return send_status_resp(fd, OP_CLIENT_WRITE_BEGIN, corr_id, SS_ERR_INTERNAL, "session failed");
    }
    return send_status_resp(fd, OP_CLIENT_WRITE_BEGIN, corr_id, SS_OK, NULL);
}

static int handle_client_write_apply(ss_server_t *server, int fd, const uint8_t corr_id[SS_CORRID_LEN],
                                     const uint8_t *payload, uint32_t payload_len) {
    (void)server;
    ss_client_write_apply_req_t req;
    if (ss_decode_client_write_apply_req(payload, payload_len, &req) != 0) {
        return send_status_resp(fd, OP_CLIENT_WRITE_APPLY, corr_id, SS_ERR_BAD_REQUEST, "invalid request");
    }
    ss_write_session_t *session = ss_session_get(&server->sessions, fd, corr_id);
    if (!session) {
        ss_client_write_apply_free(&req);
        return send_status_resp(fd, OP_CLIENT_WRITE_APPLY, corr_id, SS_ERR_CONFLICT, "no session");
    }
    if (ss_session_apply(session, req.word_index, req.content) != 0) {
        ss_client_write_apply_free(&req);
        return send_status_resp(fd, OP_CLIENT_WRITE_APPLY, corr_id, SS_ERR_BAD_REQUEST, "invalid apply");
    }
    ss_client_write_apply_free(&req);
    return send_status_resp(fd, OP_CLIENT_WRITE_APPLY, corr_id, SS_OK, NULL);
}

static int handle_client_write_commit(ss_server_t *server, int fd, const uint8_t corr_id[SS_CORRID_LEN],
                                      const uint8_t *payload, uint32_t payload_len) {
    (void)payload;
    (void)payload_len;
    ss_write_session_t *session = ss_session_get(&server->sessions, fd, corr_id);
    if (!session) {
        return send_status_resp(fd, OP_CLIENT_WRITE_COMMIT, corr_id, SS_ERR_CONFLICT, "no session");
    }
    ss_file_t *file = ss_storage_get_file(&server->storage, session->file_id);
    if (!file) {
        ss_session_unlock_sentence(&server->sessions, session->file_id, session->sentence_id, fd);
        ss_session_end(&server->sessions, fd, corr_id);
        return send_status_resp(fd, OP_CLIENT_WRITE_COMMIT, corr_id, SS_ERR_NOT_FOUND, "file missing");
    }
    char *text = NULL;
    if (ss_session_materialize(session, &text) != 0) {
        ss_session_unlock_sentence(&server->sessions, session->file_id, session->sentence_id, fd);
        ss_session_end(&server->sessions, fd, corr_id);
        return send_status_resp(fd, OP_CLIENT_WRITE_COMMIT, corr_id, SS_ERR_INTERNAL, "materialize failed");
    }
    pthread_rwlock_wrlock(&file->guard);
    uint64_t new_version = 0;
    int rc = ss_storage_write_commit(&server->storage, file, session, text, strlen(text), session->user_id, &new_version);
    pthread_rwlock_unlock(&file->guard);
    free(text);
    ss_session_unlock_sentence(&server->sessions, session->file_id, session->sentence_id, fd);
    ss_session_end(&server->sessions, fd, corr_id);
    if (rc != 0) {
        return send_status_resp(fd, OP_CLIENT_WRITE_COMMIT, corr_id, SS_ERR_INTERNAL, "commit failed");
    }
    queue_file_update(server, file);
    return send_status_u64_resp(fd, OP_CLIENT_WRITE_COMMIT, corr_id, SS_OK, NULL, 2, new_version);
}

static int handle_client_undo(ss_server_t *server, int fd, const uint8_t corr_id[SS_CORRID_LEN],
                              const uint8_t *payload, uint32_t payload_len) {
    ss_client_undo_req_t req;
    if (ss_decode_client_undo_req(payload, payload_len, &req) != 0) {
        return send_status_resp(fd, OP_CLIENT_UNDO, corr_id, SS_ERR_BAD_REQUEST, "invalid request");
    }
    ss_jwt_claims_t claims;
    if (ss_jwt_validate(&server->jwt, req.jwt, &claims) != 0 || claims.file_id != req.file_id ||
        !check_operation(&claims, "UNDO") || !check_audience(server, &claims)) {
        ss_client_undo_req_free(&req);
        return send_status_resp(fd, OP_CLIENT_UNDO, corr_id, SS_ERR_FORBIDDEN, "unauthorized");
    }
    if (ss_session_has_locks(&server->sessions, req.file_id) ||
        ss_session_has_sessions(&server->sessions, req.file_id)) {
        ss_client_undo_req_free(&req);
        return send_status_resp(fd, OP_CLIENT_UNDO, corr_id, SS_ERR_FILE_LOCKED, "active writers");
    }
    ss_file_t *file = ss_storage_get_file(&server->storage, req.file_id);
    if (!file) {
        ss_client_undo_req_free(&req);
        return send_status_resp(fd, OP_CLIENT_UNDO, corr_id, SS_ERR_NOT_FOUND, "file missing");
    }
    pthread_rwlock_wrlock(&file->guard);
    uint64_t new_version = 0;
    int rc = ss_storage_undo(&server->storage, file, claims.user_id, &new_version);
    pthread_rwlock_unlock(&file->guard);
    ss_client_undo_req_free(&req);
    if (rc != 0) {
        return send_status_resp(fd, OP_CLIENT_UNDO, corr_id, SS_ERR_CONFLICT, "undo unavailable");
    }
    queue_file_update(server, file);
    return send_status_u64_resp(fd, OP_CLIENT_UNDO, corr_id, SS_OK, NULL, 2, new_version);
}

static int handle_checkpoint_create(ss_server_t *server, int fd, const uint8_t corr_id[SS_CORRID_LEN],
                                    const uint8_t *payload, uint32_t payload_len) {
    ss_client_checkpoint_create_req_t req;
    if (ss_decode_client_checkpoint_create_req(payload, payload_len, &req) != 0) {
        return send_status_resp(fd, OP_CLIENT_CHECKPOINT_CREATE, corr_id, SS_ERR_BAD_REQUEST, "invalid request");
    }
    ss_jwt_claims_t claims;
    if (ss_jwt_validate(&server->jwt, req.jwt, &claims) != 0 || claims.file_id != req.file_id ||
        !check_operation(&claims, "CHECKPOINT_CREATE") || !check_audience(server, &claims)) {
        ss_client_checkpoint_create_req_free(&req);
        return send_status_resp(fd, OP_CLIENT_CHECKPOINT_CREATE, corr_id, SS_ERR_FORBIDDEN, "unauthorized");
    }
    ss_file_t *file = ss_storage_get_file(&server->storage, req.file_id);
    if (!file) {
        ss_client_checkpoint_create_req_free(&req);
        return send_status_resp(fd, OP_CLIENT_CHECKPOINT_CREATE, corr_id, SS_ERR_NOT_FOUND, "file missing");
    }
    pthread_rwlock_wrlock(&file->guard);
    uint64_t version = 0;
    int rc = ss_storage_checkpoint_create(&server->storage, file, req.tag, &version);
    pthread_rwlock_unlock(&file->guard);
    ss_client_checkpoint_create_req_free(&req);
    if (rc != 0) {
        return send_status_resp(fd, OP_CLIENT_CHECKPOINT_CREATE, corr_id, SS_ERR_INTERNAL, "checkpoint failed");
    }
    return send_status_u64_resp(fd, OP_CLIENT_CHECKPOINT_CREATE, corr_id, SS_OK, NULL, 2, version);
}

static int handle_checkpoint_view(ss_server_t *server, int fd, const uint8_t corr_id[SS_CORRID_LEN],
                                  const uint8_t *payload, uint32_t payload_len) {
    ss_client_checkpoint_view_req_t req;
    if (ss_decode_client_checkpoint_view_req(payload, payload_len, &req) != 0) {
        return send_status_resp(fd, OP_CLIENT_CHECKPOINT_VIEW, corr_id, SS_ERR_BAD_REQUEST, "invalid request");
    }
    ss_jwt_claims_t claims;
    if (ss_jwt_validate(&server->jwt, req.jwt, &claims) != 0 || claims.file_id != req.file_id ||
        !check_operation(&claims, "CHECKPOINT_VIEW") || !check_audience(server, &claims)) {
        ss_client_checkpoint_view_req_free(&req);
        return send_status_resp(fd, OP_CLIENT_CHECKPOINT_VIEW, corr_id, SS_ERR_FORBIDDEN, "unauthorized");
    }
    ss_file_t *file = ss_storage_get_file(&server->storage, req.file_id);
    if (!file) {
        ss_client_checkpoint_view_req_free(&req);
        return send_status_resp(fd, OP_CLIENT_CHECKPOINT_VIEW, corr_id, SS_ERR_NOT_FOUND, "file missing");
    }
    char *data = NULL;
    size_t len = 0;
    uint64_t version = 0;
    if (ss_storage_checkpoint_view(&server->storage, file, req.tag, &data, &len, &version) != 0) {
        ss_client_checkpoint_view_req_free(&req);
        free(data);
        return send_status_resp(fd, OP_CLIENT_CHECKPOINT_VIEW, corr_id, SS_ERR_NOT_FOUND, "checkpoint missing");
    }
    size_t offset = 0;
    while (offset < len) {
        size_t chunk = len - offset;
        if (chunk > SS_READ_CHUNK_MAX) chunk = SS_READ_CHUNK_MAX;
        ss_pb_writer_t writer;
        if (ss_pb_writer_init(&writer, chunk + 16) != 0) {
            free(data);
            ss_client_checkpoint_view_req_free(&req);
            return -1;
        }
        ss_pb_write_varint(&writer, (1 << 3) | 2);
        ss_pb_write_length_prefixed(&writer, data + offset, (uint32_t)chunk);
        if (ss_proto_send(fd, OP_CLIENT_CHECKPOINT_VIEW, SS_FLAG_RESP | SS_FLAG_MORE, corr_id, writer.data,
                          writer.len) != 0) {
            ss_pb_writer_free(&writer);
            free(data);
            ss_client_checkpoint_view_req_free(&req);
            return -1;
        }
        ss_pb_writer_free(&writer);
        offset += chunk;
    }
    free(data);
    ss_client_checkpoint_view_req_free(&req);
    return send_status_u64_resp(fd, OP_CLIENT_CHECKPOINT_VIEW, corr_id, SS_OK, NULL, 2, version);
}

static int handle_checkpoint_revert(ss_server_t *server, int fd, const uint8_t corr_id[SS_CORRID_LEN],
                                    const uint8_t *payload, uint32_t payload_len) {
    ss_client_checkpoint_revert_req_t req;
    if (ss_decode_client_checkpoint_revert_req(payload, payload_len, &req) != 0) {
        return send_status_resp(fd, OP_CLIENT_CHECKPOINT_REVERT, corr_id, SS_ERR_BAD_REQUEST, "invalid request");
    }
    ss_jwt_claims_t claims;
    if (ss_jwt_validate(&server->jwt, req.jwt, &claims) != 0 || claims.file_id != req.file_id ||
        !check_operation(&claims, "CHECKPOINT_REVERT") || !check_audience(server, &claims)) {
        ss_client_checkpoint_revert_req_free(&req);
        return send_status_resp(fd, OP_CLIENT_CHECKPOINT_REVERT, corr_id, SS_ERR_FORBIDDEN, "unauthorized");
    }
    ss_file_t *file = ss_storage_get_file(&server->storage, req.file_id);
    if (!file) {
        ss_client_checkpoint_revert_req_free(&req);
        return send_status_resp(fd, OP_CLIENT_CHECKPOINT_REVERT, corr_id, SS_ERR_NOT_FOUND, "file missing");
    }
    pthread_rwlock_wrlock(&file->guard);
    uint64_t new_version = 0;
    int rc = ss_storage_checkpoint_revert(&server->storage, file, req.tag, claims.user_id, &new_version);
    pthread_rwlock_unlock(&file->guard);
    ss_client_checkpoint_revert_req_free(&req);
    if (rc != 0) {
        return send_status_resp(fd, OP_CLIENT_CHECKPOINT_REVERT, corr_id, SS_ERR_INTERNAL, "revert failed");
    }
    queue_file_update(server, file);
    return send_status_u64_resp(fd, OP_CLIENT_CHECKPOINT_REVERT, corr_id, SS_OK, NULL, 2, new_version);
}

static int handle_checkpoint_list(ss_server_t *server, int fd, const uint8_t corr_id[SS_CORRID_LEN],
                                  const uint8_t *payload, uint32_t payload_len) {
    ss_client_checkpoint_list_req_t req;
    if (ss_decode_client_checkpoint_list_req(payload, payload_len, &req) != 0) {
        return send_status_resp(fd, OP_CLIENT_CHECKPOINT_LIST, corr_id, SS_ERR_BAD_REQUEST, "invalid request");
    }
    ss_jwt_claims_t claims;
    if (ss_jwt_validate(&server->jwt, req.jwt, &claims) != 0 || claims.file_id != req.file_id ||
        !check_operation(&claims, "CHECKPOINT_LIST") || !check_audience(server, &claims)) {
        ss_client_checkpoint_list_req_free(&req);
        return send_status_resp(fd, OP_CLIENT_CHECKPOINT_LIST, corr_id, SS_ERR_FORBIDDEN, "unauthorized");
    }
    ss_file_t *file = ss_storage_get_file(&server->storage, req.file_id);
    if (!file) {
        ss_client_checkpoint_list_req_free(&req);
        return send_status_resp(fd, OP_CLIENT_CHECKPOINT_LIST, corr_id, SS_ERR_NOT_FOUND, "file missing");
    }
    char **tags = NULL;
    size_t count = 0;
    if (ss_storage_checkpoint_list(&server->storage, file, &tags, &count) != 0) {
        ss_client_checkpoint_list_req_free(&req);
        return send_status_resp(fd, OP_CLIENT_CHECKPOINT_LIST, corr_id, SS_ERR_INTERNAL, "list failed");
    }
    ss_pb_writer_t writer;
    if (ss_pb_writer_init(&writer, 128) != 0) {
        for (size_t i = 0; i < count; ++i) free(tags[i]);
        free(tags);
        ss_client_checkpoint_list_req_free(&req);
        return -1;
    }
    encode_status_field(&writer, SS_OK, NULL);
    for (size_t i = 0; i < count; ++i) {
        ss_pb_write_varint(&writer, (2 << 3) | 2);
        ss_pb_write_length_prefixed(&writer, tags[i], (uint32_t)strlen(tags[i]));
        free(tags[i]);
    }
    free(tags);
    ss_client_checkpoint_list_req_free(&req);
    int rc = ss_proto_send(fd, OP_CLIENT_CHECKPOINT_LIST, SS_FLAG_RESP, corr_id, writer.data, writer.len);
    ss_pb_writer_free(&writer);
    return rc;
}

static int handle_client_stream(ss_server_t *server, int fd, const uint8_t corr_id[SS_CORRID_LEN],
                                const uint8_t *payload, uint32_t payload_len) {
    ss_client_stream_req_t req;
    if (ss_decode_client_stream_req(payload, payload_len, &req) != 0) {
        return send_error(fd, corr_id, OP_CLIENT_STREAM, SS_ERR_BAD_REQUEST, "invalid request");
    }
    ss_jwt_claims_t claims;
    if (ss_jwt_validate(&server->jwt, req.jwt, &claims) != 0 || claims.file_id != req.file_id ||
        !check_operation(&claims, "STREAM") || !check_audience(server, &claims)) {
        ss_client_stream_req_free(&req);
        return send_error(fd, corr_id, OP_CLIENT_STREAM, SS_ERR_FORBIDDEN, "unauthorized");
    }
    ss_file_t *file = ss_storage_get_file(&server->storage, req.file_id);
    if (!file) {
        ss_client_stream_req_free(&req);
        return send_error(fd, corr_id, OP_CLIENT_STREAM, SS_ERR_NOT_FOUND, "file not found");
    }
    pthread_rwlock_rdlock(&file->guard);
    char *content = NULL;
    size_t len = 0;
    if (ss_storage_materialize(&server->storage, file, &content, &len) != 0) {
        pthread_rwlock_unlock(&file->guard);
        ss_client_stream_req_free(&req);
        free(content);
        return send_error(fd, corr_id, OP_CLIENT_STREAM, SS_ERR_INTERNAL, "stream failed");
    }
    uint64_t version = file->meta.version;
    pthread_rwlock_unlock(&file->guard);
    size_t pos = 0;
    while (pos < len) {
        while (pos < len && content[pos] == ' ') pos++;
        if (pos >= len) break;
        size_t start = pos;
        while (pos < len && content[pos] != ' ') pos++;
        size_t word_len = pos - start;
        if (word_len == 0) continue;
        ss_pb_writer_t writer;
        if (ss_pb_writer_init(&writer, word_len + 16) != 0) {
            free(content);
            ss_client_stream_req_free(&req);
            return -1;
        }
        ss_pb_write_varint(&writer, (1 << 3) | 2);
        ss_pb_write_length_prefixed(&writer, content + start, (uint32_t)word_len);
        if (ss_proto_send(fd, OP_CLIENT_STREAM, SS_FLAG_RESP | SS_FLAG_MORE, corr_id, writer.data, writer.len) != 0) {
            ss_pb_writer_free(&writer);
            free(content);
            ss_client_stream_req_free(&req);
            return -1;
        }
        ss_pb_writer_free(&writer);
        struct timespec req_ts = {.tv_sec = 0, .tv_nsec = SS_STREAM_DELAY_NS};
        nanosleep(&req_ts, NULL);
    }
    free(content);
    ss_client_stream_req_free(&req);
    return send_status_u64_resp(fd, OP_CLIENT_STREAM, corr_id, SS_OK, NULL, 2, version);
}

static int handle_client_connection(void *ctx, const ss_client_job_t *job) {
    ss_server_t *server = ctx;
    atomic_fetch_add_explicit(&server->busy, 1, memory_order_relaxed);
    int fd = job->fd;
    ss_frame_header_t hdr;
    if (ss_proto_read_header(fd, &hdr) != 0) {
        close(fd);
        atomic_fetch_sub_explicit(&server->busy, 1, memory_order_relaxed);
        return -1;
    }
    if (hdr.payload_len > (128 * 1024 * 1024)) {
        close(fd);
        atomic_fetch_sub_explicit(&server->busy, 1, memory_order_relaxed);
        return -1;
    }
    uint8_t *payload = NULL;
    if (hdr.payload_len > 0) {
        payload = malloc(hdr.payload_len);
        if (!payload) {
            close(fd);
            atomic_fetch_sub_explicit(&server->busy, 1, memory_order_relaxed);
            return -1;
        }
        if (ss_proto_read_payload(fd, payload, hdr.payload_len) != 0) {
            free(payload);
            close(fd);
            atomic_fetch_sub_explicit(&server->busy, 1, memory_order_relaxed);
            return -1;
        }
        uint32_t crc = ss_crc32c(0, payload, hdr.payload_len);
        if (crc != hdr.crc32c) {
            free(payload);
            close(fd);
            atomic_fetch_sub_explicit(&server->busy, 1, memory_order_relaxed);
            return -1;
        }
    }
    int rc = -1;
    switch (hdr.opcode) {
        case OP_CLIENT_READ:
            rc = handle_client_read(server, fd, hdr.corr_id, payload, hdr.payload_len);
            break;
        case OP_CLIENT_STREAM:
            rc = handle_client_stream(server, fd, hdr.corr_id, payload, hdr.payload_len);
            break;
        case OP_CLIENT_WRITE_BEGIN:
            rc = handle_client_write_begin(server, fd, hdr.corr_id, payload, hdr.payload_len);
            break;
        case OP_CLIENT_WRITE_APPLY:
            rc = handle_client_write_apply(server, fd, hdr.corr_id, payload, hdr.payload_len);
            break;
        case OP_CLIENT_WRITE_COMMIT:
            rc = handle_client_write_commit(server, fd, hdr.corr_id, payload, hdr.payload_len);
            break;
        case OP_CLIENT_UNDO:
            rc = handle_client_undo(server, fd, hdr.corr_id, payload, hdr.payload_len);
            break;
        case OP_CLIENT_CHECKPOINT_CREATE:
            rc = handle_checkpoint_create(server, fd, hdr.corr_id, payload, hdr.payload_len);
            break;
        case OP_CLIENT_CHECKPOINT_VIEW:
            rc = handle_checkpoint_view(server, fd, hdr.corr_id, payload, hdr.payload_len);
            break;
        case OP_CLIENT_CHECKPOINT_REVERT:
            rc = handle_checkpoint_revert(server, fd, hdr.corr_id, payload, hdr.payload_len);
            break;
        case OP_CLIENT_CHECKPOINT_LIST:
            rc = handle_checkpoint_list(server, fd, hdr.corr_id, payload, hdr.payload_len);
            break;
        case OP_SS_SYNC_PULL:
            rc = handle_ss_sync_pull(server, fd, &hdr, payload);
            break;
        default:
            rc = send_error(fd, hdr.corr_id, hdr.opcode, SS_ERR_NOT_IMPLEMENTED, "opcode not implemented");
            break;
    }
    free(payload);
    close(fd);
    atomic_fetch_sub_explicit(&server->busy, 1, memory_order_relaxed);
    return rc;
}

static void *acceptor_thread_main(void *arg) {
    ss_server_t *server = arg;
    struct pollfd fds[1];
    fds[0].fd = server->client_listener;
    fds[0].events = POLLIN;
    while (!server->shutting_down) {
        int rc = poll(fds, 1, 1000);
        if (rc < 0) {
            if (errno == EINTR) continue;
            break;
        }
        if (rc == 0) continue;
        if (fds[0].revents & POLLIN) {
            struct sockaddr_storage addr;
            socklen_t addrlen = sizeof(addr);
            int client_fd = accept(server->client_listener, (struct sockaddr *)&addr, &addrlen);
            if (client_fd < 0) continue;
            ss_client_job_t job = {.fd = client_fd, .addr = addr, .addr_len = addrlen};
            if (ss_worker_pool_submit(server->worker_pool, &job) != 0) {
                close(client_fd);
            }
        }
    }
    return NULL;
}

int ss_server_init(ss_server_t *server, const ss_config_t *config) {
    if (!server || !config) return -1;
    memset(server, 0, sizeof(*server));
    server->config = *config;
    if (ss_logger_init(&server->logger, config->data_root) != 0) return -1;
    ss_crc32c_global_init();
    if (ss_storage_init(&server->storage, &server->config, &server->logger) != 0) return -1;
    if (ss_session_manager_init(&server->sessions) != 0) return -1;
    if (ss_jwt_validator_init(&server->jwt, config->ns_public_key) != 0) return -1;
    if (ss_worker_pool_init(&server->worker_pool, SS_FIXED_WORKERS, handle_client_connection, server) != 0)
        return -1;
    server->client_listener = create_listener(config->client_port);
    if (server->client_listener < 0) return -1;
    server->control_listener = -1;
    server->shutting_down = false;
    server->ns_sock = -1;
    pthread_mutex_init(&server->notify_lock, NULL);
    pthread_cond_init(&server->notify_cond, NULL);
    server->notify_head = server->notify_tail = NULL;
    server->last_heartbeat = 0;
    if (pthread_create(&server->ns_thread, NULL, ns_control_thread, server) != 0) {
        return -1;
    }
    server->ns_running = true;
    return 0;
}

int ss_server_run(ss_server_t *server) {
    if (pthread_create(&server->acceptor_thread, NULL, acceptor_thread_main, server) != 0) {
        return -1;
    }
    server->acceptor_running = true;
    return 0;
}

void ss_server_shutdown(ss_server_t *server) {
    if (!server) return;
    server->shutting_down = true;
    if (server->client_listener >= 0) {
        close(server->client_listener);
        server->client_listener = -1;
    }
    if (server->acceptor_running) {
        pthread_join(server->acceptor_thread, NULL);
        server->acceptor_running = false;
    }
    pthread_mutex_lock(&server->notify_lock);
    pthread_cond_broadcast(&server->notify_cond);
    pthread_mutex_unlock(&server->notify_lock);
    if (server->ns_running) {
        pthread_join(server->ns_thread, NULL);
        server->ns_running = false;
    }
    ss_file_notify_t *pending = dequeue_updates(server);
    free_notify_list(pending);
    pthread_mutex_destroy(&server->notify_lock);
    pthread_cond_destroy(&server->notify_cond);
    if (server->worker_pool) {
        ss_worker_pool_shutdown(server->worker_pool);
        server->worker_pool = NULL;
    }
    ss_session_manager_destroy(&server->sessions);
    ss_storage_destroy(&server->storage);
    ss_logger_close(&server->logger);
    ss_jwt_validator_destroy(&server->jwt);
}
