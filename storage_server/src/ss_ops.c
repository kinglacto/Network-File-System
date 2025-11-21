#include "ss_ops.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <math.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

#include "nfs.pb-c.h"
#include "ss_errors.h"
#include "ss_file_manager.h"
#include "ss_layout.h"
#include "ss_log.h"
#include "ss_net.h"
#include "ss_opcodes.h"
#include "ss_transport.h"
#include "ss_uuid.h"

#define MAX_FRAME_CHUNK 65536
#define STREAM_DELAY_USEC 100000

static int is_sentence_delim(char c) {
    return c == '.' || c == '!' || c == '?';
}

static char *ss_strndup(const char *src, size_t len) {
    char *out = malloc(len + 1);
    if (!out) {
        return NULL;
    }
    if (len > 0 && src) {
        memcpy(out, src, len);
    }
    out[len] = '\0';
    return out;
}

typedef struct {
    uint64_t file_id;
    FileState *state;
    uint64_t sentence_id;
    uint64_t prev_sentence_id;
    bool is_append;
    uint64_t user_id;
    char **words;
    size_t word_count;
    size_t word_cap;
    char *trailing_delim;
} WriteSession;

static int handle_client_read(SsContext *ctx, SsClientConn *conn, const SsFrameHeader *hdr, uint8_t *payload);
static int handle_client_stream(SsContext *ctx, SsClientConn *conn, const SsFrameHeader *hdr, uint8_t *payload);
static int handle_client_write(SsContext *ctx, SsClientConn *conn, const SsFrameHeader *hdr, uint8_t *payload);
static int handle_client_undo(SsContext *ctx, SsClientConn *conn, const SsFrameHeader *hdr, uint8_t *payload);
static int handle_checkpoint_create(SsContext *ctx, SsClientConn *conn, const SsFrameHeader *hdr, uint8_t *payload);
static int handle_checkpoint_view(SsContext *ctx, SsClientConn *conn, const SsFrameHeader *hdr, uint8_t *payload);
static int handle_checkpoint_revert(SsContext *ctx, SsClientConn *conn, const SsFrameHeader *hdr, uint8_t *payload);
static int handle_checkpoint_list(SsContext *ctx, SsClientConn *conn, const SsFrameHeader *hdr, uint8_t *payload);
static void send_file_update_notify(SsContext *ctx, FileState *state);

static int validate_ticket(SsContext *ctx, const Nfs__Ticket *ticket, const char *op, FileState **state_out);
static double elapsed_ms_since(const struct timespec *start);

static double elapsed_ms_since(const struct timespec *start) {
    if (!start) return 0.0;
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    double sec = (double)(now.tv_sec - start->tv_sec);
    double nsec = (double)(now.tv_nsec - start->tv_nsec) / 1e9;
    return (sec + nsec) * 1000.0;
}
static int send_read_done(int fd, const uint8_t corr_id[16], uint32_t code, const char *msg, uint64_t version);
static int send_stream_done(int fd, const uint8_t corr_id[16], uint32_t code, const char *msg, uint64_t version);
static int send_checkpoint_view_done(int fd, const uint8_t corr_id[16], uint32_t code, const char *msg, uint64_t version);
static void log_client_event(SsContext *ctx, const SsClientConn *conn, uint16_t opcode, const uint8_t corr_id[16], const Nfs__Ticket *ticket, uint32_t code, const char *result, double latency_ms);
static int ticket_requires_user(const Nfs__Ticket *ticket);
static int write_session_init(WriteSession *session);
static void write_session_reset(WriteSession *session);
static int write_session_set_anchor(WriteSession *session, uint64_t file_id, FileState *state, uint64_t sentence_id, uint64_t prev_id, bool is_append, uint64_t user_id);
static int write_session_set_words_from_text(WriteSession *session, const char *text, size_t len);
static int write_session_insert_tokens(WriteSession *session, uint32_t word_index, const char *content);
static int perform_write_commit(SsContext *ctx, SsClientConn *conn, WriteSession *session, const uint8_t corr_id[16], const Nfs__Ticket *ticket);
static int tokenize_sentences(const char *text, size_t len, char ***sentences_out, size_t *count_out);
static void free_sentence_array(char **arr, size_t count);
static void dispose_sentence_nodes(SentenceNode **nodes, size_t count);
static char *join_words(WriteSession *session, size_t *out_len);
static char **split_words(const char *text, size_t len, size_t *count_out);
static void free_word_array(char **words, size_t count);
static int send_status_only(int fd, uint16_t opcode, const uint8_t corr_id[16], uint32_t code, const char *msg);
static int handle_checkpoint_materialize(FileState *state, const char *tag, char **data_out, size_t *len_out);
static int save_checkpoint(FileState *state, const char *tag, const char *data, size_t len);
static int checkpoint_tag_valid(const char *tag);
static int revert_from_bytes(FileState *state, const uint8_t *bytes, size_t len, uint64_t new_version);

int ss_ops_handle_connection(SsContext *ctx, SsClientConn *conn) {
    /* Prevent a stuck client from holding locks indefinitely (adjusted per-op below). */
    ss_net_set_timeouts(conn->fd, 5000, 5000);
    SsFrameHeader hdr;
    uint8_t *payload = NULL;
    int rc = ss_transport_recv(conn->fd, &hdr, &payload);
    if (rc != 0) {
        free(payload);
        return rc;
    }
    if (hdr.opcode == OP_CLIENT_WRITE_BEGIN) {
        /* Allow long-lived write sessions: 30 minutes. */
        ss_net_set_timeouts(conn->fd, 1800000, 1800000);
    }
    if (!(hdr.flags & SS_FLAG_REQ)) {
        send_status_only(conn->fd, hdr.opcode, hdr.corr_id, SS_ERR_BAD_REQUEST, "Expected request");
        free(payload);
        return -1;
    }
    switch (hdr.opcode) {
        case OP_CLIENT_READ:
            rc = handle_client_read(ctx, conn, &hdr, payload);
            break;
        case OP_CLIENT_STREAM:
            rc = handle_client_stream(ctx, conn, &hdr, payload);
            break;
        case OP_CLIENT_WRITE_BEGIN:
            rc = handle_client_write(ctx, conn, &hdr, payload);
            break;
        case OP_CLIENT_UNDO:
            rc = handle_client_undo(ctx, conn, &hdr, payload);
            break;
        case OP_CLIENT_CHECKPOINT_CREATE:
            rc = handle_checkpoint_create(ctx, conn, &hdr, payload);
            break;
        case OP_CLIENT_CHECKPOINT_VIEW:
            rc = handle_checkpoint_view(ctx, conn, &hdr, payload);
            break;
        case OP_CLIENT_CHECKPOINT_REVERT:
            rc = handle_checkpoint_revert(ctx, conn, &hdr, payload);
            break;
        case OP_CLIENT_CHECKPOINT_LIST:
            rc = handle_checkpoint_list(ctx, conn, &hdr, payload);
            break;
        default:
            send_status_only(conn->fd, hdr.opcode, hdr.corr_id, SS_ERR_NOT_IMPLEMENTED, "Unsupported opcode");
            rc = -1;
            break;
    }
    free(payload);
    return rc;
}

static int handle_client_read(SsContext *ctx, SsClientConn *conn, const SsFrameHeader *hdr, uint8_t *payload) {
    struct timespec op_start;
    clock_gettime(CLOCK_MONOTONIC, &op_start);
    Nfs__ClientReadReq *req = nfs__client_read_req__unpack(NULL, hdr->payload_len, payload);
    if (!req) {
        return send_read_done(conn->fd, hdr->corr_id, SS_ERR_BAD_REQUEST, "Malformed payload", 0);
    }
    FileState *state = NULL;
    uint32_t code = validate_ticket(ctx, req->ticket, "READ", &state);
    if (code != SS_ERR_OK) {
        log_client_event(ctx, conn, hdr->opcode, hdr->corr_id, req->ticket, code, "READ_FAIL", elapsed_ms_since(&op_start));
        nfs__client_read_req__free_unpacked(req, NULL);
        return send_read_done(conn->fd, hdr->corr_id, code, "Ticket invalid", 0);
    }
    pthread_mutex_lock(&state->state_lock);
    state->active_readers++;
    pthread_mutex_unlock(&state->state_lock);
    pthread_rwlock_rdlock(&state->guard);
    if (ss_file_state_ensure_loaded(state) != 0) {
        pthread_rwlock_unlock(&state->guard);
        pthread_mutex_lock(&state->state_lock);
        if (state->active_readers > 0) state->active_readers--;
            pthread_mutex_unlock(&state->state_lock);
            nfs__client_read_req__free_unpacked(req, NULL);
            log_client_event(ctx, conn, hdr->opcode, hdr->corr_id, req->ticket, SS_ERR_INTERNAL, "READ_FAIL", elapsed_ms_since(&op_start));
            return send_read_done(conn->fd, hdr->corr_id, SS_ERR_INTERNAL, "Failed to load file", 0);
        }
    SentenceNode *node = state->head;
    while (node) {
        char *buffer = NULL;
        size_t len = 0;
        if (ss_file_read_slice(state, node, &buffer, &len) != 0) {
            pthread_rwlock_unlock(&state->guard);
            pthread_mutex_lock(&state->state_lock);
            if (state->active_readers > 0) state->active_readers--;
            pthread_mutex_unlock(&state->state_lock);
            nfs__client_read_req__free_unpacked(req, NULL);
            log_client_event(ctx, conn, hdr->opcode, hdr->corr_id, req->ticket, SS_ERR_INTERNAL, "READ_FAIL", elapsed_ms_since(&op_start));
            return send_read_done(conn->fd, hdr->corr_id, SS_ERR_INTERNAL, "Slice read failure", state->metadata.version);
        }
        if (len > 0) {
            Nfs__ReadChunk chunk = NFS__READ_CHUNK__INIT;
            chunk.data.data = (uint8_t *)buffer;
            chunk.data.len = len;
            int rc = ss_transport_send_proto(conn->fd, OP_CLIENT_READ, SS_FLAG_RESP | SS_FLAG_MORE, hdr->corr_id, &chunk.base);
            free(buffer);
            if (rc != 0) {
                pthread_rwlock_unlock(&state->guard);
                pthread_mutex_lock(&state->state_lock);
                if (state->active_readers > 0) state->active_readers--;
                pthread_mutex_unlock(&state->state_lock);
                nfs__client_read_req__free_unpacked(req, NULL);
                return rc;
            }
        } else {
            free(buffer);
        }
        node = node->next;
    }
    uint64_t version = state->metadata.version;
    pthread_rwlock_unlock(&state->guard);
    ss_file_touch_last_access(state);
    pthread_mutex_lock(&state->state_lock);
    if (state->active_readers > 0) state->active_readers--;
    pthread_mutex_unlock(&state->state_lock);
    log_client_event(ctx, conn, hdr->opcode, hdr->corr_id, req->ticket, SS_ERR_OK, "READ_OK", elapsed_ms_since(&op_start));
    nfs__client_read_req__free_unpacked(req, NULL);
    return send_read_done(conn->fd, hdr->corr_id, SS_ERR_OK, "OK", version);
}

static int handle_client_stream(SsContext *ctx, SsClientConn *conn, const SsFrameHeader *hdr, uint8_t *payload) {
    struct timespec op_start;
    clock_gettime(CLOCK_MONOTONIC, &op_start);
    Nfs__ClientStreamReq *req = nfs__client_stream_req__unpack(NULL, hdr->payload_len, payload);
    if (!req) {
        return send_stream_done(conn->fd, hdr->corr_id, SS_ERR_BAD_REQUEST, "Malformed payload", 0);
    }
    FileState *state = NULL;
    uint32_t code = validate_ticket(ctx, req->ticket, "STREAM", &state);
    if (code != SS_ERR_OK) {
        log_client_event(ctx, conn, hdr->opcode, hdr->corr_id, req->ticket, code, "STREAM_FAIL", elapsed_ms_since(&op_start));
        nfs__client_stream_req__free_unpacked(req, NULL);
        return send_stream_done(conn->fd, hdr->corr_id, code, "Ticket invalid", 0);
    }
    pthread_mutex_lock(&state->state_lock);
    state->active_readers++;
    pthread_mutex_unlock(&state->state_lock);
    pthread_rwlock_rdlock(&state->guard);
    if (ss_file_state_ensure_loaded(state) != 0) {
        pthread_rwlock_unlock(&state->guard);
        pthread_mutex_lock(&state->state_lock);
        if (state->active_readers > 0) state->active_readers--;
        pthread_mutex_unlock(&state->state_lock);
        nfs__client_stream_req__free_unpacked(req, NULL);
        log_client_event(ctx, conn, hdr->opcode, hdr->corr_id, req->ticket, SS_ERR_INTERNAL, "STREAM_FAIL", elapsed_ms_since(&op_start));
        return send_stream_done(conn->fd, hdr->corr_id, SS_ERR_INTERNAL, "Failed to load file", 0);
    }
    SentenceNode *node = state->head;
    while (node) {
        char *buffer = NULL;
        size_t len = 0;
        if (ss_file_read_slice(state, node, &buffer, &len) != 0) {
            pthread_rwlock_unlock(&state->guard);
            pthread_mutex_lock(&state->state_lock);
            if (state->active_readers > 0) state->active_readers--;
            pthread_mutex_unlock(&state->state_lock);
            nfs__client_stream_req__free_unpacked(req, NULL);
            free(buffer);
            log_client_event(ctx, conn, hdr->opcode, hdr->corr_id, req->ticket, SS_ERR_INTERNAL, "STREAM_FAIL", elapsed_ms_since(&op_start));
            return send_stream_done(conn->fd, hdr->corr_id, SS_ERR_INTERNAL, "Slice read failure", state->metadata.version);
        }
        if (len > 0) {
            size_t word_start = 0;
            while (word_start < len) {
                while (word_start < len && buffer[word_start] == ' ') {
                    word_start++;
                }
                if (word_start >= len) break;
                size_t word_end = word_start;
                while (word_end < len && buffer[word_end] != ' ') {
                    word_end++;
                }
                Nfs__ClientStreamWord word_msg = NFS__CLIENT_STREAM_WORD__INIT;
                word_msg.word = strndup(buffer + word_start, word_end - word_start);
                int rc = ss_transport_send_proto(conn->fd, OP_CLIENT_STREAM, SS_FLAG_RESP | SS_FLAG_MORE, hdr->corr_id, &word_msg.base);
                free(word_msg.word);
                if (rc != 0) {
                    free(buffer);
                    pthread_rwlock_unlock(&state->guard);
                    pthread_mutex_lock(&state->state_lock);
                    if (state->active_readers > 0) state->active_readers--;
                    pthread_mutex_unlock(&state->state_lock);
                    nfs__client_stream_req__free_unpacked(req, NULL);
                    return rc;
                }
                usleep(STREAM_DELAY_USEC);
                word_start = word_end;
            }
        }
        free(buffer);
        node = node->next;
    }
    uint64_t version = state->metadata.version;
    pthread_rwlock_unlock(&state->guard);
    ss_file_touch_last_access(state);
    pthread_mutex_lock(&state->state_lock);
    if (state->active_readers > 0) state->active_readers--;
    pthread_mutex_unlock(&state->state_lock);
    log_client_event(ctx, conn, hdr->opcode, hdr->corr_id, req->ticket, SS_ERR_OK, "STREAM_OK", elapsed_ms_since(&op_start));
    nfs__client_stream_req__free_unpacked(req, NULL);
    return send_stream_done(conn->fd, hdr->corr_id, SS_ERR_OK, "OK", version);
}

static int handle_client_write(SsContext *ctx, SsClientConn *conn, const SsFrameHeader *hdr, uint8_t *payload) {
    struct timespec op_start;
    clock_gettime(CLOCK_MONOTONIC, &op_start);
    int rc = 0;
    Nfs__ClientWriteBeginReq *req = nfs__client_write_begin_req__unpack(NULL, hdr->payload_len, payload);
    if (!req) {
        return send_status_only(conn->fd, OP_CLIENT_WRITE_BEGIN, hdr->corr_id, SS_ERR_BAD_REQUEST, "Malformed payload");
    }
    uint64_t lock_target = 0;
    int lock_acquired = 0;
    FileState *state = NULL;
    uint32_t code = validate_ticket(ctx, req->ticket, "WRITE", &state);
    if (code != SS_ERR_OK) {
        log_client_event(ctx, conn, hdr->opcode, hdr->corr_id, req->ticket, code, "WRITE_FAIL", elapsed_ms_since(&op_start));
        nfs__client_write_begin_req__free_unpacked(req, NULL);
        return send_status_only(conn->fd, OP_CLIENT_WRITE_BEGIN, hdr->corr_id, code, "Ticket invalid");
    }
    if (!ticket_requires_user(req->ticket)) {
        log_client_event(ctx, conn, hdr->opcode, hdr->corr_id, req->ticket, SS_ERR_BAD_REQUEST, "WRITE_FAIL", elapsed_ms_since(&op_start));
        nfs__client_write_begin_req__free_unpacked(req, NULL);
        return send_status_only(conn->fd, OP_CLIENT_WRITE_BEGIN, hdr->corr_id, SS_ERR_BAD_REQUEST, "User required");
    }
    pthread_rwlock_rdlock(&state->guard);
    if (ss_file_state_ensure_loaded(state) != 0) {
        pthread_rwlock_unlock(&state->guard);
        nfs__client_write_begin_req__free_unpacked(req, NULL);
        return send_status_only(conn->fd, OP_CLIENT_WRITE_BEGIN, hdr->corr_id, SS_ERR_INTERNAL, "State unavailable");
    }
    uint64_t sentence_number = req->sentence_number;
    if (sentence_number < 1 || sentence_number > state->sentence_count + 1) {
        pthread_rwlock_unlock(&state->guard);
        nfs__client_write_begin_req__free_unpacked(req, NULL);
        return send_status_only(conn->fd, OP_CLIENT_WRITE_BEGIN, hdr->corr_id, SS_ERR_BAD_REQUEST, "Sentence index out of range");
    }
    uint64_t prev_id = 0;
    uint64_t target_sentence_id = 0;
    bool is_append = false;
    if (sentence_number == state->sentence_count + 1) {
        is_append = true;
        lock_target = SS_SENTENCE_APPEND_SENTINEL;
        if (state->tail) {
            prev_id = state->tail->sentence_id;
        }
    } else {
        SentenceNode *target = ss_file_select_kth(state, sentence_number);
        if (!target) {
            pthread_rwlock_unlock(&state->guard);
            nfs__client_write_begin_req__free_unpacked(req, NULL);
            return send_status_only(conn->fd, OP_CLIENT_WRITE_BEGIN, hdr->corr_id, SS_ERR_INTERNAL, "Sentence missing");
        }
        target_sentence_id = target->sentence_id;
        lock_target = target_sentence_id;
    }
    pthread_rwlock_unlock(&state->guard);
    if (ss_sentence_lock_acquire(ctx, req->ticket->file_id, lock_target, hdr->corr_id, conn->fd) != 0) {
        nfs__client_write_begin_req__free_unpacked(req, NULL);
        return send_status_only(conn->fd, OP_CLIENT_WRITE_BEGIN, hdr->corr_id, SS_ERR_FILE_LOCKED, "Sentence locked");
    }
    lock_acquired = 1;
    WriteSession session;
    write_session_init(&session);
    write_session_set_anchor(&session, req->ticket->file_id, state, is_append ? 0 : target_sentence_id, prev_id, is_append, req->ticket->user_id);
    if (!is_append) {
        pthread_rwlock_rdlock(&state->guard);
        SentenceNode *locked = ss_file_find_sentence(state, target_sentence_id);
        if (!locked) {
            pthread_rwlock_unlock(&state->guard);
            ss_sentence_lock_release(ctx, req->ticket->file_id, lock_target, hdr->corr_id, conn->fd);
            write_session_reset(&session);
            nfs__client_write_begin_req__free_unpacked(req, NULL);
            return send_status_only(conn->fd, OP_CLIENT_WRITE_BEGIN, hdr->corr_id, SS_ERR_CONFLICT, "Sentence missing");
        }
        char *text = NULL;
        size_t len = 0;
        if (ss_file_read_slice(state, locked, &text, &len) != 0) {
            pthread_rwlock_unlock(&state->guard);
            free(text);
            ss_sentence_lock_release(ctx, req->ticket->file_id, lock_target, hdr->corr_id, conn->fd);
            write_session_reset(&session);
            nfs__client_write_begin_req__free_unpacked(req, NULL);
            return send_status_only(conn->fd, OP_CLIENT_WRITE_BEGIN, hdr->corr_id, SS_ERR_INTERNAL, "Read sentence failed");
        }
        pthread_rwlock_unlock(&state->guard);
        if (write_session_set_words_from_text(&session, text, len) != 0) {
            ss_sentence_lock_release(ctx, req->ticket->file_id, lock_target, hdr->corr_id, conn->fd);
            write_session_reset(&session);
            nfs__client_write_begin_req__free_unpacked(req, NULL);
            return send_status_only(conn->fd, OP_CLIENT_WRITE_BEGIN, hdr->corr_id, SS_ERR_INTERNAL, "Parse sentence failed");
        }
        free(text);
    }
    int resp = send_status_only(conn->fd, OP_CLIENT_WRITE_BEGIN, hdr->corr_id, SS_ERR_OK, "OK");
    if (resp != 0) {
        ss_sentence_lock_release(ctx, req->ticket->file_id, lock_target, hdr->corr_id, conn->fd);
        write_session_reset(&session);
        nfs__client_write_begin_req__free_unpacked(req, NULL);
        return resp;
    }
    bool finished = false;
    while (!finished) {
        SsFrameHeader next_hdr;
        uint8_t *next_payload = NULL;
        if (ss_transport_recv(conn->fd, &next_hdr, &next_payload) != 0) {
            free(next_payload);
            rc = -1;
            goto cleanup;
        }
        if (!(next_hdr.flags & SS_FLAG_REQ) || memcmp(next_hdr.corr_id, hdr->corr_id, 16) != 0) {
            free(next_payload);
            rc = send_status_only(conn->fd, next_hdr.opcode, next_hdr.corr_id, SS_ERR_BAD_REQUEST, "CorrId mismatch");
            goto cleanup;
        }
        if (next_hdr.opcode == OP_CLIENT_WRITE_APPLY) {
            Nfs__ClientWriteApplyReq *apply = nfs__client_write_apply_req__unpack(NULL, next_hdr.payload_len, next_payload);
            if (!apply) {
                free(next_payload);
                rc = send_status_only(conn->fd, OP_CLIENT_WRITE_APPLY, next_hdr.corr_id, SS_ERR_BAD_REQUEST, "Malformed APPLY");
                goto cleanup;
            }
            uint32_t idx = apply->word_index;
            if (idx < 1 || idx > session.word_count + 1) {
                nfs__client_write_apply_req__free_unpacked(apply, NULL);
                free(next_payload);
                rc = send_status_only(conn->fd, OP_CLIENT_WRITE_APPLY, next_hdr.corr_id, SS_ERR_BAD_REQUEST, "Index out of range");
                goto cleanup;
            }
            write_session_insert_tokens(&session, idx, apply->content ? apply->content : "");
            nfs__client_write_apply_req__free_unpacked(apply, NULL);
            if (send_status_only(conn->fd, OP_CLIENT_WRITE_APPLY, next_hdr.corr_id, SS_ERR_OK, "OK") != 0) {
                free(next_payload);
                rc = -1;
                goto cleanup;
            }
        } else if (next_hdr.opcode == OP_CLIENT_WRITE_COMMIT) {
            Nfs__ClientWriteCommitReq *commit = nfs__client_write_commit_req__unpack(NULL, next_hdr.payload_len, next_payload);
            rc = perform_write_commit(ctx, conn, &session, hdr->corr_id, req->ticket);
            nfs__client_write_commit_req__free_unpacked(commit, NULL);
            free(next_payload);
            goto cleanup;
        } else {
            free(next_payload);
            rc = send_status_only(conn->fd, next_hdr.opcode, next_hdr.corr_id, SS_ERR_BAD_REQUEST, "Unexpected opcode");
            goto cleanup;
        }
        free(next_payload);
    }
cleanup:
    if (lock_acquired) {
        ss_sentence_lock_release(ctx, req->ticket->file_id, lock_target, hdr->corr_id, conn->fd);
    }
    write_session_reset(&session);
    nfs__client_write_begin_req__free_unpacked(req, NULL);
    return rc;
}

static int handle_client_undo(SsContext *ctx, SsClientConn *conn, const SsFrameHeader *hdr, uint8_t *payload) {
    struct timespec op_start;
    clock_gettime(CLOCK_MONOTONIC, &op_start);
    Nfs__ClientUndoReq *req = nfs__client_undo_req__unpack(NULL, hdr->payload_len, payload);
    if (!req) {
        return send_status_only(conn->fd, OP_CLIENT_UNDO, hdr->corr_id, SS_ERR_BAD_REQUEST, "Malformed payload");
    }
    FileState *state = NULL;
    uint32_t code = validate_ticket(ctx, req->ticket, "UNDO", &state);
    if (code != SS_ERR_OK) {
        nfs__client_undo_req__free_unpacked(req, NULL);
        log_client_event(ctx, conn, hdr->opcode, hdr->corr_id, req->ticket, code, "UNDO_FAIL", elapsed_ms_since(&op_start));
        return send_status_only(conn->fd, OP_CLIENT_UNDO, hdr->corr_id, code, "Ticket invalid");
    }
    if (ss_sentence_lock_has_file(ctx, state->file_id)) {
        nfs__client_undo_req__free_unpacked(req, NULL);
        return send_status_only(conn->fd, OP_CLIENT_UNDO, hdr->corr_id, SS_ERR_FILE_LOCKED, "File locked");
    }
    pthread_rwlock_wrlock(&state->guard);
    SsJournalRecord journal;
    if (ss_file_load_journal(state, &journal) != 0 || journal.state != SS_JOURNAL_COMMITTED || journal.file_id != state->file_id) {
        pthread_rwlock_unlock(&state->guard);
        ss_file_free_journal_record(&journal);
        nfs__client_undo_req__free_unpacked(req, NULL);
        return send_status_only(conn->fd, OP_CLIENT_UNDO, hdr->corr_id, SS_ERR_CONFLICT, "No undo history");
    }
    if (revert_from_bytes(state, journal.before_bytes, journal.before_size, journal.prior_version + 1) != 0) {
        pthread_rwlock_unlock(&state->guard);
        ss_file_free_journal_record(&journal);
        nfs__client_undo_req__free_unpacked(req, NULL);
        return send_status_only(conn->fd, OP_CLIENT_UNDO, hdr->corr_id, SS_ERR_INTERNAL, "Revert failed");
    }
    if (ss_file_clear_journal(state) != 0) {
        pthread_rwlock_unlock(&state->guard);
        ss_file_free_journal_record(&journal);
        nfs__client_undo_req__free_unpacked(req, NULL);
        return send_status_only(conn->fd, OP_CLIENT_UNDO, hdr->corr_id, SS_ERR_INTERNAL, "Journal clear failed");
    }
    uint64_t new_version = state->metadata.version;
    pthread_rwlock_unlock(&state->guard);
    ss_file_free_journal_record(&journal);
    send_file_update_notify(ctx, state);
    nfs__client_undo_req__free_unpacked(req, NULL);
    Nfs__ClientUndoResp resp = NFS__CLIENT_UNDO_RESP__INIT;
    Nfs__Status status = NFS__STATUS__INIT;
    status.error_code = SS_ERR_OK;
    status.error_message = (char *)"OK";
    resp.status = &status;
    resp.new_version = new_version;
    log_client_event(ctx, conn, hdr->opcode, hdr->corr_id, req->ticket, SS_ERR_OK, "UNDO_OK", elapsed_ms_since(&op_start));
    return ss_transport_send_proto(conn->fd, OP_CLIENT_UNDO, SS_FLAG_RESP, hdr->corr_id, &resp.base);
}

static int handle_checkpoint_create(SsContext *ctx, SsClientConn *conn, const SsFrameHeader *hdr, uint8_t *payload) {
    Nfs__ClientCheckpointCreateReq *req = nfs__client_checkpoint_create_req__unpack(NULL, hdr->payload_len, payload);
    if (!req) {
        return send_status_only(conn->fd, OP_CLIENT_CHECKPOINT_CREATE, hdr->corr_id, SS_ERR_BAD_REQUEST, "Malformed payload");
    }
    FileState *state = NULL;
    uint32_t code = validate_ticket(ctx, req->ticket, "CHECKPOINT_CREATE", &state);
    if (code != SS_ERR_OK) {
        nfs__client_checkpoint_create_req__free_unpacked(req, NULL);
        return send_status_only(conn->fd, OP_CLIENT_CHECKPOINT_CREATE, hdr->corr_id, code, "Ticket invalid");
    }
    if (!req->tag || !checkpoint_tag_valid(req->tag)) {
        nfs__client_checkpoint_create_req__free_unpacked(req, NULL);
        return send_status_only(conn->fd, OP_CLIENT_CHECKPOINT_CREATE, hdr->corr_id, SS_ERR_BAD_REQUEST, "Invalid tag");
    }
    pthread_rwlock_wrlock(&state->guard);
    if (ss_file_state_ensure_loaded(state) != 0) {
        pthread_rwlock_unlock(&state->guard);
        nfs__client_checkpoint_create_req__free_unpacked(req, NULL);
        return send_status_only(conn->fd, OP_CLIENT_CHECKPOINT_CREATE, hdr->corr_id, SS_ERR_INTERNAL, "State unavailable");
    }
    char *data = NULL;
    size_t len = 0;
    if (ss_file_materialize(state, &data, &len) != 0) {
        pthread_rwlock_unlock(&state->guard);
        nfs__client_checkpoint_create_req__free_unpacked(req, NULL);
        return send_status_only(conn->fd, OP_CLIENT_CHECKPOINT_CREATE, hdr->corr_id, SS_ERR_INTERNAL, "Materialize failed");
    }
    int rc = save_checkpoint(state, req->tag, data, len);
    free(data);
    if (rc == 0) {
        uint64_t new_version = state->metadata.version + 1;
        time_t now = time(NULL);
        state->metadata.version = new_version;
        state->metadata.updated_unix = now;
        state->metadata.last_access_unix = now;
        ss_file_save_metadata(state);
    }
    pthread_rwlock_unlock(&state->guard);
    nfs__client_checkpoint_create_req__free_unpacked(req, NULL);
    if (rc != 0) {
        return send_status_only(conn->fd, OP_CLIENT_CHECKPOINT_CREATE, hdr->corr_id, SS_ERR_INTERNAL, "Checkpoint failure");
    }
    send_file_update_notify(ctx, state);
    Nfs__ClientCheckpointCreateResp resp = NFS__CLIENT_CHECKPOINT_CREATE_RESP__INIT;
    Nfs__Status status = NFS__STATUS__INIT;
    status.error_code = SS_ERR_OK;
    status.error_message = (char *)"OK";
    resp.status = &status;
    resp.version = state->metadata.version;
    return ss_transport_send_proto(conn->fd, OP_CLIENT_CHECKPOINT_CREATE, SS_FLAG_RESP, hdr->corr_id, &resp.base);
}

static int handle_checkpoint_view(SsContext *ctx, SsClientConn *conn, const SsFrameHeader *hdr, uint8_t *payload) {
    Nfs__ClientCheckpointViewReq *req = nfs__client_checkpoint_view_req__unpack(NULL, hdr->payload_len, payload);
    if (!req) {
        return send_checkpoint_view_done(conn->fd, hdr->corr_id, SS_ERR_BAD_REQUEST, "Malformed payload", 0);
    }
    FileState *state = NULL;
    uint32_t code = validate_ticket(ctx, req->ticket, "CHECKPOINT_VIEW", &state);
    if (code != SS_ERR_OK) {
        nfs__client_checkpoint_view_req__free_unpacked(req, NULL);
        return send_checkpoint_view_done(conn->fd, hdr->corr_id, code, "Ticket invalid", 0);
    }
    if (!req->tag || !checkpoint_tag_valid(req->tag)) {
        nfs__client_checkpoint_view_req__free_unpacked(req, NULL);
        return send_checkpoint_view_done(conn->fd, hdr->corr_id, SS_ERR_BAD_REQUEST, "Invalid tag", 0);
    }
    char *data = NULL;
    size_t len = 0;
    if (handle_checkpoint_materialize(state, req->tag, &data, &len) != 0) {
        nfs__client_checkpoint_view_req__free_unpacked(req, NULL);
        return send_checkpoint_view_done(conn->fd, hdr->corr_id, SS_ERR_NOT_FOUND, "Checkpoint missing", 0);
    }
    size_t offset = 0;
    while (offset < len) {
        size_t chunk = len - offset;
        if (chunk > MAX_FRAME_CHUNK) chunk = MAX_FRAME_CHUNK;
        Nfs__ClientCheckpointViewChunk chunk_msg = NFS__CLIENT_CHECKPOINT_VIEW_CHUNK__INIT;
        chunk_msg.data.data = (uint8_t *)(data + offset);
        chunk_msg.data.len = chunk;
        int rc = ss_transport_send_proto(conn->fd, OP_CLIENT_CHECKPOINT_VIEW, SS_FLAG_RESP | SS_FLAG_MORE, hdr->corr_id, &chunk_msg.base);
        if (rc != 0) {
            free(data);
            nfs__client_checkpoint_view_req__free_unpacked(req, NULL);
            return rc;
        }
        offset += chunk;
    }
    uint64_t version = state->metadata.version;
    ss_file_touch_last_access(state);
    free(data);
    nfs__client_checkpoint_view_req__free_unpacked(req, NULL);
    return send_checkpoint_view_done(conn->fd, hdr->corr_id, SS_ERR_OK, "OK", version);
}

static int handle_checkpoint_revert(SsContext *ctx, SsClientConn *conn, const SsFrameHeader *hdr, uint8_t *payload) {
    Nfs__ClientCheckpointRevertReq *req = nfs__client_checkpoint_revert_req__unpack(NULL, hdr->payload_len, payload);
    if (!req) {
        return send_status_only(conn->fd, OP_CLIENT_CHECKPOINT_REVERT, hdr->corr_id, SS_ERR_BAD_REQUEST, "Malformed payload");
    }
    FileState *state = NULL;
    uint32_t code = validate_ticket(ctx, req->ticket, "CHECKPOINT_REVERT", &state);
    if (code != SS_ERR_OK) {
        nfs__client_checkpoint_revert_req__free_unpacked(req, NULL);
        return send_status_only(conn->fd, OP_CLIENT_CHECKPOINT_REVERT, hdr->corr_id, code, "Ticket invalid");
    }
    if (!req->tag || !checkpoint_tag_valid(req->tag)) {
        nfs__client_checkpoint_revert_req__free_unpacked(req, NULL);
        return send_status_only(conn->fd, OP_CLIENT_CHECKPOINT_REVERT, hdr->corr_id, SS_ERR_BAD_REQUEST, "Invalid tag");
    }
    if (ss_sentence_lock_has_file(ctx, state->file_id)) {
        nfs__client_checkpoint_revert_req__free_unpacked(req, NULL);
        return send_status_only(conn->fd, OP_CLIENT_CHECKPOINT_REVERT, hdr->corr_id, SS_ERR_FILE_LOCKED, "File locked");
    }
    char *data = NULL;
    size_t len = 0;
    if (handle_checkpoint_materialize(state, req->tag, &data, &len) != 0) {
        nfs__client_checkpoint_revert_req__free_unpacked(req, NULL);
        return send_status_only(conn->fd, OP_CLIENT_CHECKPOINT_REVERT, hdr->corr_id, SS_ERR_NOT_FOUND, "Checkpoint missing");
    }
    pthread_rwlock_wrlock(&state->guard);
    char *before = NULL;
    size_t before_len = 0;
    if (ss_file_materialize(state, &before, &before_len) != 0) {
        pthread_rwlock_unlock(&state->guard);
        free(data);
        nfs__client_checkpoint_revert_req__free_unpacked(req, NULL);
        return send_status_only(conn->fd, OP_CLIENT_CHECKPOINT_REVERT, hdr->corr_id, SS_ERR_INTERNAL, "Materialize failed");
    }
    SsJournalRecord journal = {
        .state = SS_JOURNAL_PREPARED,
        .file_id = state->file_id,
        .prior_version = state->metadata.version,
        .ts_unix = time(NULL),
        .user_id = req->ticket ? req->ticket->user_id : 0,
        .before_size = before_len,
        .before_bytes = (uint8_t *)before
    };
    if (ss_file_write_journal(state, &journal) != 0) {
        pthread_rwlock_unlock(&state->guard);
        free(data);
        ss_file_free_journal_record(&journal);
        nfs__client_checkpoint_revert_req__free_unpacked(req, NULL);
        return send_status_only(conn->fd, OP_CLIENT_CHECKPOINT_REVERT, hdr->corr_id, SS_ERR_INTERNAL, "Journal write failed");
    }
    if (revert_from_bytes(state, (uint8_t *)data, len, state->metadata.version + 1) != 0) {
        pthread_rwlock_unlock(&state->guard);
        free(data);
        ss_file_free_journal_record(&journal);
        nfs__client_checkpoint_revert_req__free_unpacked(req, NULL);
        return send_status_only(conn->fd, OP_CLIENT_CHECKPOINT_REVERT, hdr->corr_id, SS_ERR_INTERNAL, "Revert failed");
    }
    if (ss_file_mark_journal_committed(state) != 0) {
        pthread_rwlock_unlock(&state->guard);
        free(data);
        ss_file_free_journal_record(&journal);
        nfs__client_checkpoint_revert_req__free_unpacked(req, NULL);
        return send_status_only(conn->fd, OP_CLIENT_CHECKPOINT_REVERT, hdr->corr_id, SS_ERR_INTERNAL, "Journal commit failed");
    }
    send_file_update_notify(ctx, state);
    pthread_rwlock_unlock(&state->guard);
    free(data);
    ss_file_free_journal_record(&journal);
    nfs__client_checkpoint_revert_req__free_unpacked(req, NULL);
    Nfs__ClientCheckpointRevertResp resp = NFS__CLIENT_CHECKPOINT_REVERT_RESP__INIT;
    Nfs__Status status = NFS__STATUS__INIT;
    status.error_code = SS_ERR_OK;
    status.error_message = (char *)"OK";
    resp.status = &status;
    resp.new_version = state->metadata.version;
    return ss_transport_send_proto(conn->fd, OP_CLIENT_CHECKPOINT_REVERT, SS_FLAG_RESP, hdr->corr_id, &resp.base);
}

static int handle_checkpoint_list(SsContext *ctx, SsClientConn *conn, const SsFrameHeader *hdr, uint8_t *payload) {
    Nfs__ClientCheckpointListReq *req = nfs__client_checkpoint_list_req__unpack(NULL, hdr->payload_len, payload);
    if (!req) {
        return send_status_only(conn->fd, OP_CLIENT_CHECKPOINT_LIST, hdr->corr_id, SS_ERR_BAD_REQUEST, "Malformed payload");
    }
    FileState *state = NULL;
    uint32_t code = validate_ticket(ctx, req->ticket, "CHECKPOINT_LIST", &state);
    if (code != SS_ERR_OK) {
        nfs__client_checkpoint_list_req__free_unpacked(req, NULL);
        return send_status_only(conn->fd, OP_CLIENT_CHECKPOINT_LIST, hdr->corr_id, code, "Ticket invalid");
    }
    char **tags = NULL;
    size_t count = 0;
    size_t cap = 0;
    DIR *dir = opendir(state->checkpoints_path);
    if (dir) {
        struct dirent *entry;
        while ((entry = readdir(dir)) != NULL) {
            if (entry->d_name[0] == '.') continue;
            size_t name_len = strlen(entry->d_name);
            const char *name = entry->d_name;
            const char *suffix = ".snap";
            size_t suffix_len = strlen(suffix);
            if (name_len <= suffix_len || strcmp(name + name_len - suffix_len, suffix) != 0) {
                continue;
            }
            if (count == cap) {
                size_t new_cap = cap ? cap * 2 : 8;
                char **tmp = realloc(tags, new_cap * sizeof(char *));
                if (!tmp) {
                    break;
                }
                cap = new_cap;
                tags = tmp;
            }
            size_t tag_len = name_len - suffix_len;
            char *tag = malloc(tag_len + 1);
            if (!tag) {
                break;
            }
            memcpy(tag, name, tag_len);
            tag[tag_len] = '\0';
            tags[count] = tag;
            if (!tags[count]) {
                break;
            }
            count++;
        }
        closedir(dir);
    }
    Nfs__ClientCheckpointListResp resp = NFS__CLIENT_CHECKPOINT_LIST_RESP__INIT;
    Nfs__Status status = NFS__STATUS__INIT;
    status.error_code = SS_ERR_OK;
    status.error_message = (char *)"OK";
    resp.status = &status;
    resp.n_tags = count;
    resp.tags = tags;
    int rc = ss_transport_send_proto(conn->fd, OP_CLIENT_CHECKPOINT_LIST, SS_FLAG_RESP, hdr->corr_id, &resp.base);
    for (size_t i = 0; i < count; ++i) {
        free(tags[i]);
    }
    free(tags);
    nfs__client_checkpoint_list_req__free_unpacked(req, NULL);
    return rc;
}

static int validate_ticket(SsContext *ctx, const Nfs__Ticket *ticket, const char *op, FileState **state_out) {
    if (!ticket || !ticket->operation || strcmp(ticket->operation, op) != 0) {
        return SS_ERR_BAD_REQUEST;
    }
    if (ticket->server_id != 0 && ticket->server_id != ss_context_get_server_id(ctx)) {
        return SS_ERR_FORBIDDEN;
    }
    if (ticket->expires_unix != 0) {
        time_t now = time(NULL);
        if ((uint64_t)now > ticket->expires_unix) {
            return SS_ERR_SESSION_EXPIRED;
        }
    }
    if (ticket->file_id == 0) {
        return SS_ERR_BAD_REQUEST;
    }
    FileState *state = ss_file_manager_get(&ctx->file_manager, ticket->file_id);
    if (!state) {
        return SS_ERR_NOT_FOUND;
    }
    pthread_mutex_lock(&state->state_lock);
    if (state->deleting) {
        pthread_mutex_unlock(&state->state_lock);
        return SS_ERR_FILE_LOCKED;
    }
    if (access(state->metadata_path, F_OK) != 0) {
        pthread_mutex_unlock(&state->state_lock);
        return SS_ERR_NOT_FOUND;
    }
    pthread_mutex_unlock(&state->state_lock);
    if (state_out) {
        *state_out = state;
    }
    return SS_ERR_OK;
}

static int send_read_done(int fd, const uint8_t corr_id[16], uint32_t code, const char *msg, uint64_t version) {
    Nfs__ReadDone done = NFS__READ_DONE__INIT;
    Nfs__Status status = NFS__STATUS__INIT;
    status.error_code = code;
    status.error_message = (char *)(msg ? msg : "");
    done.status = &status;
    done.version = version;
    return ss_transport_send_proto(fd, OP_CLIENT_READ, SS_FLAG_RESP | (code ? SS_FLAG_ERROR : 0), corr_id, &done.base);
}

static int send_stream_done(int fd, const uint8_t corr_id[16], uint32_t code, const char *msg, uint64_t version) {
    Nfs__ClientStreamDone done = NFS__CLIENT_STREAM_DONE__INIT;
    Nfs__Status status = NFS__STATUS__INIT;
    status.error_code = code;
    status.error_message = (char *)(msg ? msg : "");
    done.status = &status;
    done.version = version;
    return ss_transport_send_proto(fd, OP_CLIENT_STREAM, SS_FLAG_RESP | (code ? SS_FLAG_ERROR : 0), corr_id, &done.base);
}

static int send_checkpoint_view_done(int fd, const uint8_t corr_id[16], uint32_t code, const char *msg, uint64_t version) {
    Nfs__ClientCheckpointViewDone done = NFS__CLIENT_CHECKPOINT_VIEW_DONE__INIT;
    Nfs__Status status = NFS__STATUS__INIT;
    status.error_code = code;
    status.error_message = (char *)(msg ? msg : "");
    done.status = &status;
    done.version = version;
    return ss_transport_send_proto(fd, OP_CLIENT_CHECKPOINT_VIEW, SS_FLAG_RESP | (code ? SS_FLAG_ERROR : 0), corr_id, &done.base);
}

static void log_client_event(SsContext *ctx, const SsClientConn *conn, uint16_t opcode, const uint8_t corr_id[16], const Nfs__Ticket *ticket, uint32_t code, const char *result, double latency_ms) {
    char corr_buf[37];
    ss_uuid_to_string(corr_id, corr_buf);
    SsLogEntry entry = {
        .role = "SS",
        .event = "client-op",
        .corr_id = corr_buf,
        .opcode = opcode,
        .opcode_name = ss_opcode_name(opcode),
        .user_id = ticket ? ticket->user_id : 0,
        .file_id = ticket ? ticket->file_id : 0,
        .server_id = ss_context_get_server_id(ctx),
        .source_addr = conn->remote_ip,
        .source_port = conn->remote_port,
        .dest_addr = ctx->config.client_bind_addr,
        .dest_port = ctx->config.client_bind_port,
        .latency_ms = latency_ms,
        .error_code = code,
        .result = result
    };
    ss_log_write(&entry);
}

static int ticket_requires_user(const Nfs__Ticket *ticket) {
    return ticket && ticket->user_id != 0;
}

static int write_session_init(WriteSession *session) {
    memset(session, 0, sizeof(*session));
    session->words = NULL;
    session->word_count = 0;
    session->word_cap = 0;
    session->trailing_delim = NULL;
    return 0;
}

static void write_session_reset(WriteSession *session) {
    for (size_t i = 0; i < session->word_count; ++i) {
        free(session->words[i]);
    }
    free(session->words);
    free(session->trailing_delim);
    session->words = NULL;
    session->word_count = 0;
    session->word_cap = 0;
    session->trailing_delim = NULL;
}

static int write_session_reserve(WriteSession *session, size_t needed) {
    if (needed <= session->word_cap) return 0;
    size_t new_cap = session->word_cap ? session->word_cap * 2 : 8;
    while (new_cap < needed) new_cap *= 2;
    char **tmp = realloc(session->words, new_cap * sizeof(char *));
    if (!tmp) return -1;
    session->words = tmp;
    session->word_cap = new_cap;
    return 0;
}

static int write_session_set_anchor(WriteSession *session, uint64_t file_id, FileState *state, uint64_t sentence_id, uint64_t prev_id, bool is_append, uint64_t user_id) {
    session->file_id = file_id;
    session->state = state;
    session->sentence_id = sentence_id;
    session->prev_sentence_id = prev_id;
    session->is_append = is_append;
    session->user_id = user_id;
    return 0;
}

static int write_session_set_words_from_text(WriteSession *session, const char *text, size_t len) {
    write_session_reserve(session, 0);
    session->word_count = 0;
    size_t trimmed_len = len;
    while (trimmed_len > 0 && text[trimmed_len - 1] == ' ') {
        trimmed_len--;
    }
    size_t delim_start = trimmed_len;
    while (delim_start > 0 && is_sentence_delim(text[delim_start - 1])) {
        delim_start--;
    }
    free(session->trailing_delim);
    session->trailing_delim = NULL;
    size_t delim_len = trimmed_len - delim_start;
    if (delim_len > 0) {
        session->trailing_delim = ss_strndup(text + delim_start, delim_len);
        if (!session->trailing_delim) {
            return -1;
        }
    }
    size_t payload_len = delim_start;
    size_t count = 0;
    size_t i = 0;
    while (i < payload_len) {
        while (i < payload_len && text[i] == ' ') i++;
        if (i >= payload_len) break;
        size_t start = i;
        while (i < payload_len && text[i] != ' ') i++;
        size_t word_len = i - start;
        if (write_session_reserve(session, count + 1) != 0) {
            session->word_count = count;
            return -1;
        }
        char *word = ss_strndup(text + start, word_len);
        if (!word) {
            session->word_count = count;
            return -1;
        }
        session->words[count++] = word;
        session->word_count = count;
    }
    session->word_count = count;
    return 0;
}

static int write_session_insert_tokens(WriteSession *session, uint32_t word_index, const char *content) {
    size_t len = strlen(content);
    size_t token_count = 0;
    char **tokens = split_words(content, len, &token_count);
    if (token_count == (size_t)-1) {
        return -1;
    }
    if (token_count == 0 || !tokens) {
        free(tokens);
        return 0;
    }
    if (write_session_reserve(session, session->word_count + token_count) != 0) {
        free_word_array(tokens, token_count);
        return -1;
    }
    size_t insert_pos = word_index - 1;
    for (size_t i = session->word_count; i > insert_pos; --i) {
        session->words[i + token_count - 1] = session->words[i - 1];
    }
    for (size_t i = 0; i < token_count; ++i) {
        session->words[insert_pos + i] = tokens[i];
    }
    session->word_count += token_count;
    free(tokens);
    return 0;
}

static int perform_write_commit(SsContext *ctx, SsClientConn *conn, WriteSession *session, const uint8_t corr_id[16], const Nfs__Ticket *ticket) {
    struct timespec op_start;
    clock_gettime(CLOCK_MONOTONIC, &op_start);
    FileState *state = session->state;
    pthread_rwlock_wrlock(&state->guard);
    char *before_bytes = NULL;
    size_t before_len = 0;
    if (ss_file_materialize(state, &before_bytes, &before_len) != 0) {
        pthread_rwlock_unlock(&state->guard);
        free(before_bytes);
        return send_status_only(conn->fd, OP_CLIENT_WRITE_COMMIT, corr_id, SS_ERR_INTERNAL, "Materialize failed");
    }
    SsJournalRecord journal = {
        .state = SS_JOURNAL_PREPARED,
        .file_id = state->file_id,
        .prior_version = state->metadata.version,
        .ts_unix = time(NULL),
        .user_id = session->user_id,
        .before_size = before_len,
        .before_bytes = (uint8_t *)before_bytes
    };
    if (ss_file_write_journal(state, &journal) != 0) {
        pthread_rwlock_unlock(&state->guard);
        ss_file_free_journal_record(&journal);
        return send_status_only(conn->fd, OP_CLIENT_WRITE_COMMIT, corr_id, SS_ERR_INTERNAL, "Journal write failed");
    }
    size_t sentence_len = 0;
    char *sentence_text = join_words(session, &sentence_len);
    if (!sentence_text) {
        pthread_rwlock_unlock(&state->guard);
        ss_file_free_journal_record(&journal);
        return send_status_only(conn->fd, OP_CLIENT_WRITE_COMMIT, corr_id, SS_ERR_INTERNAL, "Join failed");
    }
    const char *suffix = (session->trailing_delim && session->trailing_delim[0]) ? session->trailing_delim : "";
    if (suffix[0]) {
        int append_suffix = 1;
        if (sentence_len > 0 && is_sentence_delim(sentence_text[sentence_len - 1])) {
            append_suffix = 0;
        }
        if (append_suffix) {
            size_t suffix_len = strlen(suffix);
            char *extended = malloc(sentence_len + suffix_len + 1);
            if (!extended) {
                free(sentence_text);
                pthread_rwlock_unlock(&state->guard);
                ss_file_free_journal_record(&journal);
                return send_status_only(conn->fd, OP_CLIENT_WRITE_COMMIT, corr_id, SS_ERR_INTERNAL, "Alloc failed");
            }
            memcpy(extended, sentence_text, sentence_len);
            memcpy(extended + sentence_len, suffix, suffix_len);
            extended[sentence_len + suffix_len] = '\0';
            free(sentence_text);
            sentence_text = extended;
            sentence_len += suffix_len;
        }
    }
    char **sentences = NULL;
    size_t sentence_count = 0;
    tokenize_sentences(sentence_text ? sentence_text : "", sentence_len, &sentences, &sentence_count);
    free(sentence_text);
    SentenceNode **nodes = NULL;
    if (sentence_count > 0) {
        nodes = calloc(sentence_count, sizeof(SentenceNode *));
    }
    int append_fd = open(state->append_path, O_CREAT | O_WRONLY | O_APPEND, 0644);
    if (append_fd < 0) {
        free_sentence_array(sentences, sentence_count);
        pthread_rwlock_unlock(&state->guard);
        ss_file_free_journal_record(&journal);
        return send_status_only(conn->fd, OP_CLIENT_WRITE_COMMIT, corr_id, SS_ERR_INTERNAL, "Append open failed");
    }
    uint64_t prev_append_size = state->append_size;
    uint64_t offset = state->append_size;
    for (size_t i = 0; i < sentence_count; ++i) {
        size_t len = strlen(sentences[i]);
        if (write(append_fd, sentences[i], len) != (ssize_t)len) {
            close(append_fd);
            free_sentence_array(sentences, sentence_count);
            pthread_rwlock_unlock(&state->guard);
            ss_file_free_journal_record(&journal);
            return send_status_only(conn->fd, OP_CLIENT_WRITE_COMMIT, corr_id, SS_ERR_INTERNAL, "Append write failed");
        }
        SentenceNode *node = calloc(1, sizeof(SentenceNode));
        node->buf = SS_BUFFER_APPEND;
        node->start = offset;
        node->end = offset + len;
        node->sentence_id = state->next_sentence_id++;
        nodes[i] = node;
        offset += len;
    }
    if (fsync(append_fd) != 0) {
        close(append_fd);
        free_sentence_array(sentences, sentence_count);
        dispose_sentence_nodes(nodes, sentence_count);
        state->append_size = prev_append_size;
        pthread_rwlock_unlock(&state->guard);
        ss_file_free_journal_record(&journal);
        return send_status_only(conn->fd, OP_CLIENT_WRITE_COMMIT, corr_id, SS_ERR_INTERNAL, "Append fsync failed");
    }
    state->append_size = offset;
    close(append_fd);
    if (!session->is_append) {
        SentenceNode *victim = ss_file_find_sentence(state, session->sentence_id);
        if (!victim) {
            pthread_rwlock_unlock(&state->guard);
            free_sentence_array(sentences, sentence_count);
            dispose_sentence_nodes(nodes, sentence_count);
            ss_file_free_journal_record(&journal);
            return send_status_only(conn->fd, OP_CLIENT_WRITE_COMMIT, corr_id, SS_ERR_CONFLICT, "Sentence missing");
        }
        ss_file_replace_node(state, victim, nodes, sentence_count);
    } else if (sentence_count > 0) {
        SentenceNode *prev = NULL;
        if (session->prev_sentence_id != 0) {
            prev = ss_file_find_sentence(state, session->prev_sentence_id);
            if (!prev) {
                pthread_rwlock_unlock(&state->guard);
                free_sentence_array(sentences, sentence_count);
                dispose_sentence_nodes(nodes, sentence_count);
                ss_file_free_journal_record(&journal);
                return send_status_only(conn->fd, OP_CLIENT_WRITE_COMMIT, corr_id, SS_ERR_CONFLICT, "Append anchor missing");
            }
        } else {
            prev = state->tail;
        }
        ss_file_insert_after(state, prev, nodes, sentence_count);
    }
    free(nodes);
    free_sentence_array(sentences, sentence_count);
    uint64_t words = 0, chars = 0, bytes = 0;
    ss_file_recompute_counts(state, &words, &chars, &bytes);
    state->metadata.word_count = words;
    state->metadata.char_count = chars;
    state->metadata.size_bytes = bytes;
    state->metadata.version += 1;
    state->metadata.updated_unix = time(NULL);
    state->metadata.last_access_unix = state->metadata.updated_unix;
    ss_file_save_metadata(state);
    ss_file_snapshot_idx(state);
    if (ss_file_mark_journal_committed(state) != 0) {
        ss_file_free_journal_record(&journal);
        pthread_rwlock_unlock(&state->guard);
        return send_status_only(conn->fd, OP_CLIENT_WRITE_COMMIT, corr_id, SS_ERR_INTERNAL, "Journal commit failed");
    }
    send_file_update_notify(ctx, state);
    ss_file_free_journal_record(&journal);
    uint64_t new_version = state->metadata.version;
    pthread_rwlock_unlock(&state->guard);
    Nfs__ClientWriteCommitResp resp = NFS__CLIENT_WRITE_COMMIT_RESP__INIT;
    Nfs__Status status = NFS__STATUS__INIT;
    status.error_code = SS_ERR_OK;
    status.error_message = (char *)"OK";
    resp.status = &status;
    resp.new_version = new_version;
    log_client_event(ctx, conn, OP_CLIENT_WRITE_COMMIT, corr_id, ticket, SS_ERR_OK, "WRITE_COMMIT_OK", elapsed_ms_since(&op_start));
    return ss_transport_send_proto(conn->fd, OP_CLIENT_WRITE_COMMIT, SS_FLAG_RESP, corr_id, &resp.base);
}

static int tokenize_sentences(const char *text, size_t len, char ***sentences_out, size_t *count_out) {
    char **sentences = NULL;
    size_t count = 0;
    size_t cap = 0;
    size_t start = 0;
    for (size_t i = 0; i < len; ++i) {
        char c = text[i];
        if (c == '.' || c == '!' || c == '?') {
            size_t end = i + 1;
            size_t slice = end - start;
            if (slice > 0) {
                if (count == cap) {
                    size_t new_cap = cap ? cap * 2 : 4;
                    char **tmp = realloc(sentences, new_cap * sizeof(char *));
                    if (!tmp) {
                        free_sentence_array(sentences, count);
                        return -1;
                    }
                    sentences = tmp;
                    cap = new_cap;
                }
                sentences[count++] = strndup(text + start, slice);
            }
            start = end;
        }
    }
    if (start < len) {
        size_t slice = len - start;
        if (slice > 0) {
            if (count == cap) {
                size_t new_cap = cap ? cap * 2 : 4;
                char **tmp = realloc(sentences, new_cap * sizeof(char *));
                if (!tmp) {
                    free_sentence_array(sentences, count);
                    return -1;
                }
                sentences = tmp;
                cap = new_cap;
            }
            sentences[count++] = strndup(text + start, slice);
        }
    }
    *sentences_out = sentences;
    *count_out = count;
    return 0;
}

static void free_sentence_array(char **arr, size_t count) {
    if (!arr) return;
    for (size_t i = 0; i < count; ++i) {
        free(arr[i]);
    }
    free(arr);
}

static void dispose_sentence_nodes(SentenceNode **nodes, size_t count) {
    if (!nodes) return;
    for (size_t i = 0; i < count; ++i) {
        free(nodes[i]);
    }
    free(nodes);
}

static char *join_words(WriteSession *session, size_t *out_len) {
    if (session->word_count == 0) {
        *out_len = 0;
        return strdup("");
    }
    size_t total = 0;
    for (size_t i = 0; i < session->word_count; ++i) {
        total += strlen(session->words[i]);
    }
    total += session->word_count - 1;
    char *buffer = malloc(total + 1);
    size_t pos = 0;
    for (size_t i = 0; i < session->word_count; ++i) {
        size_t len = strlen(session->words[i]);
        memcpy(buffer + pos, session->words[i], len);
        pos += len;
        if (i + 1 < session->word_count) {
            buffer[pos++] = ' ';
        }
    }
    buffer[pos] = '\0';
    *out_len = pos;
    return buffer;
}

static char **split_words(const char *text, size_t len, size_t *count_out) {
    if (count_out) {
        *count_out = 0;
    }
    char **words = NULL;
    size_t count = 0;
    size_t cap = 0;
    size_t i = 0;
    while (i < len) {
        while (i < len && text[i] == ' ') i++;
        if (i >= len) break;
        size_t start = i;
        while (i < len && text[i] != ' ') i++;
        size_t word_len = i - start;
        if (word_len == 0) continue;
        if (count == cap) {
            size_t new_cap = cap ? cap * 2 : 4;
            char **tmp = realloc(words, new_cap * sizeof(char *));
            if (!tmp) {
                free_word_array(words, count);
                if (count_out) {
                    *count_out = (size_t)-1;
                }
                return NULL;
            }
            words = tmp;
            cap = new_cap;
        }
        words[count++] = strndup(text + start, word_len);
    }
    if (count_out) {
        *count_out = count;
    }
    return words;
}

static void free_word_array(char **words, size_t count) {
    if (!words) return;
    for (size_t i = 0; i < count; ++i) {
        free(words[i]);
    }
    free(words);
}

static int send_status_only(int fd, uint16_t opcode, const uint8_t corr_id[16], uint32_t code, const char *msg) {
    Nfs__Status status = NFS__STATUS__INIT;
    status.error_code = code;
    status.error_message = (char *)(msg ? msg : "");
    uint16_t flags = SS_FLAG_RESP | (code ? SS_FLAG_ERROR : 0);
    switch (opcode) {
        case OP_CLIENT_WRITE_BEGIN: {
            Nfs__ClientWriteBeginResp resp = NFS__CLIENT_WRITE_BEGIN_RESP__INIT;
            resp.status = &status;
            return ss_transport_send_proto(fd, opcode, flags, corr_id, &resp.base);
        }
        case OP_CLIENT_WRITE_APPLY: {
            Nfs__ClientWriteApplyResp resp = NFS__CLIENT_WRITE_APPLY_RESP__INIT;
            resp.status = &status;
            return ss_transport_send_proto(fd, opcode, flags, corr_id, &resp.base);
        }
        case OP_CLIENT_WRITE_COMMIT: {
            Nfs__ClientWriteCommitResp resp = NFS__CLIENT_WRITE_COMMIT_RESP__INIT;
            resp.status = &status;
            resp.new_version = 0;
            return ss_transport_send_proto(fd, opcode, flags, corr_id, &resp.base);
        }
        case OP_CLIENT_UNDO: {
            Nfs__ClientUndoResp resp = NFS__CLIENT_UNDO_RESP__INIT;
            resp.status = &status;
            resp.new_version = 0;
            return ss_transport_send_proto(fd, opcode, flags, corr_id, &resp.base);
        }
        case OP_CLIENT_CHECKPOINT_CREATE: {
            Nfs__ClientCheckpointCreateResp resp = NFS__CLIENT_CHECKPOINT_CREATE_RESP__INIT;
            resp.status = &status;
            resp.version = 0;
            return ss_transport_send_proto(fd, opcode, flags, corr_id, &resp.base);
        }
        case OP_CLIENT_CHECKPOINT_REVERT: {
            Nfs__ClientCheckpointRevertResp resp = NFS__CLIENT_CHECKPOINT_REVERT_RESP__INIT;
            resp.status = &status;
            resp.new_version = 0;
            return ss_transport_send_proto(fd, opcode, flags, corr_id, &resp.base);
        }
        case OP_CLIENT_CHECKPOINT_LIST: {
            Nfs__ClientCheckpointListResp resp = NFS__CLIENT_CHECKPOINT_LIST_RESP__INIT;
            resp.status = &status;
            resp.n_tags = 0;
            resp.tags = NULL;
            return ss_transport_send_proto(fd, opcode, flags, corr_id, &resp.base);
        }
        default:
            return ss_transport_send_proto(fd, opcode, flags, corr_id, &status.base);
    }
}

static int handle_checkpoint_materialize(FileState *state, const char *tag, char **data_out, size_t *len_out) {
    char path[PATH_MAX];
    if (snprintf(path, sizeof(path), "%s/%s.snap", state->checkpoints_path, tag) >= (int)sizeof(path)) {
        return -1;
    }
    FILE *fp = fopen(path, "rb");
    if (!fp) {
        return -1;
    }
    fseek(fp, 0, SEEK_END);
    long sz = ftell(fp);
    fseek(fp, 0, SEEK_SET);
    char *buf = malloc(sz + 1);
    if (!buf) {
        fclose(fp);
        return -1;
    }
    if (sz > 0 && fread(buf, 1, sz, fp) != (size_t)sz) {
        free(buf);
        fclose(fp);
        return -1;
    }
    fclose(fp);
    buf[sz] = '\0';
    *data_out = buf;
    *len_out = sz;
    return 0;
}

static int save_checkpoint(FileState *state, const char *tag, const char *data, size_t len) {
    char path[PATH_MAX];
    if (snprintf(path, sizeof(path), "%s/%s.snap", state->checkpoints_path, tag) >= (int)sizeof(path)) {
        return -1;
    }
    char tmp_path[PATH_MAX];
    if (snprintf(tmp_path, sizeof(tmp_path), "%s.tmp", path) >= (int)sizeof(tmp_path)) {
        return -1;
    }
    FILE *fp = fopen(tmp_path, "wb");
    if (!fp) {
        return -1;
    }
    if (len > 0 && fwrite(data, 1, len, fp) != len) {
        fclose(fp);
        unlink(tmp_path);
        return -1;
    }
    if (fflush(fp) != 0 || fsync(fileno(fp)) != 0) {
        fclose(fp);
        unlink(tmp_path);
        return -1;
    }
    fclose(fp);
    if (rename(tmp_path, path) != 0) {
        unlink(tmp_path);
        return -1;
    }
    return 0;
}

static int checkpoint_tag_valid(const char *tag) {
    if (!tag || !*tag) return 0;
    for (const char *p = tag; *p; ++p) {
        if (!( (*p >= 'a' && *p <= 'z') || (*p >= 'A' && *p <= 'Z') || (*p >= '0' && *p <= '9') || *p == '_' || *p == '-' || *p == '.')) {
            return 0;
        }
    }
    return 1;
}

static int revert_from_bytes(FileState *state, const uint8_t *bytes, size_t len, uint64_t new_version) {
    int fd = open(state->original_path, O_CREAT | O_WRONLY | O_TRUNC, 0644);
    if (fd < 0) return -1;
    if (len > 0 && write(fd, bytes, len) != (ssize_t)len) {
        close(fd);
        return -1;
    }
    fsync(fd);
    close(fd);
    if (truncate(state->append_path, 0) != 0) {
        return -1;
    }
    state->append_size = 0;
    ss_file_rebuild_from_original(state);
    uint64_t words = 0, chars = 0, bytes_len = 0;
    ss_file_recompute_counts(state, &words, &chars, &bytes_len);
    state->metadata.word_count = words;
    state->metadata.char_count = chars;
    state->metadata.size_bytes = bytes_len;
    state->metadata.version = new_version;
    state->metadata.updated_unix = time(NULL);
    state->metadata.last_access_unix = state->metadata.updated_unix;
    ss_file_save_metadata(state);
    ss_file_snapshot_idx(state);
    return 0;
}

static void send_file_update_notify(SsContext *ctx, FileState *state) {
    int fd;
    pthread_mutex_lock(&ctx->ns_send_lock);
    fd = ctx->ns_control_fd;
    if (fd < 0) {
        pthread_mutex_unlock(&ctx->ns_send_lock);
        return;
    }
    Nfs__SsFileUpdateNotify notify = NFS__SS_FILE_UPDATE_NOTIFY__INIT;
    Nfs__FileSummary summary = NFS__FILE_SUMMARY__INIT;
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
    notify.summary = &summary;
    notify.server_id = ss_context_get_server_id(ctx);
    notify.file_id = state->metadata.file_id;
    uint8_t corr_id[16];
    ss_uuid_v4(corr_id);
    ss_transport_send_proto(fd, OP_SS_FILE_UPDATE_NOTIFY, SS_FLAG_REQ, corr_id, &notify.base);
    pthread_mutex_unlock(&ctx->ns_send_lock);

    char corr_buf[37];
    ss_uuid_to_string(corr_id, corr_buf);
    SsLogEntry entry = {
        .role = "SS",
        .event = "ns-notify",
        .corr_id = corr_buf,
        .opcode = OP_SS_FILE_UPDATE_NOTIFY,
        .opcode_name = ss_opcode_name(OP_SS_FILE_UPDATE_NOTIFY),
        .user_id = 0,
        .file_id = state->metadata.file_id,
        .server_id = ss_context_get_server_id(ctx),
        .source_addr = ctx->config.client_bind_addr,
        .source_port = ctx->config.client_bind_port,
        .dest_addr = ctx->config.ns_host,
        .dest_port = ctx->config.ns_port,
        .latency_ms = 0.0,
        .error_code = SS_ERR_OK,
        .result = "OK"
    };
    ss_log_write(&entry);
}
