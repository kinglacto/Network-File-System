#include "ss_client.h"

#include "errors.h"
#include "protocol.h"
#include "transport.h"
#include "uuid.h"

#include <errno.h>
#include <netdb.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <inttypes.h>
#include <sys/socket.h>
#include <unistd.h>

typedef struct {
    uint8_t *data;
    size_t len;
    size_t cap;
} Buffer;

static int connect_to_peer(const char *host, uint32_t port, ClientLogger *logger);
static void buffer_init(Buffer *buf) { buf->data = NULL; buf->len = buf->cap = 0; }
static void buffer_free(Buffer *buf) { free(buf->data); buf->data = NULL; buf->len = buf->cap = 0; }
static int buffer_append(Buffer *buf, const uint8_t *chunk, size_t len);
static uint32_t status_code(const Nfs__Status *status, const char **msg_out);
static void print_ss_error(const char *op, uint32_t code, const char *msg);
static int buffer_append_checked(Buffer *buf, const uint8_t *chunk, size_t len,
                                 const char *op, const char *subject);
static void report_io_failure(const char *op, const char *subject, const char *phase, int err,
                              ClientLogger *logger);

static int connect_to_peer(const char *host, uint32_t port, ClientLogger *logger) {
    if (!host || port == 0 || port > 65535) {
        errno = EINVAL;
        return -1;
    }
    char port_str[8];
    snprintf(port_str, sizeof(port_str), "%u", (unsigned)port);
    struct addrinfo hints = {
        .ai_family = AF_UNSPEC,
        .ai_socktype = SOCK_STREAM,
    };
    struct addrinfo *res = NULL;
    int rc = getaddrinfo(host, port_str, &hints, &res);
    if (rc != 0) {
        errno = EINVAL;
        return -1;
    }
    int fd = -1;
    for (struct addrinfo *p = res; p; p = p->ai_next) {
        fd = socket(p->ai_family, p->ai_socktype, p->ai_protocol);
        if (fd < 0) continue;
        if (connect(fd, p->ai_addr, p->ai_addrlen) == 0) {
            break;
        }
        close(fd);
        fd = -1;
    }
    freeaddrinfo(res);
    if (fd >= 0 && logger) {
        LOG_INFO(logger, "Connected to storage server %s:%u (fd=%d)", host, (unsigned)port, fd);
    }
    return fd;
}

static int buffer_append(Buffer *buf, const uint8_t *chunk, size_t len) {
    if (len == 0) {
        return 0;
    }
    size_t need = buf->len + len;
    if (need > buf->cap) {
        size_t new_cap = buf->cap ? buf->cap * 2 : 4096;
        while (new_cap < need) new_cap *= 2;
        uint8_t *tmp = realloc(buf->data, new_cap);
        if (!tmp) {
            return -1;
        }
        buf->data = tmp;
        buf->cap = new_cap;
    }
    memcpy(buf->data + buf->len, chunk, len);
    buf->len += len;
    return 0;
}

static uint32_t status_code(const Nfs__Status *status, const char **msg_out) {
    if (msg_out) {
        *msg_out = status && status->error_message ? status->error_message : "";
    }
    return status ? status->error_code : ERR_INTERNAL;
}

static void print_ss_error(const char *op, uint32_t code, const char *msg) {
    char buf[256];
    format_error(buf, sizeof(buf), code, msg);
    fprintf(stderr, "%s failed: %s\n", op, buf);
}

static int buffer_append_checked(Buffer *buf, const uint8_t *chunk, size_t len,
                                 const char *op, const char *subject) {
    if (buffer_append(buf, chunk, len) != 0) {
        if (subject && subject[0]) {
            fprintf(stderr, "%s %s failed: out of memory\n", op, subject);
        } else {
            fprintf(stderr, "%s failed: out of memory\n", op);
        }
        return -1;
    }
    return 0;
}

static void report_io_failure(const char *op, const char *subject, const char *phase, int err,
                              ClientLogger *logger) {
    const char *err_str = strerror(err);
    const char *stage = phase && phase[0] ? phase : "operation";
    if (subject && subject[0]) {
        fprintf(stderr, "%s %s %s failed: %s\n", op, subject, stage, err_str);
        if (logger) {
            LOG_ERROR(logger, "%s %s %s failed: %s", op, subject, stage, err_str);
        }
    } else {
        fprintf(stderr, "%s %s failed: %s\n", op, stage, err_str);
        if (logger) {
            LOG_ERROR(logger, "%s %s failed: %s", op, stage, err_str);
        }
    }
}

int ss_do_read(const Nfs__Ticket *ticket, ClientLogger *logger, const char *filename) {
    if (!ticket || !logger) return -1;
    int fd = connect_to_peer(ticket->server_addr, ticket->server_port, logger);
    if (fd < 0) return -1;
    uint8_t corr_id[16];
    if (uuid_v4(corr_id) != 0) {
        close(fd);
        return -1;
    }
    Nfs__ClientReadReq req = NFS__CLIENT_READ_REQ__INIT;
    req.ticket = (Nfs__Ticket *)ticket;
    char peer[160];
    snprintf(peer, sizeof(peer), "%s:%u", ticket->server_addr, (unsigned)ticket->server_port);
    if (transport_send_proto(fd, OP_CLIENT_READ, NFS_FLAG_REQ, corr_id, &req.base, logger, peer) != 0) {
        close(fd);
        return -1;
    }
    Buffer buf;
    buffer_init(&buf);
    int rc = 0;
    while (1) {
        NfsFrameHeader hdr;
        uint8_t *payload = NULL;
        if (transport_recv(fd, &hdr, &payload, logger) != 0) {
            int err = errno;
            report_io_failure("READ", filename, "stream", err, logger);
            rc = -1;
            break;
        }
        if (memcmp(hdr.corr_id, corr_id, 16) != 0) {
            free(payload);
            continue;
        }
        if (hdr.opcode != OP_CLIENT_READ) {
            free(payload);
            continue;
        }
        if (hdr.flags & NFS_FLAG_MORE) {
            Nfs__ReadChunk *chunk = nfs__read_chunk__unpack(NULL, hdr.payload_len, payload);
            free(payload);
            if (!chunk) {
                rc = -1;
                break;
            }
            if (buffer_append_checked(&buf, (const uint8_t *)chunk->data.data, chunk->data.len,
                                      "READ", filename) != 0) {
                rc = -1;
                nfs__read_chunk__free_unpacked(chunk, NULL);
                break;
            }
            nfs__read_chunk__free_unpacked(chunk, NULL);
            continue;
        }
        Nfs__ReadDone *done = nfs__read_done__unpack(NULL, hdr.payload_len, payload);
        free(payload);
        if (!done) {
            rc = -1;
            break;
        }
        const char *msg = NULL;
        uint32_t code = status_code(done->status, &msg);
        if (code != ERR_OK) {
            print_ss_error("READ", code, msg);
            rc = -1;
            nfs__read_done__free_unpacked(done, NULL);
            break;
        }
        size_t text_len = buf.len;
        if (buffer_append_checked(&buf, (const uint8_t *)"", 1, "READ", filename) != 0) {
            rc = -1;
            nfs__read_done__free_unpacked(done, NULL);
            break;
        }
        printf("%s", (char *)buf.data);
        if (text_len == 0 || buf.data[text_len - 1] != '\n') {
            printf("\n");
        }
        LOG_INFO(logger, "READ %s version=%" PRIu64 " complete", filename, done->version);
        nfs__read_done__free_unpacked(done, NULL);
        break;
    }
    buffer_free(&buf);
    close(fd);
    return rc;
}

int ss_do_stream(const Nfs__Ticket *ticket, ClientLogger *logger, const char *filename) {
    if (!ticket || !logger) return -1;
    int fd = connect_to_peer(ticket->server_addr, ticket->server_port, logger);
    if (fd < 0) return -1;
    uint8_t corr_id[16];
    if (uuid_v4(corr_id) != 0) {
        close(fd);
        return -1;
    }
    Nfs__ClientStreamReq req = NFS__CLIENT_STREAM_REQ__INIT;
    req.ticket = (Nfs__Ticket *)ticket;
    char peer[160];
    snprintf(peer, sizeof(peer), "%s:%u", ticket->server_addr, (unsigned)ticket->server_port);
    if (transport_send_proto(fd, OP_CLIENT_STREAM, NFS_FLAG_REQ, corr_id, &req.base, logger, peer) != 0) {
        close(fd);
        return -1;
    }
    int rc = 0;
    while (1) {
        NfsFrameHeader hdr;
        uint8_t *payload = NULL;
        if (transport_recv(fd, &hdr, &payload, logger) != 0) {
            int err = errno;
            report_io_failure("STREAM", filename, "stream", err, logger);
            rc = -1;
            break;
        }
        if (memcmp(hdr.corr_id, corr_id, 16) != 0 || hdr.opcode != OP_CLIENT_STREAM) {
            free(payload);
            continue;
        }
        if (hdr.flags & NFS_FLAG_MORE) {
            Nfs__ClientStreamWord *word = nfs__client_stream_word__unpack(NULL, hdr.payload_len, payload);
            free(payload);
            if (!word) {
                rc = -1;
                break;
            }
            printf("%s ", word->word);
            fflush(stdout);
            nfs__client_stream_word__free_unpacked(word, NULL);
            continue;
        }
        Nfs__ClientStreamDone *done = nfs__client_stream_done__unpack(NULL, hdr.payload_len, payload);
        free(payload);
        if (!done) {
            rc = -1;
            break;
        }
        const char *msg = NULL;
        uint32_t code = status_code(done->status, &msg);
        if (code != ERR_OK) {
            print_ss_error("STREAM", code, msg);
            rc = -1;
        } else {
            printf("\n");
            LOG_INFO(logger, "STREAM %s version=%" PRIu64 " complete", filename, done->version);
        }
        nfs__client_stream_done__free_unpacked(done, NULL);
        break;
    }
    close(fd);
    return rc;
}

int ss_do_write(const Nfs__Ticket *ticket, ClientLogger *logger, const char *filename,
                uint32_t sentence_no) {
    if (!ticket || !logger) return -1;
    int fd = connect_to_peer(ticket->server_addr, ticket->server_port, logger);
    if (fd < 0) {
        report_io_failure("WRITE", filename, "connect", errno, logger);
        return -1;
    }
    uint8_t corr_id[16];
    if (uuid_v4(corr_id) != 0) {
        close(fd);
        return -1;
    }
    Nfs__ClientWriteBeginReq begin = NFS__CLIENT_WRITE_BEGIN_REQ__INIT;
    begin.ticket = (Nfs__Ticket *)ticket;
    begin.sentence_number = sentence_no;
    begin.expected_version = ticket->version;
    char peer[160];
    snprintf(peer, sizeof(peer), "%s:%u", ticket->server_addr, (unsigned)ticket->server_port);
    if (transport_send_proto(fd, OP_CLIENT_WRITE_BEGIN, NFS_FLAG_REQ, corr_id, &begin.base,
                             logger, peer) != 0) {
        int err = errno;
        report_io_failure("WRITE", filename, "begin send", err, logger);
        close(fd);
        return -1;
    }
    NfsFrameHeader hdr;
    uint8_t *payload = NULL;
    if (transport_recv(fd, &hdr, &payload, logger) != 0) {
        int err = errno;
        report_io_failure("WRITE", filename, "begin recv", err, logger);
        close(fd);
        return -1;
    }
    if (memcmp(hdr.corr_id, corr_id, 16) != 0 || hdr.opcode != OP_CLIENT_WRITE_BEGIN) {
        free(payload);
        close(fd);
        errno = EPROTO;
        return -1;
    }
    Nfs__ClientWriteBeginResp *begin_resp = nfs__client_write_begin_resp__unpack(NULL, hdr.payload_len, payload);
    free(payload);
    if (!begin_resp) {
        close(fd);
        return -1;
    }
    const char *msg = NULL;
    uint32_t code = status_code(begin_resp->status, &msg);
    if (code != ERR_OK) {
        print_ss_error("WRITE begin", code, msg);
        nfs__client_write_begin_resp__free_unpacked(begin_resp, NULL);
        close(fd);
        return -1;
    }
    nfs__client_write_begin_resp__free_unpacked(begin_resp, NULL);
    printf("Sentence locked. Enter '<word_index> <content>' per line, ETIRW to commit.\n");
    char line[2048];
    while (1) {
        printf("WRITE> ");
        fflush(stdout);
        if (!fgets(line, sizeof(line), stdin)) {
            fprintf(stderr, "Input aborted\n");
            close(fd);
            return -1;
        }
        size_t len = strlen(line);
        while (len > 0 && (line[len - 1] == '\n' || line[len - 1] == '\r')) {
            line[--len] = '\0';
        }
        if (strcmp(line, "ETIRW") == 0) {
            break;
        }
        if (len == 0) continue;
        char *sp = strchr(line, ' ');
        if (!sp) {
            fprintf(stderr, "Format: <word_index> <content>\n");
            continue;
        }
        *sp = '\0';
        uint32_t idx = (uint32_t)strtoul(line, NULL, 10);
        const char *content = sp + 1;
        Nfs__ClientWriteApplyReq apply = NFS__CLIENT_WRITE_APPLY_REQ__INIT;
        apply.word_index = idx;
        apply.content = (char *)content;
        if (transport_send_proto(fd, OP_CLIENT_WRITE_APPLY, NFS_FLAG_REQ, corr_id, &apply.base,
                                 logger, peer) != 0) {
            int err = errno;
            report_io_failure("WRITE", filename, "apply send", err, logger);
            close(fd);
            return -1;
        }
        if (transport_recv(fd, &hdr, &payload, logger) != 0) {
            int err = errno;
            report_io_failure("WRITE", filename, "apply recv", err, logger);
            close(fd);
            return -1;
        }
        if (memcmp(hdr.corr_id, corr_id, 16) != 0 || hdr.opcode != OP_CLIENT_WRITE_APPLY) {
            free(payload);
            close(fd);
            errno = EPROTO;
            return -1;
        }
        Nfs__ClientWriteApplyResp *apply_resp = nfs__client_write_apply_resp__unpack(NULL, hdr.payload_len, payload);
        free(payload);
        if (!apply_resp) {
            close(fd);
            return -1;
        }
        code = status_code(apply_resp->status, &msg);
        if (code != ERR_OK) {
            print_ss_error("WRITE apply", code, msg);
            nfs__client_write_apply_resp__free_unpacked(apply_resp, NULL);
            close(fd);
            return -1;
        }
        nfs__client_write_apply_resp__free_unpacked(apply_resp, NULL);
    }
    Nfs__ClientWriteCommitReq commit = NFS__CLIENT_WRITE_COMMIT_REQ__INIT;
    if (transport_send_proto(fd, OP_CLIENT_WRITE_COMMIT, NFS_FLAG_REQ, corr_id, &commit.base,
                             logger, peer) != 0) {
        int err = errno;
        report_io_failure("WRITE", filename, "commit send", err, logger);
        close(fd);
        return -1;
    }
    if (transport_recv(fd, &hdr, &payload, logger) != 0) {
        int err = errno;
        report_io_failure("WRITE", filename, "commit recv", err, logger);
        close(fd);
        return -1;
    }
    if (memcmp(hdr.corr_id, corr_id, 16) != 0 || hdr.opcode != OP_CLIENT_WRITE_COMMIT) {
        free(payload);
        close(fd);
        errno = EPROTO;
        return -1;
    }
    Nfs__ClientWriteCommitResp *commit_resp = nfs__client_write_commit_resp__unpack(NULL, hdr.payload_len, payload);
    free(payload);
    if (!commit_resp) {
        close(fd);
        return -1;
    }
    code = status_code(commit_resp->status, &msg);
    if (code != ERR_OK) {
        print_ss_error("WRITE commit", code, msg);
        nfs__client_write_commit_resp__free_unpacked(commit_resp, NULL);
        close(fd);
        return -1;
    }
    printf("Write committed. New version %" PRIu64 "\n", commit_resp->new_version);
    nfs__client_write_commit_resp__free_unpacked(commit_resp, NULL);
    close(fd);
    return 0;
}

int ss_do_undo(const Nfs__Ticket *ticket, ClientLogger *logger, const char *filename) {
    (void)filename;
    if (!ticket || !logger) return -1;
    int fd = connect_to_peer(ticket->server_addr, ticket->server_port, logger);
    if (fd < 0) return -1;
    uint8_t corr_id[16];
    if (uuid_v4(corr_id) != 0) {
        close(fd);
        return -1;
    }
    Nfs__ClientUndoReq req = NFS__CLIENT_UNDO_REQ__INIT;
    req.ticket = (Nfs__Ticket *)ticket;
    char peer[160];
    snprintf(peer, sizeof(peer), "%s:%u", ticket->server_addr, (unsigned)ticket->server_port);
    if (transport_send_proto(fd, OP_CLIENT_UNDO, NFS_FLAG_REQ, corr_id, &req.base, logger, peer) != 0) {
        close(fd);
        return -1;
    }
    NfsFrameHeader hdr;
    uint8_t *payload = NULL;
    if (transport_recv(fd, &hdr, &payload, logger) != 0) {
        close(fd);
        return -1;
    }
    if (memcmp(hdr.corr_id, corr_id, 16) != 0 || hdr.opcode != OP_CLIENT_UNDO) {
        free(payload);
        close(fd);
        errno = EPROTO;
        return -1;
    }
    Nfs__ClientUndoResp *resp = nfs__client_undo_resp__unpack(NULL, hdr.payload_len, payload);
    free(payload);
    if (!resp) {
        close(fd);
        return -1;
    }
    const char *msg = NULL;
    uint32_t code = status_code(resp->status, &msg);
    if (code != ERR_OK) {
        print_ss_error("UNDO", code, msg);
        nfs__client_undo_resp__free_unpacked(resp, NULL);
        close(fd);
        return -1;
    }
    printf("Undo complete. New version %" PRIu64 "\n", resp->new_version);
    nfs__client_undo_resp__free_unpacked(resp, NULL);
    close(fd);
    return 0;
}

int ss_checkpoint_create(const Nfs__Ticket *ticket, ClientLogger *logger, const char *filename, const char *tag) {
    (void)filename;
    if (!ticket || !logger) return -1;
    int fd = connect_to_peer(ticket->server_addr, ticket->server_port, logger);
    if (fd < 0) return -1;
    uint8_t corr_id[16];
    if (uuid_v4(corr_id) != 0) {
        close(fd);
        return -1;
    }
    char peer[160];
    snprintf(peer, sizeof(peer), "%s:%u", ticket->server_addr, (unsigned)ticket->server_port);
    Nfs__ClientCheckpointCreateReq req = NFS__CLIENT_CHECKPOINT_CREATE_REQ__INIT;
    req.ticket = (Nfs__Ticket *)ticket;
    req.tag = (char *)tag;
    if (transport_send_proto(fd, OP_CLIENT_CHECKPOINT_CREATE, NFS_FLAG_REQ, corr_id, &req.base, logger, peer) != 0) {
        close(fd);
        return -1;
    }
    NfsFrameHeader hdr;
    uint8_t *payload = NULL;
    if (transport_recv(fd, &hdr, &payload, logger) != 0) {
        close(fd);
        return -1;
    }
    if (memcmp(hdr.corr_id, corr_id, 16) != 0 || hdr.opcode != OP_CLIENT_CHECKPOINT_CREATE) {
        free(payload);
        close(fd);
        errno = EPROTO;
        return -1;
    }
    Nfs__ClientCheckpointCreateResp *resp = nfs__client_checkpoint_create_resp__unpack(NULL, hdr.payload_len, payload);
    free(payload);
    if (!resp) {
        close(fd);
        return -1;
    }
    const char *msg = NULL;
    uint32_t code = status_code(resp->status, &msg);
    if (code != ERR_OK) {
        print_ss_error("CHECKPOINT", code, msg);
        nfs__client_checkpoint_create_resp__free_unpacked(resp, NULL);
        close(fd);
        return -1;
    }
    printf("Checkpoint '%s' created. Version %" PRIu64 "\n", tag, resp->version);
    nfs__client_checkpoint_create_resp__free_unpacked(resp, NULL);
    close(fd);
    return 0;
}

int ss_checkpoint_view(const Nfs__Ticket *ticket, ClientLogger *logger, const char *filename, const char *tag) {
    if (!ticket || !logger) return -1;
    int fd = connect_to_peer(ticket->server_addr, ticket->server_port, logger);
    if (fd < 0) return -1;
    uint8_t corr_id[16];
    if (uuid_v4(corr_id) != 0) {
        close(fd);
        return -1;
    }
    char peer[160];
    snprintf(peer, sizeof(peer), "%s:%u", ticket->server_addr, (unsigned)ticket->server_port);
    Nfs__ClientCheckpointViewReq req = NFS__CLIENT_CHECKPOINT_VIEW_REQ__INIT;
    req.ticket = (Nfs__Ticket *)ticket;
    req.tag = (char *)tag;
    if (transport_send_proto(fd, OP_CLIENT_CHECKPOINT_VIEW, NFS_FLAG_REQ, corr_id, &req.base, logger, peer) != 0) {
        close(fd);
        return -1;
    }
    Buffer buf;
    buffer_init(&buf);
    int rc = 0;
    while (1) {
        NfsFrameHeader hdr;
        uint8_t *payload = NULL;
        if (transport_recv(fd, &hdr, &payload, logger) != 0) {
            int err = errno;
            report_io_failure("VIEWCHECKPOINT", filename, "stream", err, logger);
            rc = -1;
            break;
        }
        if (memcmp(hdr.corr_id, corr_id, 16) != 0 || hdr.opcode != OP_CLIENT_CHECKPOINT_VIEW) {
            free(payload);
            continue;
        }
        if (hdr.flags & NFS_FLAG_MORE) {
            Nfs__ClientCheckpointViewChunk *chunk =
                nfs__client_checkpoint_view_chunk__unpack(NULL, hdr.payload_len, payload);
            free(payload);
            if (!chunk) {
                rc = -1;
                break;
            }
            if (buffer_append_checked(&buf, (const uint8_t *)chunk->data.data, chunk->data.len,
                                      "VIEWCHECKPOINT", filename) != 0) {
                nfs__client_checkpoint_view_chunk__free_unpacked(chunk, NULL);
                rc = -1;
                break;
            }
            nfs__client_checkpoint_view_chunk__free_unpacked(chunk, NULL);
            continue;
        }
        Nfs__ClientCheckpointViewDone *done =
            nfs__client_checkpoint_view_done__unpack(NULL, hdr.payload_len, payload);
        free(payload);
        if (!done) {
            rc = -1;
            break;
        }
        const char *msg = NULL;
        uint32_t code = status_code(done->status, &msg);
        if (code != ERR_OK) {
            print_ss_error("VIEWCHECKPOINT", code, msg);
            nfs__client_checkpoint_view_done__free_unpacked(done, NULL);
            rc = -1;
            break;
        }
        if (buffer_append_checked(&buf, (const uint8_t *)"", 1, "VIEWCHECKPOINT", filename) != 0) {
            nfs__client_checkpoint_view_done__free_unpacked(done, NULL);
            rc = -1;
            break;
        }
        printf("%s\n", (char *)buf.data);
        nfs__client_checkpoint_view_done__free_unpacked(done, NULL);
        break;
    }
    buffer_free(&buf);
    close(fd);
    return rc;
}

int ss_checkpoint_revert(const Nfs__Ticket *ticket, ClientLogger *logger, const char *filename, const char *tag) {
    (void)filename;
    if (!ticket || !logger) return -1;
    int fd = connect_to_peer(ticket->server_addr, ticket->server_port, logger);
    if (fd < 0) return -1;
    uint8_t corr_id[16];
    if (uuid_v4(corr_id) != 0) {
        close(fd);
        return -1;
    }
    char peer[160];
    snprintf(peer, sizeof(peer), "%s:%u", ticket->server_addr, (unsigned)ticket->server_port);
    Nfs__ClientCheckpointRevertReq req = NFS__CLIENT_CHECKPOINT_REVERT_REQ__INIT;
    req.ticket = (Nfs__Ticket *)ticket;
    req.tag = (char *)tag;
    if (transport_send_proto(fd, OP_CLIENT_CHECKPOINT_REVERT, NFS_FLAG_REQ, corr_id, &req.base, logger, peer) != 0) {
        close(fd);
        return -1;
    }
    NfsFrameHeader hdr;
    uint8_t *payload = NULL;
    if (transport_recv(fd, &hdr, &payload, logger) != 0) {
        close(fd);
        return -1;
    }
    if (memcmp(hdr.corr_id, corr_id, 16) != 0 || hdr.opcode != OP_CLIENT_CHECKPOINT_REVERT) {
        free(payload);
        close(fd);
        errno = EPROTO;
        return -1;
    }
    Nfs__ClientCheckpointRevertResp *resp =
        nfs__client_checkpoint_revert_resp__unpack(NULL, hdr.payload_len, payload);
    free(payload);
    if (!resp) {
        close(fd);
        return -1;
    }
    const char *msg = NULL;
    uint32_t code = status_code(resp->status, &msg);
    if (code != ERR_OK) {
        print_ss_error("REVERT", code, msg);
        nfs__client_checkpoint_revert_resp__free_unpacked(resp, NULL);
        close(fd);
        return -1;
    }
    printf("Reverted to checkpoint '%s'. New version %" PRIu64 "\n", tag, resp->new_version);
    nfs__client_checkpoint_revert_resp__free_unpacked(resp, NULL);
    close(fd);
    return 0;
}

int ss_checkpoint_list(const Nfs__Ticket *ticket, ClientLogger *logger, const char *filename) {
    (void)filename;
    if (!ticket || !logger) return -1;
    int fd = connect_to_peer(ticket->server_addr, ticket->server_port, logger);
    if (fd < 0) return -1;
    uint8_t corr_id[16];
    if (uuid_v4(corr_id) != 0) {
        close(fd);
        return -1;
    }
    char peer[160];
    snprintf(peer, sizeof(peer), "%s:%u", ticket->server_addr, (unsigned)ticket->server_port);
    Nfs__ClientCheckpointListReq req = NFS__CLIENT_CHECKPOINT_LIST_REQ__INIT;
    req.ticket = (Nfs__Ticket *)ticket;
    if (transport_send_proto(fd, OP_CLIENT_CHECKPOINT_LIST, NFS_FLAG_REQ, corr_id, &req.base, logger, peer) != 0) {
        close(fd);
        return -1;
    }
    NfsFrameHeader hdr;
    uint8_t *payload = NULL;
    if (transport_recv(fd, &hdr, &payload, logger) != 0) {
        close(fd);
        return -1;
    }
    if (memcmp(hdr.corr_id, corr_id, 16) != 0 || hdr.opcode != OP_CLIENT_CHECKPOINT_LIST) {
        free(payload);
        close(fd);
        errno = EPROTO;
        return -1;
    }
    Nfs__ClientCheckpointListResp *resp =
        nfs__client_checkpoint_list_resp__unpack(NULL, hdr.payload_len, payload);
    free(payload);
    if (!resp) {
        close(fd);
        return -1;
    }
    const char *msg = NULL;
    uint32_t code = status_code(resp->status, &msg);
    if (code != ERR_OK) {
        print_ss_error("LISTCHECKPOINTS", code, msg);
        nfs__client_checkpoint_list_resp__free_unpacked(resp, NULL);
        close(fd);
        return -1;
    }
    if (resp->n_tags == 0) {
        printf("No checkpoints.\n");
    } else {
        for (size_t i = 0; i < resp->n_tags; ++i) {
            printf("-> %s\n", resp->tags[i]);
        }
    }
    nfs__client_checkpoint_list_resp__free_unpacked(resp, NULL);
    close(fd);
    return 0;
}
