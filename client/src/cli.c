#include "cli.h"

#include "errors.h"
#include "ns_client.h"
#include "protocol.h"
#include "ss_client.h"
#include "uuid.h"

#include "nfs.pb-c.h"

#include <errno.h>
#include <stdbool.h>
#include <ctype.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <time.h>

typedef struct {
    ClientSession *session;
    ClientLogger *logger;
} CliContext;

static void trim_newline(char *s) {
    if (!s) return;
    size_t len = strlen(s);
    while (len > 0 && (s[len - 1] == '\n' || s[len - 1] == '\r')) {
        s[--len] = '\0';
    }
}

static size_t split_args(char *line, char *argv[], size_t max_args) {
    size_t count = 0;
    char *save = NULL;
    char *tok = strtok_r(line, " ", &save);
    while (tok && count < max_args) {
        argv[count++] = tok;
        tok = strtok_r(NULL, " ", &save);
    }
    return count;
}

static uint32_t status_code(const Nfs__Status *status, const char **msg_out) {
    if (msg_out) {
        *msg_out = status && status->error_message ? status->error_message : "";
    }
    return status ? status->error_code : ERR_INTERNAL;
}

static void cli_error(const char *op, uint32_t code, const char *msg, FILE *stream) {
    if (!stream) {
        stream = stdout;
    }
    char buf[256];
    format_error(buf, sizeof(buf), code, msg);
    fprintf(stream, "%s failed: %s\n", op, buf);
}

static void report_ns_error(const char *op, const char *phase, int err) {
    if (!phase || !phase[0]) {
        phase = "request";
    }
    fprintf(stderr, "%s %s failed: %s\n", op, phase, strerror(err));
}

static int ensure_logged_in(CliContext *ctx, const char *op) {
    if (session_is_logged_in(ctx->session)) {
        return 0;
    }
    fprintf(stderr, "%s requires login. Use LOGIN <username>.\n", op);
    return -1;
}

static void format_time_field(int64_t ts, char *buf, size_t len) {
    if (!buf || len == 0) {
        return;
    }
    if (ts <= 0) {
        snprintf(buf, len, "n/a");
        return;
    }
    const int64_t offset = 19800; /* UTC+5:30 for IST */
    int64_t adjusted = ts + offset;
    time_t t = (time_t)adjusted;
    struct tm tm;
    if (!gmtime_r(&t, &tm)) {
        snprintf(buf, len, "n/a");
        return;
    }
    strftime(buf, len, "%Y-%m-%d %I:%M:%S %p IST", &tm);
}

static void print_file_summary(const Nfs__FileSummary *f, bool long_format) {
    if (!f) return;
    if (!long_format) {
        printf("-> %s\n", f->filename);
        return;
    }
    char created[32], updated[32], access[32];
    format_time_field(f->created_unix, created, sizeof(created));
    format_time_field(f->updated_unix, updated, sizeof(updated));
    format_time_field(f->last_access_unix, access, sizeof(access));
    printf("%-20s owner=%-12s words=%" PRIu64 " chars=%" PRIu64 " bytes=%" PRIu64 " ver=%" PRIu64 "\n",
           f->filename, f->owner ? f->owner : "-", f->word_count, f->char_count,
           f->size_bytes, f->version);
    printf("  created=%s updated=%s access=%s placements=", created, updated, access);
    if (f->n_placements == 0) {
        printf("n/a");
    } else {
        for (size_t i = 0; i < f->n_placements; ++i) {
            printf("%s%s", i == 0 ? "" : ",", f->placements[i]);
        }
    }
    printf("\n");
}

static void print_user_list(const Nfs__ListUsersResp *resp) {
    if (!resp) return;
    for (size_t i = 0; i < resp->n_users; ++i) {
        Nfs__UserSummary *u = resp->users[i];
        printf("-> %s (id=%" PRIu64 ")\n", u->username, u->user_id);
    }
}

static void print_status_result(const char *op, const Nfs__Status *status) {
    const char *msg = NULL;
    uint32_t code = status_code(status, &msg);
    if (code == ERR_OK) {
        printf("%s: OK\n", op);
    } else {
        char buf[256];
        format_error(buf, sizeof(buf), code, msg);
        printf("%s: %s\n", op, buf);
    }
}

static bool filename_valid(const char *filename, bool require_txt, const char **reason) {
    if (reason) {
        *reason = NULL;
    }
    if (!filename || filename[0] == '\0') {
        if (reason) *reason = "Filename is empty";
        return false;
    }
    if (strchr(filename, '\'') || strchr(filename, '"')) {
        if (reason) *reason = "Filename cannot contain single or double quotes";
        return false;
    }
    if (require_txt) {
        size_t len = strlen(filename);
        if (len < 4 || strcmp(filename + len - 4, ".txt") != 0) {
            if (reason) *reason = "Filename must end with .txt";
            return false;
        }
    }
    return true;
}

static int handle_register(CliContext *ctx, const char *username) {
    Nfs__RegisterReq req = NFS__REGISTER_REQ__INIT;
    req.username = (char *)username;
    NfsFrameHeader hdr;
    uint8_t *payload = NULL;
    if (ns_request(ctx->session, OP_REGISTER, &req.base, &hdr, &payload) != 0) {
        int err = errno;
        report_ns_error("REGISTER", "request", err);
        return -1;
    }
    Nfs__RegisterResp *resp = nfs__register_resp__unpack(NULL, hdr.payload_len, payload);
    free(payload);
    if (!resp) {
        fprintf(stderr, "Failed to decode register response\n");
        return -1;
    }
    const char *msg = NULL;
    uint32_t code = status_code(resp->status, &msg);
    if (code == ERR_OK) {
        printf("Registered user '%s' with id %" PRIu64 ".\n", username, resp->user_id);
    } else {
        cli_error("REGISTER", code, msg, stdout);
    }
    nfs__register_resp__free_unpacked(resp, NULL);
    return code == ERR_OK ? 0 : -1;
}

static int handle_login(CliContext *ctx, const char *username) {
    Nfs__LoginReq req = NFS__LOGIN_REQ__INIT;
    req.username = (char *)username;
    NfsFrameHeader hdr;
    uint8_t *payload = NULL;
    if (ns_request(ctx->session, OP_LOGIN, &req.base, &hdr, &payload) != 0) {
        int err = errno;
        report_ns_error("LOGIN", "request", err);
        return -1;
    }
    Nfs__LoginResp *resp = nfs__login_resp__unpack(NULL, hdr.payload_len, payload);
    free(payload);
    if (!resp) {
        fprintf(stderr, "Failed to decode login response\n");
        return -1;
    }
    const char *msg = NULL;
    uint32_t code = status_code(resp->status, &msg);
    if (code == ERR_OK) {
        ctx->session->user_id = resp->user_id;
        ctx->session->session_expires_unix = resp->expires_unix;
        snprintf(ctx->session->username, sizeof(ctx->session->username), "%s", username);
        char expires_buf[32];
        format_time_field(resp->expires_unix, expires_buf, sizeof(expires_buf));
        printf("Logged in as %s (id=%" PRIu64 "), session expires at %s (unix=%" PRIi64 ").\n",
               username, resp->user_id, expires_buf, resp->expires_unix);
    } else {
        cli_error("LOGIN", code, msg, stdout);
    }
    nfs__login_resp__free_unpacked(resp, NULL);
    return code == ERR_OK ? 0 : -1;
}

static int handle_view(CliContext *ctx, bool view_all, bool long_format) {
    if (ensure_logged_in(ctx, "VIEW") != 0) return -1;
    Nfs__ViewReq req = NFS__VIEW_REQ__INIT;
    req.view_flags = 0;
    if (view_all) {
        req.view_flags |= 0x1;  // VIEW_ALL
    }
    if (long_format) {
        req.view_flags |= 0x2;  // VIEW_LONG
    }
    NfsFrameHeader hdr;
    uint8_t *payload = NULL;
    if (ns_request(ctx->session, OP_VIEW, &req.base, &hdr, &payload) != 0) {
        int err = errno;
        report_ns_error("VIEW", "request", err);
        return -1;
    }
    Nfs__ViewResp *resp = nfs__view_resp__unpack(NULL, hdr.payload_len, payload);
    free(payload);
    if (!resp) {
        fprintf(stderr, "Failed to decode view response\n");
        return -1;
    }
    const char *msg = NULL;
    uint32_t code = status_code(resp->status, &msg);
    if (code != ERR_OK) {
        cli_error("VIEW", code, msg, stdout);
        nfs__view_resp__free_unpacked(resp, NULL);
        return -1;
    }
    for (size_t i = 0; i < resp->n_files; ++i) {
        print_file_summary(resp->files[i], long_format);
    }
    if (resp->n_files == 0) {
        printf("No files to display.\n");
    }
    nfs__view_resp__free_unpacked(resp, NULL);
    return 0;
}

static int handle_list_users(CliContext *ctx) {
    if (ensure_logged_in(ctx, "LIST") != 0) return -1;
    Nfs__ListUsersReq req = NFS__LIST_USERS_REQ__INIT;
    NfsFrameHeader hdr;
    uint8_t *payload = NULL;
    if (ns_request(ctx->session, OP_LIST_USERS, &req.base, &hdr, &payload) != 0) {
        int err = errno;
        report_ns_error("LIST", "request", err);
        return -1;
    }
    Nfs__ListUsersResp *resp = nfs__list_users_resp__unpack(NULL, hdr.payload_len, payload);
    free(payload);
    if (!resp) {
        fprintf(stderr, "Failed to decode list users response\n");
        return -1;
    }
    const char *msg = NULL;
    uint32_t code = status_code(resp->status, &msg);
    if (code != ERR_OK) {
        cli_error("LIST", code, msg, stdout);
    } else {
        print_user_list(resp);
    }
    nfs__list_users_resp__free_unpacked(resp, NULL);
    return code == ERR_OK ? 0 : -1;
}

static void print_acl_section(const char *label, char **items, size_t count) {
    printf("%s: ", label);
    if (!items || count == 0) {
        printf("none\n");
        return;
    }
    for (size_t i = 0; i < count; ++i) {
        printf("%s%s", items[i], (i + 1 < count) ? ", " : "\n");
    }
}

static int handle_info(CliContext *ctx, const char *filename) {
    if (ensure_logged_in(ctx, "INFO") != 0) return -1;
    Nfs__InfoReq req = NFS__INFO_REQ__INIT;
    req.filename = (char *)filename;
    NfsFrameHeader hdr;
    uint8_t *payload = NULL;
    if (ns_request(ctx->session, OP_INFO, &req.base, &hdr, &payload) != 0) {
        int err = errno;
        report_ns_error("INFO", "request", err);
        return -1;
    }
    Nfs__InfoResp *resp = nfs__info_resp__unpack(NULL, hdr.payload_len, payload);
    free(payload);
    if (!resp) {
        fprintf(stderr, "Failed to decode info response\n");
        return -1;
    }
    const char *msg = NULL;
    uint32_t code = status_code(resp->status, &msg);
    if (code != ERR_OK) {
        cli_error("INFO", code, msg, stdout);
        nfs__info_resp__free_unpacked(resp, NULL);
        return -1;
    }
    print_file_summary(resp->info, true);
    print_acl_section("Readers", resp->readers, resp->n_readers);
    print_acl_section("Writers", resp->writers, resp->n_writers);
    nfs__info_resp__free_unpacked(resp, NULL);
    return 0;
}

static int handle_create(CliContext *ctx, const char *filename) {
    if (ensure_logged_in(ctx, "CREATE") != 0) return -1;
    const char *reason = NULL;
    if (!filename_valid(filename, true, &reason)) {
        fprintf(stderr, "CREATE rejected: %s\n", reason ? reason : "invalid filename");
        return -1;
    }
    Nfs__CreateReq req = NFS__CREATE_REQ__INIT;
    req.filename = (char *)filename;
    NfsFrameHeader hdr;
    uint8_t *payload = NULL;
    if (ns_request(ctx->session, OP_CREATE, &req.base, &hdr, &payload) != 0) {
        int err = errno;
        report_ns_error("CREATE", "request", err);
        return -1;
    }
    Nfs__CreateResp *resp = nfs__create_resp__unpack(NULL, hdr.payload_len, payload);
    free(payload);
    if (!resp) {
        fprintf(stderr, "Failed to decode create response\n");
        return -1;
    }
    const char *msg = NULL;
    uint32_t code = status_code(resp->status, &msg);
    if (code == ERR_OK) {
        printf("Created file '%s' (id=%" PRIu64 ").\n", filename, resp->file_id);
    } else {
        cli_error("CREATE", code, msg, stdout);
    }
    nfs__create_resp__free_unpacked(resp, NULL);
    return code == ERR_OK ? 0 : -1;
}

static int handle_delete(CliContext *ctx, const char *filename) {
    if (ensure_logged_in(ctx, "DELETE") != 0) return -1;
    Nfs__DeleteReq req = NFS__DELETE_REQ__INIT;
    req.filename = (char *)filename;
    NfsFrameHeader hdr;
    uint8_t *payload = NULL;
    if (ns_request(ctx->session, OP_DELETE, &req.base, &hdr, &payload) != 0) {
        int err = errno;
        report_ns_error("DELETE", "request", err);
        return -1;
    }
    Nfs__DeleteResp *resp = nfs__delete_resp__unpack(NULL, hdr.payload_len, payload);
    free(payload);
    if (!resp) {
        fprintf(stderr, "Failed to decode delete response\n");
        return -1;
    }
    const char *msg = NULL;
    uint32_t code = status_code(resp->status, &msg);
    print_status_result("DELETE", resp->status);
    nfs__delete_resp__free_unpacked(resp, NULL);
    return code == ERR_OK ? 0 : -1;
}

static int handle_access(CliContext *ctx, bool add, bool write, const char *filename, const char *user) {
    if (ensure_logged_in(ctx, add ? "ADDACCESS" : "REMACCESS") != 0) return -1;
    NfsFrameHeader hdr;
    uint8_t *payload = NULL;
    if (add) {
        Nfs__AddAccessReq req = NFS__ADD_ACCESS_REQ__INIT;
        req.filename = (char *)filename;
        req.target_user = (char *)user;
        req.mode = write ? NFS__ACCESS_MODE__WRITE : NFS__ACCESS_MODE__READ;
        if (ns_request(ctx->session, OP_ADD_ACCESS, &req.base, &hdr, &payload) != 0) {
            int err = errno;
            report_ns_error("ADDACCESS", "request", err);
            return -1;
        }
    } else {
        Nfs__RemAccessReq req = NFS__REM_ACCESS_REQ__INIT;
        req.filename = (char *)filename;
        req.target_user = (char *)user;
        if (ns_request(ctx->session, OP_REM_ACCESS, &req.base, &hdr, &payload) != 0) {
            int err = errno;
            report_ns_error("REMACCESS", "request", err);
            return -1;
        }
    }
    Nfs__MutateAccessResp *resp = nfs__mutate_access_resp__unpack(NULL, hdr.payload_len, payload);
    free(payload);
    if (!resp) {
        fprintf(stderr, "Failed to decode access response\n");
        return -1;
    }
    const char *msg = NULL;
    uint32_t code = status_code(resp->status, &msg);
    if (code == ERR_OK) {
        if (add) {
            if (write) {
                printf("Granted WRITE access (includes READ) to %s\n", user);
            } else {
                printf("Granted READ access to %s\n", user);
            }
        } else {
            printf("Revoked all access (read & write) from %s\n", user);
        }
    } else {
        cli_error("ACCESS", code, msg, stdout);
    }
    nfs__mutate_access_resp__free_unpacked(resp, NULL);
    return code == ERR_OK ? 0 : -1;
}

static int handle_exec(CliContext *ctx, const char *filename) {
    if (ensure_logged_in(ctx, "EXEC") != 0) return -1;
    Nfs__ExecReq req = NFS__EXEC_REQ__INIT;
    req.filename = (char *)filename;
    NfsFrameHeader hdr;
    uint8_t *payload = NULL;
    if (ns_request(ctx->session, OP_EXECUTE, &req.base, &hdr, &payload) != 0) {
        int err = errno;
        report_ns_error("EXEC", "request", err);
        return -1;
    }
    Nfs__ExecResp *resp = nfs__exec_resp__unpack(NULL, hdr.payload_len, payload);
    free(payload);
    if (!resp) {
        fprintf(stderr, "Failed to decode exec response\n");
        return -1;
    }
    const char *msg = NULL;
    uint32_t code = status_code(resp->status, &msg);
    if (code != ERR_OK) {
        cli_error("EXEC", code, msg, stdout);
        nfs__exec_resp__free_unpacked(resp, NULL);
        return -1;
    }
    if (resp->stdout.len > 0) {
        fwrite(resp->stdout.data, 1, resp->stdout.len, stdout);
        if (resp->stdout.data[resp->stdout.len - 1] != '\n') {
            fputc('\n', stdout);
        }
    }
    if (resp->stderr.len > 0) {
        fwrite(resp->stderr.data, 1, resp->stderr.len, stderr);
        if (resp->stderr.data[resp->stderr.len - 1] != '\n') {
            fputc('\n', stderr);
        }
    }
    printf("Exit code: %d\n", resp->exit_code);
    nfs__exec_resp__free_unpacked(resp, NULL);
    return 0;
}

static Nfs__TicketResp *request_ticket(CliContext *ctx, uint16_t opcode, ProtobufCMessage *msg) {
    NfsFrameHeader hdr;
    uint8_t *payload = NULL;
    if (ns_request(ctx->session, opcode, msg, &hdr, &payload) != 0) {
        int err = errno;
        report_ns_error("Ticket request", "request", err);
        return NULL;
    }
    Nfs__TicketResp *resp = nfs__ticket_resp__unpack(NULL, hdr.payload_len, payload);
    free(payload);
    if (!resp) {
        fprintf(stderr, "Failed to decode ticket response\n");
        return NULL;
    }
    const char *msg_text = NULL;
    uint32_t code = status_code(resp->status, &msg_text);
    if (code != ERR_OK) {
        cli_error("Ticket request", code, msg_text, stdout);
        nfs__ticket_resp__free_unpacked(resp, NULL);
        return NULL;
    }
    if (!resp->ticket) {
        printf("Ticket missing in response\n");
        nfs__ticket_resp__free_unpacked(resp, NULL);
        return NULL;
    }
    return resp;
}

static int handle_read(CliContext *ctx, const char *filename) {
    if (ensure_logged_in(ctx, "READ") != 0) return -1;
    Nfs__ReadTicketReq req = NFS__READ_TICKET_REQ__INIT;
    req.filename = (char *)filename;
    Nfs__TicketResp *resp = request_ticket(ctx, OP_READ_TICKET, &req.base);
    if (!resp) return -1;
    int rc = ss_do_read(resp->ticket, ctx->logger, filename);
    nfs__ticket_resp__free_unpacked(resp, NULL);
    return rc;
}

static int handle_stream(CliContext *ctx, const char *filename) {
    if (ensure_logged_in(ctx, "STREAM") != 0) return -1;
    Nfs__StreamTicketReq req = NFS__STREAM_TICKET_REQ__INIT;
    req.filename = (char *)filename;
    Nfs__TicketResp *resp = request_ticket(ctx, OP_STREAM_TICKET, &req.base);
    if (!resp) return -1;
    int rc = ss_do_stream(resp->ticket, ctx->logger, filename);
    nfs__ticket_resp__free_unpacked(resp, NULL);
    return rc;
}

static int handle_write(CliContext *ctx, const char *filename, uint32_t sentence_no) {
    if (ensure_logged_in(ctx, "WRITE") != 0) return -1;
    Nfs__WriteTicketReq req = NFS__WRITE_TICKET_REQ__INIT;
    req.filename = (char *)filename;
    req.sentence_number = sentence_no;
    Nfs__TicketResp *resp = request_ticket(ctx, OP_WRITE_TICKET, &req.base);
    if (!resp) return -1;
    int rc = ss_do_write(resp->ticket, ctx->logger, filename, sentence_no);
    nfs__ticket_resp__free_unpacked(resp, NULL);
    return rc;
}

static int handle_undo(CliContext *ctx, const char *filename) {
    if (ensure_logged_in(ctx, "UNDO") != 0) return -1;
    Nfs__UndoTicketReq req = NFS__UNDO_TICKET_REQ__INIT;
    req.filename = (char *)filename;
    Nfs__TicketResp *resp = request_ticket(ctx, OP_UNDO_TICKET, &req.base);
    if (!resp) return -1;
    int rc = ss_do_undo(resp->ticket, ctx->logger, filename);
    nfs__ticket_resp__free_unpacked(resp, NULL);
    return rc;
}

static int handle_checkpoint_create(CliContext *ctx, const char *filename, const char *tag) {
    if (ensure_logged_in(ctx, "CHECKPOINT") != 0) return -1;
    Nfs__CheckpointTicketReq req = NFS__CHECKPOINT_TICKET_REQ__INIT;
    req.filename = (char *)filename;
    req.tag = (char *)tag;
    Nfs__TicketResp *resp = request_ticket(ctx, OP_CHECKPOINT_TICKET, &req.base);
    if (!resp) return -1;
    int rc = ss_checkpoint_create(resp->ticket, ctx->logger, filename, tag);
    nfs__ticket_resp__free_unpacked(resp, NULL);
    return rc;
}

static int handle_checkpoint_view(CliContext *ctx, const char *filename, const char *tag) {
    if (ensure_logged_in(ctx, "VIEWCHECKPOINT") != 0) return -1;
    Nfs__CheckpointTicketReq req = NFS__CHECKPOINT_TICKET_REQ__INIT;
    req.filename = (char *)filename;
    req.tag = (char *)tag;
    Nfs__TicketResp *resp = request_ticket(ctx, OP_VIEWCHECKPOINT_TICKET, &req.base);
    if (!resp) return -1;
    int rc = ss_checkpoint_view(resp->ticket, ctx->logger, filename, tag);
    nfs__ticket_resp__free_unpacked(resp, NULL);
    return rc;
}

static int handle_checkpoint_revert(CliContext *ctx, const char *filename, const char *tag) {
    if (ensure_logged_in(ctx, "REVERT") != 0) return -1;
    Nfs__CheckpointTicketReq req = NFS__CHECKPOINT_TICKET_REQ__INIT;
    req.filename = (char *)filename;
    req.tag = (char *)tag;
    Nfs__TicketResp *resp = request_ticket(ctx, OP_REVERT_TICKET, &req.base);
    if (!resp) return -1;
    int rc = ss_checkpoint_revert(resp->ticket, ctx->logger, filename, tag);
    nfs__ticket_resp__free_unpacked(resp, NULL);
    return rc;
}

static int handle_checkpoint_list(CliContext *ctx, const char *filename) {
    if (ensure_logged_in(ctx, "LISTCHECKPOINTS") != 0) return -1;
    Nfs__ListCheckpointsTicketReq req = NFS__LIST_CHECKPOINTS_TICKET_REQ__INIT;
    req.filename = (char *)filename;
    Nfs__TicketResp *resp = request_ticket(ctx, OP_LISTCHECKPOINTS_TICKET, &req.base);
    if (!resp) return -1;
    int rc = ss_checkpoint_list(resp->ticket, ctx->logger, filename);
    nfs__ticket_resp__free_unpacked(resp, NULL);
    return rc;
}

static void print_help(void) {
    printf("Commands:\n");
    printf("  REGISTER <username>\n");
    printf("  LOGIN <username>\n");
    printf("  VIEW [-a|-al|-l]\n");
    printf("  READ <filename>\n");
    printf("  CREATE <filename>\n");
    printf("  WRITE <filename> <sentence_no>\n");
    printf("  UNDO <filename>\n");
    printf("  INFO <filename>\n");
    printf("  DELETE <filename>\n");
    printf("  STREAM <filename>\n");
    printf("  LIST\n");
    printf("  ADDACCESS -R/-W <filename> <user>\n");
    printf("  REMACCESS <filename> <user>\n");
    printf("  EXEC <filename>\n");
    printf("  CHECKPOINT <filename> <tag>\n");
    printf("  VIEWCHECKPOINT <filename> <tag>\n");
    printf("  REVERT <filename> <tag>\n");
    printf("  LISTCHECKPOINTS <filename>\n");
    printf("  HELP\n");
    printf("  EXIT | QUIT\n");
}

int run_cli(ClientSession *session) {
    if (!session) return -1;
    CliContext ctx = {.session = session, .logger = session->logger};
    char line[2048];
    while (true) {
        printf("> ");
        fflush(stdout);
        if (!fgets(line, sizeof(line), stdin)) {
            break;
        }
        trim_newline(line);
        if (strlen(line) == 0) {
            continue;
        }
        char *argv[8];
        size_t argc = split_args(line, argv, 8);
        if (argc == 0) continue;
        char *cmd = argv[0];
        if (strcasecmp(cmd, "quit") == 0 || strcasecmp(cmd, "exit") == 0) {
            break;
        } else if (strcasecmp(cmd, "help") == 0) {
            print_help();
        } else if (strcasecmp(cmd, "register") == 0) {
            if (argc < 2) {
                printf("Usage: REGISTER <username>\n");
            } else {
                handle_register(&ctx, argv[1]);
            }
        } else if (strcasecmp(cmd, "login") == 0) {
            if (argc < 2) {
                printf("Usage: LOGIN <username>\n");
            } else {
                handle_login(&ctx, argv[1]);
            }
        } else if (strcasecmp(cmd, "view") == 0) {
            bool view_all = false, long_fmt = false;
            for (size_t i = 1; i < argc; ++i) {
                if (strcmp(argv[i], "-a") == 0) view_all = true;
                if (strcmp(argv[i], "-l") == 0) long_fmt = true;
                if (strcmp(argv[i], "-al") == 0 || strcmp(argv[i], "-la") == 0) {
                    view_all = true;
                    long_fmt = true;
                }
            }
            handle_view(&ctx, view_all, long_fmt);
        } else if (strcasecmp(cmd, "list") == 0) {
            handle_list_users(&ctx);
        } else if (strcasecmp(cmd, "info") == 0) {
            if (argc < 2) {
                printf("Usage: INFO <filename>\n");
            } else {
                handle_info(&ctx, argv[1]);
            }
        } else if (strcasecmp(cmd, "create") == 0) {
            if (argc < 2) {
                printf("Usage: CREATE <filename>\n");
            } else {
                handle_create(&ctx, argv[1]);
            }
        } else if (strcasecmp(cmd, "delete") == 0) {
            if (argc < 2) {
                printf("Usage: DELETE <filename>\n");
            } else {
                handle_delete(&ctx, argv[1]);
            }
        } else if (strcasecmp(cmd, "addaccess") == 0) {
            if (argc < 4 || (strcmp(argv[1], "-R") != 0 && strcmp(argv[1], "-W") != 0)) {
                printf("Usage: ADDACCESS -R|-W <filename> <username>\n");
            } else {
                handle_access(&ctx, true, strcmp(argv[1], "-W") == 0, argv[2], argv[3]);
            }
        } else if (strcasecmp(cmd, "remaccess") == 0) {
            if (argc < 3) {
                printf("Usage: REMACCESS <filename> <username>\n");
            } else {
                handle_access(&ctx, false, false, argv[1], argv[2]);
            }
        } else if (strcasecmp(cmd, "read") == 0) {
            if (argc < 2) {
                printf("Usage: READ <filename>\n");
            } else {
                handle_read(&ctx, argv[1]);
            }
        } else if (strcasecmp(cmd, "stream") == 0) {
            if (argc < 2) {
                printf("Usage: STREAM <filename>\n");
            } else {
                handle_stream(&ctx, argv[1]);
            }
        } else if (strcasecmp(cmd, "write") == 0) {
            if (argc < 3) {
                printf("Usage: WRITE <filename> <sentence_no>\n");
            } else {
                uint32_t sentence_no = (uint32_t)strtoul(argv[2], NULL, 10);
                handle_write(&ctx, argv[1], sentence_no);
            }
        } else if (strcasecmp(cmd, "undo") == 0) {
            if (argc < 2) {
                printf("Usage: UNDO <filename>\n");
            } else {
                handle_undo(&ctx, argv[1]);
            }
        } else if (strcasecmp(cmd, "exec") == 0) {
            if (argc < 2) {
                printf("Usage: EXEC <filename>\n");
            } else {
                handle_exec(&ctx, argv[1]);
            }
        } else if (strcasecmp(cmd, "checkpoint") == 0) {
            if (argc < 3) {
                printf("Usage: CHECKPOINT <filename> <tag>\n");
            } else {
                handle_checkpoint_create(&ctx, argv[1], argv[2]);
            }
        } else if (strcasecmp(cmd, "viewcheckpoint") == 0) {
            if (argc < 3) {
                printf("Usage: VIEWCHECKPOINT <filename> <tag>\n");
            } else {
                handle_checkpoint_view(&ctx, argv[1], argv[2]);
            }
        } else if (strcasecmp(cmd, "revert") == 0) {
            if (argc < 3) {
                printf("Usage: REVERT <filename> <tag>\n");
            } else {
                handle_checkpoint_revert(&ctx, argv[1], argv[2]);
            }
        } else if (strcasecmp(cmd, "listcheckpoints") == 0) {
            if (argc < 2) {
                printf("Usage: LISTCHECKPOINTS <filename>\n");
            } else {
                handle_checkpoint_list(&ctx, argv[1]);
            }
        } else {
            printf("Unknown command. Type HELP for options.\n");
        }
    }
    return 0;
}
