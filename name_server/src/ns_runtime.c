#include "ns_runtime.h"

#include <inttypes.h>

#include "ns_transport.h"
#include "ns_cache.h"
#include "ns_summary.h"
#include "nfs.pb-c.h"

#include <arpa/inet.h>
#include <ctype.h>
#include <errno.h>
#include <fcntl.h>
#include <stdatomic.h>
#include <netinet/in.h>
#include <poll.h>
#include <signal.h>
#include <stdarg.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/random.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <string.h>
#include <unistd.h>

#if __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
#define TO_LE16(v) (v)
#define TO_LE32(v) (v)
#define FROM_LE16(v) (v)
#define FROM_LE32(v) (v)
#else
#define TO_LE16(v) __builtin_bswap16(v)
#define TO_LE32(v) __builtin_bswap32(v)
#define FROM_LE16(v) __builtin_bswap16(v)
#define FROM_LE32(v) __builtin_bswap32(v)
#endif

#define NS_MAX_EVENTS 32
#define NS_CLIENT_WORKERS 6
#define NS_SS_WORKERS 2

#define NS_SESSION_TIMEOUT_SECONDS (30 * 60)
#define NS_INFO_CACHE_CAPACITY 128

#ifndef NS_HEARTBEAT_INTERVAL_DEFAULT
#define NS_HEARTBEAT_INTERVAL_DEFAULT 5
#endif

#ifndef NS_HEARTBEAT_MISSES_DEFAULT
#define NS_HEARTBEAT_MISSES_DEFAULT 3
#endif

#ifndef NS_VERBOSE_DEBUG_DEFAULT
#define NS_VERBOSE_DEBUG_DEFAULT 0
#endif

#define NS_VERBOSE_DUMP_LIMIT 1024

#define NS_OPCODE_REGISTER 0x0001
#define NS_OPCODE_LOGIN 0x0002
#define NS_OPCODE_DISCONNECT 0x0004
#define NS_OPCODE_VIEW 0x0005
#define NS_OPCODE_INFO 0x0006
#define NS_OPCODE_LIST_USERS 0x0007
#define NS_OPCODE_ADD_ACCESS 0x0008
#define NS_OPCODE_REM_ACCESS 0x0009
#define NS_OPCODE_CREATE 0x000A
#define NS_OPCODE_DELETE 0x000B
#define NS_OPCODE_EXECUTE 0x000C
#define NS_OPCODE_READ_TICKET 0x0021
#define NS_OPCODE_WRITE_TICKET 0x0022
#define NS_OPCODE_STREAM_TICKET 0x0023
#define NS_OPCODE_UNDO_TICKET 0x0024
#define NS_OPCODE_CHECKPOINT_TICKET 0x0040
#define NS_OPCODE_VIEWCHECKPOINT_TICKET 0x0041
#define NS_OPCODE_REVERT_TICKET 0x0042
#define NS_OPCODE_LISTCHECKPOINTS_TICKET 0x0043
#define NS_OPCODE_SS_REGISTER 0x0101
#define NS_OPCODE_SS_HEARTBEAT 0x0102
#define NS_OPCODE_SS_CREATE 0x0110
#define NS_OPCODE_SS_DELETE 0x0111
#define NS_OPCODE_SS_LIST_FILES 0x0112
#define NS_OPCODE_SS_FETCH_FILE 0x0113
#define NS_OPCODE_SS_FILE_UPDATE_NOTIFY 0x0114
#define NS_OPCODE_SS_FILE_METADATA_REQUEST 0x0115
#define NS_OPCODE_SS_FILE_METADATA_RESP 0x0116

#define NS_ERR_OK 0
#define NS_ERR_BAD_REQUEST 1001
#define NS_ERR_VERSION_UNSUPPORTED 1002
#define NS_ERR_UNAUTHORIZED 1101
#define NS_ERR_SESSION_EXPIRED 1102
#define NS_ERR_FORBIDDEN 1103
#define NS_ERR_ALREADY_LOGGED_IN 1104
#define NS_ERR_NOT_FOUND 1204
#define NS_ERR_NAME_EXISTS 1205
#define NS_ERR_FILE_LOCKED 1210
#define NS_ERR_CONFLICT 1211
#define NS_ERR_SS_UNAVAILABLE 1301
#define NS_ERR_STREAM_INTERRUPTED 1302
#define NS_ERR_EXECUTION_FAILED 1401
#define NS_ERR_INTERNAL 1500
#define NS_ERR_NOT_IMPLEMENTED 1900

#define NS_STATUS_UNKNOWN UINT32_MAX

#define NS_RUNTIME_FROM_CONN(conn) ((conn)->worker->runtime)

typedef enum {
    NS_CONN_CLIENT = 1,
    NS_CONN_SS = 2,
} NsConnType;

typedef enum {
    NS_WORK_CMD_ADD_CONN = 1,
    NS_WORK_CMD_SHUTDOWN = 2,
    NS_WORK_CMD_SEND_BYTES = 3,
} NsWorkCmd;

struct NsRuntime;

typedef struct NsSendBuffer {
    uint8_t *data;
    size_t len;
    size_t sent;
    struct NsSendBuffer *next;
} NsSendBuffer;

typedef struct NsClientSession {
    bool logged_in;
    uint64_t user_id;
    char username[NS_MAX_USERNAME + 1];
    uint64_t login_expires;
    uint64_t login_time;
} NsClientSession;

typedef struct NsConn {
    int fd;
    NsConnType type;
    struct NsWorker *worker;
    bool closing;
    NsFrameReader reader;
    struct NsConn *prev;
    struct NsConn *next;
    NsSendBuffer *send_head;
    NsSendBuffer *send_tail;
    union {
        NsClientSession client;
        struct {
            bool registered;
            uint64_t server_id;
        } ss;
    } u;
    char peer_addr[INET_ADDRSTRLEN];
    uint16_t peer_port;
} NsConn;

typedef struct NsWorkItem {
    NsWorkCmd cmd;
    NsConn *conn;
    struct NsWorkItem *next;
    uint8_t *send_buf;
    size_t send_len;
} NsWorkItem;

typedef struct NsWorker {
    struct NsRuntime *runtime;
    int epoll_fd;
    int event_fd;
    pthread_t thread;
    pthread_mutex_t queue_mu;
    NsWorkItem *queue_head;
    NsWorkItem *queue_tail;
    bool should_stop;
    atomic_size_t conn_count;
    NsConn *conn_head;
    NsConn *conn_tail;
    int id;
    NsConnType type;
} NsWorker;

typedef struct NsWorkerPool {
    NsWorker *workers;
    size_t worker_count;
    size_t next_index;
    size_t threshold;
    pthread_mutex_t lb_mu;
} NsWorkerPool;

typedef struct {
    char **items;
    size_t count;
    size_t cap;
} NsStringArray;

typedef struct NsServerConnInfo {
    uint64_t server_id;
    NsConn *conn;
    uint64_t last_heartbeat;
    uint64_t free_bytes;
    uint64_t files;
    uint64_t busy;
    char client_addr[NS_MAX_ADDR];
    uint32_t client_port;
    char control_addr[NS_MAX_ADDR];
    uint32_t control_port;
    bool healthy;
    struct NsServerConnInfo *next;
} NsServerConnInfo;

typedef struct NsFileLocation {
    uint64_t file_id;
    uint64_t server_id;
} NsFileLocation;

typedef struct NsActiveUser {
    uint64_t user_id;
    NsConn *conn;
} NsActiveUser;

typedef struct NsRpcResult {
    pthread_mutex_t mu;
    pthread_cond_t cv;
    bool done;
    uint32_t error_code;
    char message[256];
    uint64_t target_file_id;
} NsRpcResult;

typedef struct NsPendingRequest {
    uint8_t corr_id[16];
    uint16_t opcode;
    uint64_t server_id;
    NsRpcResult *result;
    struct NsPendingRequest *next;
} NsPendingRequest;

typedef struct NsExecContext {
    uint8_t server_corr_id[16];
    uint8_t client_corr_id[16];
    NsConn *client_conn;
    uint64_t file_id;
    uint64_t server_id;
    uint8_t *data;
    size_t len;
    size_t cap;
    struct NsExecContext *next;
} NsExecContext;

static void ns_exec_ctx_free(NsExecContext *ctx);
static void ns_send_exec_error(NsExecContext *ctx, const NsFrameHeader *hdr, const char *message);

typedef struct {
    uint64_t file_id;
    uint64_t server_id;
    uint64_t version;
    char server_addr[NS_MAX_ADDR];
    uint32_t server_port;
} NsFilePlacement;

typedef struct NsTicketRecord {
    char corr_hex[37];
    uint64_t file_id;
    uint64_t user_id;
    uint64_t server_id;
    uint64_t expires_unix;
    char operation[32];
    struct NsTicketRecord *next;
} NsTicketRecord;

typedef struct NsPlacementSeed {
    uint64_t file_id;
    uint64_t server_id;
} NsPlacementSeed;

static void ns_generate_corr_id(uint8_t out[16]);
static int ns_conn_send_message(NsConn *conn, const uint8_t corr_id[16], uint16_t opcode,
                                uint16_t flags, ProtobufCMessage *message,
                                const Nfs__Status *status_hint, uint64_t file_id_hint,
                                uint64_t server_id_hint);
static int ns_handle_client_frame(NsConn *conn, const NsFrameHeader *hdr, const uint8_t *payload);
static int ns_handle_ss_frame(NsConn *conn, const NsFrameHeader *hdr, const uint8_t *payload);
static int ns_send_client_response(NsConn *conn, const NsFrameHeader *req_hdr, uint16_t opcode,
                                   ProtobufCMessage *message, const Nfs__Status *status);
static int ns_send_client_response_ex(NsConn *conn, const NsFrameHeader *req_hdr, uint16_t opcode,
                                      ProtobufCMessage *message, const Nfs__Status *status,
                                      uint64_t file_id_hint, uint64_t server_id_hint);
static uint32_t ns_prepare_ticket(NsRuntime *runtime, const char *filename, uint64_t user_id,
                                  bool need_write, NsFilePlacement *placement,
                                  char *msg, size_t msg_len);
static NsServerConnInfo *ns_runtime_get_server_conn(NsRuntime *runtime, uint64_t server_id);
static uint32_t ns_request_file_metadata(NsRuntime *runtime, const NsFrameHeader *hdr, uint64_t file_id,
                                         char *msg, size_t msg_len);
static void ns_worker_queue_push(NsWorker *worker, NsWorkItem *item);
static void *ns_maintenance_main(void *arg);
static bool ns_server_conn_available_locked(NsRuntime *runtime, NsServerConnInfo *node, uint64_t now);
static NsServerConnInfo *ns_runtime_find_server(NsRuntime *runtime, uint64_t server_id);
static void ns_runtime_add_server_conn(NsRuntime *runtime, uint64_t server_id, NsConn *conn,
                                       const char *client_addr, uint32_t client_port,
                                       const char *control_addr, uint32_t control_port);
static bool ns_runtime_get_file_server_id(NsRuntime *runtime, uint64_t file_id, uint64_t *server_id_out);
static void ns_runtime_set_file_location(NsRuntime *runtime, uint64_t file_id, uint64_t server_id);
static void ns_runtime_clear_file_location(NsRuntime *runtime, uint64_t file_id);
static void ns_runtime_clear_server_locations_locked(NsRuntime *runtime, uint64_t server_id);
static void ns_runtime_destroy_tables(NsRuntime *runtime);
static void ns_runtime_free_struct(NsRuntime *runtime);
static void ns_runtime_clear_active_user(NsRuntime *runtime, uint64_t user_id, NsConn *conn);
static const char *ns_opcode_name(uint16_t opcode);
static void ns_runtime_seed_file_locations(NsRuntime *runtime);

struct NsRuntime {
    NsConfig *config;
    NsLogger *logger;
    NsState *state;
    NsPersistCtx *persist;
    pthread_rwlock_t state_lock;
    int client_listen_fd;
    int ss_listen_fd;
    pthread_t acceptor_thread;
    bool acceptor_running;
    pthread_t maintenance_thread;
    bool maintenance_running;
    bool shutting_down;
    bool verbose_debug;
    NsWorkerPool client_pool;
    NsWorkerPool ss_pool;
    pthread_mutex_t servers_mu;
    NsServerConnInfo *servers;
    NsHashTable server_index;
    NsHashTable file_locations;
    NsHashTable active_users;
    pthread_mutex_t active_users_mu;
    uint64_t next_server_id;
    NsInfoCache info_cache;
    pthread_mutex_t pending_mu;
    NsPendingRequest *pending_head;
    pthread_mutex_t exec_mu;
    NsExecContext *exec_head;
    uint32_t heartbeat_interval;
    uint32_t heartbeat_timeout;
    pthread_mutex_t tickets_mu;
    NsTicketRecord *tickets_head;
};

static void ns_status_ok(Nfs__Status *status) {
    nfs__status__init(status);
    status->error_code = NS_ERR_OK;
    status->error_message = NULL;
}

static void ns_status_set(Nfs__Status *status, char *buf, size_t buf_len,
                          uint32_t code, const char *fmt, ...) {
    nfs__status__init(status);
    status->error_code = code;
    if (!fmt || !buf || buf_len == 0) {
        status->error_message = NULL;
        return;
    }
    va_list args;
    va_start(args, fmt);
    vsnprintf(buf, buf_len, fmt, args);
    va_end(args);
    status->error_message = buf;
}

static uint64_t ns_parse_server_label(const char *label) {
    if (!label) {
        return 0;
    }
    const char *p = label;
    if ((p[0] == 's' || p[0] == 'S') && (p[1] == 's' || p[1] == 'S') && p[2] == ':') {
        p += 3;
    }
    char *end = NULL;
    unsigned long long value = strtoull(p, &end, 10);
    if (end == p) {
        return 0;
    }
    return (uint64_t)value;
}

static void ns_runtime_seed_file_locations(NsRuntime *runtime) {
    if (!runtime || !runtime->state) {
        return;
    }
    pthread_rwlock_rdlock(&runtime->state_lock);
    size_t total = runtime->state->files.len;
    if (total == 0) {
        pthread_rwlock_unlock(&runtime->state_lock);
        return;
    }
    NsPlacementSeed *seeds = calloc(total, sizeof(NsPlacementSeed));
    if (!seeds) {
        pthread_rwlock_unlock(&runtime->state_lock);
        return;
    }
    size_t count = 0;
    for (size_t i = 0; i < runtime->state->files.len; ++i) {
        NsFile *file = runtime->state->files.items[i];
        if (!file || file->summary.n_placements == 0 || !file->summary.placements) {
            continue;
        }
        uint64_t server_id = ns_parse_server_label(file->summary.placements[0]);
        if (server_id == 0) {
            continue;
        }
        seeds[count].file_id = file->file_id;
        seeds[count].server_id = server_id;
        count++;
    }
    pthread_rwlock_unlock(&runtime->state_lock);
    for (size_t i = 0; i < count; ++i) {
        ns_runtime_set_file_location(runtime, seeds[i].file_id, seeds[i].server_id);
    }
    free(seeds);
}

static uint32_t ns_client_check_session(NsConn *conn, char *msg, size_t msg_len) {
    if (!conn->u.client.logged_in) {
        if (msg && msg_len) {
            snprintf(msg, msg_len, "Login required");
        }
        return NS_ERR_UNAUTHORIZED;
    }
    uint64_t now = ns_now_seconds();
    if (conn->u.client.login_expires && now > conn->u.client.login_expires) {
        conn->u.client.logged_in = false;
        NsRuntime *rt = conn->worker ? conn->worker->runtime : NULL;
        if (rt) {
            ns_runtime_clear_active_user(rt, conn->u.client.user_id, conn);
        }
        if (msg && msg_len) {
            snprintf(msg, msg_len, "Session expired");
        }
        return NS_ERR_SESSION_EXPIRED;
    }
    return NS_ERR_OK;
}

static bool ns_validate_username(const char *username) {
    if (!username) {
        return false;
    }
    size_t len = strlen(username);
    return len > 0 && len <= NS_MAX_USERNAME;
}

static bool ns_validate_filename(const char *filename) {
    if (!filename) {
        return false;
    }
    size_t len = strlen(filename);
    return len > 0 && len <= NS_MAX_FILENAME;
}

static bool ns_validate_tag(const char *tag) {
    if (!tag) {
        return false;
    }
    size_t len = strlen(tag);
    if (len == 0 || len > 64) {
        return false;
    }
    for (size_t i = 0; i < len; ++i) {
        unsigned char ch = (unsigned char)tag[i];
        if (!isalnum(ch) && ch != '-' && ch != '_' && ch != '.') {
            return false;
        }
    }
    return true;
}

static char *ns_runtime_strdup(const char *src) {
    if (!src) {
        char *empty = malloc(1);
        if (empty) {
            empty[0] = '\0';
        }
        return empty;
    }
    size_t len = strlen(src);
    char *copy = malloc(len + 1);
    if (!copy) {
        return NULL;
    }
    memcpy(copy, src, len + 1);
    return copy;
}

static void ns_string_array_free(NsStringArray *arr) {
    if (!arr) {
        return;
    }
    if (arr->items) {
        for (size_t i = 0; i < arr->count; ++i) {
            free(arr->items[i]);
        }
    }
    free(arr->items);
    arr->items = NULL;
    arr->count = arr->cap = 0;
}

static bool ns_string_array_push(NsStringArray *arr, const char *value) {
    if (!arr) {
        return false;
    }
    char *copy = ns_runtime_strdup(value ? value : "");
    if (!copy) {
        return false;
    }
    if (arr->count == arr->cap) {
        size_t new_cap = arr->cap ? arr->cap * 2 : 8;
        char **items = realloc(arr->items, new_cap * sizeof(char *));
        if (!items) {
            free(copy);
            return false;
        }
        arr->items = items;
        arr->cap = new_cap;
    }
    arr->items[arr->count++] = copy;
    return true;
}

static void ns_corr_to_string(const uint8_t corr_id[16], char out[37]) {
    static const char hex[] = "0123456789abcdef";
    int pos = 0;
    for (int i = 0; i < 16; ++i) {
        if (i == 4 || i == 6 || i == 8 || i == 10) {
            out[pos++] = '-';
        }
        out[pos++] = hex[(corr_id[i] >> 4) & 0xF];
        out[pos++] = hex[corr_id[i] & 0xF];
    }
    out[pos] = '\0';
}

static void ns_runtime_log_frame(NsRuntime *runtime, NsConn *conn, const uint8_t corr_id[16],
                                 uint16_t opcode, uint16_t flags, const char *direction,
                                 uint32_t status_code, uint64_t file_id_hint,
                                 uint64_t server_id_hint) {
    if (!runtime || !runtime->logger) {
        return;
    }
    if (!runtime->verbose_debug) {
        return;
    }
    char corr_buf[37];
    const uint8_t zero_corr[16] = {0};
    ns_corr_to_string(corr_id ? corr_id : zero_corr, corr_buf);
    uint64_t user_id = 0;
    if (conn && conn->type == NS_CONN_CLIENT && conn->u.client.logged_in) {
        user_id = conn->u.client.user_id;
    }
    const char *peer_addr = (conn && conn->peer_addr[0]) ? conn->peer_addr : "unknown";
    uint16_t peer_port = conn ? conn->peer_port : 0;
    const char *local_addr = "0.0.0.0";
    uint16_t local_port = 0;
    if (runtime && runtime->config) {
        if (conn && conn->type == NS_CONN_CLIENT) {
            local_port = runtime->config->client_port;
        } else if (conn && conn->type == NS_CONN_SS) {
            local_port = runtime->config->ss_port;
        }
    }
    bool inbound = (direction && strcmp(direction, "RX") == 0);
    const char *src_addr = inbound ? peer_addr : local_addr;
    uint16_t src_port = inbound ? peer_port : local_port;
    const char *dst_addr = inbound ? local_addr : peer_addr;
    uint16_t dst_port = inbound ? local_port : peer_port;
    int64_t status_field = (status_code == NS_STATUS_UNKNOWN) ? -1 : (int64_t)status_code;
    unsigned long long log_user_id = (unsigned long long)user_id;
    unsigned long long log_file_id = (unsigned long long)file_id_hint;
    unsigned long long log_server_id = (unsigned long long)server_id_hint;
    long long log_status = (long long)status_field;
    NS_LOG_INFO(runtime->logger,
                "{\"side\":\"NS\",\"direction\":\"%s\",\"opcode\":\"%s\",\"opcode_hex\":\"0x%04x\",\"flags\":%u,\"corr_id\":\"%s\",\"user_id\":%llu,\"file_id\":%llu,\"server_id\":%llu,\"src\":\"%s:%u\",\"dst\":\"%s:%u\",\"status\":%lld}",
                direction ? direction : "?", ns_opcode_name(opcode), opcode, flags, corr_buf,
                log_user_id, log_file_id, log_server_id, src_addr, src_port, dst_addr, dst_port,
                log_status);
}

static void ns_ticket_record_store(NsRuntime *runtime, const uint8_t corr_id[16],
                                   const NsFilePlacement *placement, uint64_t user_id,
                                   const char *operation) {
    if (!runtime || !placement) {
        return;
    }
    NsTicketRecord *rec = calloc(1, sizeof(*rec));
    if (!rec) {
        return;
    }
    ns_corr_to_string(corr_id ? corr_id : (uint8_t[16]){0}, rec->corr_hex);
    rec->file_id = placement->file_id;
    rec->user_id = user_id;
    rec->server_id = placement->server_id;
    rec->expires_unix = ns_now_seconds() + 60;
    snprintf(rec->operation, sizeof(rec->operation), "%s", operation ? operation : "UNKNOWN");
    pthread_mutex_lock(&runtime->tickets_mu);
    rec->next = runtime->tickets_head;
    runtime->tickets_head = rec;
    pthread_mutex_unlock(&runtime->tickets_mu);
}

static void ns_ticket_record_prune(NsRuntime *runtime, uint64_t now) {
    if (!runtime) {
        return;
    }
    pthread_mutex_lock(&runtime->tickets_mu);
    NsTicketRecord **cur = &runtime->tickets_head;
    while (*cur) {
        NsTicketRecord *rec = *cur;
        if (now >= rec->expires_unix) {
            *cur = rec->next;
            free(rec);
        } else {
            cur = &rec->next;
        }
    }
    pthread_mutex_unlock(&runtime->tickets_mu);
}

static const char *ns_opcode_name(uint16_t opcode) {
    switch (opcode) {
    case NS_OPCODE_REGISTER: return "OP_REGISTER";
    case NS_OPCODE_LOGIN: return "OP_LOGIN";
    case NS_OPCODE_DISCONNECT: return "OP_DISCONNECT";
    case NS_OPCODE_VIEW: return "OP_VIEW";
    case NS_OPCODE_INFO: return "OP_INFO";
    case NS_OPCODE_LIST_USERS: return "OP_LIST_USERS";
    case NS_OPCODE_ADD_ACCESS: return "OP_ADD_ACCESS";
    case NS_OPCODE_REM_ACCESS: return "OP_REM_ACCESS";
    case NS_OPCODE_CREATE: return "OP_CREATE";
    case NS_OPCODE_DELETE: return "OP_DELETE";
    case NS_OPCODE_EXECUTE: return "OP_EXECUTE";
    case NS_OPCODE_READ_TICKET: return "OP_READ_TICKET";
    case NS_OPCODE_WRITE_TICKET: return "OP_WRITE_TICKET";
    case NS_OPCODE_STREAM_TICKET: return "OP_STREAM_TICKET";
    case NS_OPCODE_UNDO_TICKET: return "OP_UNDO_TICKET";
    case NS_OPCODE_CHECKPOINT_TICKET: return "OP_CHECKPOINT_TICKET";
    case NS_OPCODE_VIEWCHECKPOINT_TICKET: return "OP_VIEWCHECKPOINT_TICKET";
    case NS_OPCODE_REVERT_TICKET: return "OP_REVERT_TICKET";
    case NS_OPCODE_LISTCHECKPOINTS_TICKET: return "OP_LISTCHECKPOINTS_TICKET";
    case NS_OPCODE_SS_REGISTER: return "OP_SS_REGISTER";
    case NS_OPCODE_SS_HEARTBEAT: return "OP_SS_HEARTBEAT";
    case NS_OPCODE_SS_CREATE: return "OP_SS_CREATE";
    case NS_OPCODE_SS_DELETE: return "OP_SS_DELETE";
    case NS_OPCODE_SS_LIST_FILES: return "OP_SS_LIST_FILES";
    case NS_OPCODE_SS_FETCH_FILE: return "OP_SS_FETCH_FILE";
    case NS_OPCODE_SS_FILE_UPDATE_NOTIFY: return "OP_SS_FILE_UPDATE_NOTIFY";
    case NS_OPCODE_SS_FILE_METADATA_REQUEST: return "OP_SS_FILE_METADATA_REQUEST";
    case NS_OPCODE_SS_FILE_METADATA_RESP: return "OP_SS_FILE_METADATA_RESP";
    default: return "UNKNOWN";
    }
}

static void ns_rpc_result_init(NsRpcResult *res) {
    pthread_mutex_init(&res->mu, NULL);
    pthread_cond_init(&res->cv, NULL);
    res->done = false;
    res->error_code = NS_ERR_INTERNAL;
    res->message[0] = '\0';
    res->target_file_id = 0;
}

static void ns_rpc_result_destroy(NsRpcResult *res) {
    pthread_cond_destroy(&res->cv);
    pthread_mutex_destroy(&res->mu);
}

static uint32_t ns_rpc_result_wait(NsRpcResult *res, uint64_t timeout_ms, char *msg, size_t msg_len) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    ts.tv_sec += timeout_ms / 1000;
    ts.tv_nsec += (timeout_ms % 1000) * 1000000ULL;
    if (ts.tv_nsec >= 1000000000L) {
        ts.tv_sec += 1;
        ts.tv_nsec -= 1000000000L;
    }
    pthread_mutex_lock(&res->mu);
    while (!res->done) {
        if (pthread_cond_timedwait(&res->cv, &res->mu, &ts) == ETIMEDOUT) {
            break;
        }
    }
    bool completed = res->done;
    uint32_t code = completed ? res->error_code : NS_ERR_SS_UNAVAILABLE;
    if (msg && msg_len > 0) {
        snprintf(msg, msg_len, "%s", completed ? res->message : "Timeout waiting for storage server");
    }
    pthread_mutex_unlock(&res->mu);
    return code;
}

static void ns_rpc_result_complete(NsRpcResult *res, uint32_t code, const char *message) {
    pthread_mutex_lock(&res->mu);
    res->done = true;
    res->error_code = code;
    if (message) {
        snprintf(res->message, sizeof(res->message), "%s", message);
    } else {
        res->message[0] = '\0';
    }
    pthread_cond_broadcast(&res->cv);
    pthread_mutex_unlock(&res->mu);
}

static NsPendingRequest *ns_pending_register(NsRuntime *runtime, uint16_t opcode,
                                             NsRpcResult *result, const uint8_t corr_id[16],
                                             uint64_t server_id) {
    NsPendingRequest *pending = calloc(1, sizeof(*pending));
    if (!pending) {
        return NULL;
    }
    memcpy(pending->corr_id, corr_id, 16);
    pending->opcode = opcode;
    pending->server_id = server_id;
    pending->result = result;
    pthread_mutex_lock(&runtime->pending_mu);
    pending->next = runtime->pending_head;
    runtime->pending_head = pending;
    pthread_mutex_unlock(&runtime->pending_mu);
    return pending;
}

static NsPendingRequest *ns_pending_remove_locked(NsRuntime *runtime, const uint8_t corr_id[16]) {
    NsPendingRequest *prev = NULL;
    NsPendingRequest *cur = runtime->pending_head;
    while (cur) {
        if (memcmp(cur->corr_id, corr_id, 16) == 0) {
            if (prev) {
                prev->next = cur->next;
            } else {
                runtime->pending_head = cur->next;
            }
            return cur;
        }
        prev = cur;
        cur = cur->next;
    }
    return NULL;
}

static NsPendingRequest *ns_pending_remove(NsRuntime *runtime, const uint8_t corr_id[16]) {
    pthread_mutex_lock(&runtime->pending_mu);
    NsPendingRequest *node = ns_pending_remove_locked(runtime, corr_id);
    pthread_mutex_unlock(&runtime->pending_mu);
    return node;
}

static int ns_build_frame_bytes(const uint8_t corr_id[16], uint16_t opcode, uint16_t flags,
                                ProtobufCMessage *message, uint8_t **out_buf, size_t *out_len) {
    if (!out_buf || !out_len) {
        return -1;
    }
    size_t payload_len = message ? protobuf_c_message_get_packed_size(message) : 0;
    size_t total_len = NS_FRAME_HEADER_LEN + payload_len;
    uint8_t *buf = malloc(total_len);
    if (!buf) {
        return -1;
    }
    buf[0] = 'N';
    buf[1] = 'F';
    buf[2] = 'S';
    buf[3] = '1';
    buf[4] = 1;
    buf[5] = NS_FRAME_HEADER_LEN;
    uint16_t opcode_le = TO_LE16(opcode);
    uint16_t flags_le = TO_LE16(flags);
    memcpy(buf + 6, &opcode_le, sizeof(opcode_le));
    memcpy(buf + 8, &flags_le, sizeof(flags_le));
    if (corr_id) {
        memcpy(buf + 10, corr_id, 16);
    } else {
        memset(buf + 10, 0, 16);
    }
    uint32_t payload_le = TO_LE32((uint32_t)payload_len);
    memcpy(buf + 26, &payload_le, sizeof(payload_le));
    if (payload_len > 0 && message) {
        protobuf_c_message_pack(message, buf + NS_FRAME_HEADER_LEN);
    }
    *out_buf = buf;
    *out_len = total_len;
    return 0;
}

static int ns_enqueue_send(NsConn *conn, const uint8_t corr_id[16], uint16_t opcode,
                           uint16_t flags, ProtobufCMessage *message,
                           const Nfs__Status *status_hint, uint64_t file_id_hint,
                           uint64_t server_id_hint) {
    if (!conn || !conn->worker) {
        return -1;
    }
    uint8_t *buf = NULL;
    size_t len = 0;
    if (ns_build_frame_bytes(corr_id, opcode, flags, message, &buf, &len) != 0) {
        return -1;
    }
    NsWorkItem *item = calloc(1, sizeof(*item));
    if (!item) {
        free(buf);
        return -1;
    }
    item->cmd = NS_WORK_CMD_SEND_BYTES;
    item->conn = conn;
    item->send_buf = buf;
    item->send_len = len;
    NsRuntime *runtime = conn->worker ? conn->worker->runtime : NULL;
    if (runtime) {
        uint32_t status_code = status_hint ? status_hint->error_code : NS_STATUS_UNKNOWN;
        ns_runtime_log_frame(runtime, conn, corr_id, opcode, flags, "TX",
                             status_code, file_id_hint, server_id_hint);
    }
    ns_worker_queue_push(conn->worker, item);
    return 0;
}

static void ns_generate_corr_id(uint8_t out[16]) {
    if (!out) {
        return;
    }
    ssize_t n = getrandom(out, 16, 0);
    if (n != 16) {
        uint64_t fallback = ns_now_seconds();
        for (size_t i = 0; i < 16; ++i) {
            fallback ^= (fallback << 13);
            fallback ^= (fallback >> 7);
            fallback ^= (fallback << 17);
            out[i] = (uint8_t)(fallback & 0xFF);
        }
    }
    out[6] = (out[6] & 0x0F) | 0x40; /* version 4 */
    out[8] = (out[8] & 0x3F) | 0x80; /* variant */
}

static void ns_pending_complete(NsRuntime *runtime, const NsFrameHeader *hdr, uint32_t status_code,
                                const char *message) {
    if (!hdr) {
        return;
    }
    pthread_mutex_lock(&runtime->pending_mu);
    NsPendingRequest *node = ns_pending_remove_locked(runtime, hdr->corr_id);
    pthread_mutex_unlock(&runtime->pending_mu);
    if (node && node->result) {
        ns_rpc_result_complete(node->result, status_code, message);
        free(node);
    } else if (node) {
        free(node);
    }
}

static void ns_fail_pending_for_server(NsRuntime *runtime, uint64_t server_id,
                                       uint32_t code, const char *message) {
    if (!runtime || server_id == 0) {
        return;
    }
    NsPendingRequest *to_fail = NULL;
    pthread_mutex_lock(&runtime->pending_mu);
    NsPendingRequest **link = &runtime->pending_head;
    while (*link) {
        NsPendingRequest *node = *link;
        if (node->server_id == server_id) {
            *link = node->next;
            node->next = to_fail;
            to_fail = node;
        } else {
            link = &node->next;
        }
    }
    pthread_mutex_unlock(&runtime->pending_mu);

    while (to_fail) {
        NsPendingRequest *next = to_fail->next;
        if (to_fail->result) {
            ns_rpc_result_complete(to_fail->result, code, message);
        }
        free(to_fail);
        to_fail = next;
    }
}

static NsExecContext *ns_exec_ctx_create(NsRuntime *runtime, NsConn *client_conn,
                                         const uint8_t client_corr_id[16],
                                         const uint8_t server_corr_id[16]) {
    NsExecContext *ctx = calloc(1, sizeof(*ctx));
    if (!ctx) {
        return NULL;
    }
    if (client_corr_id) {
        memcpy(ctx->client_corr_id, client_corr_id, 16);
    } else {
        memset(ctx->client_corr_id, 0, 16);
    }
    if (server_corr_id) {
        memcpy(ctx->server_corr_id, server_corr_id, 16);
    } else {
        memset(ctx->server_corr_id, 0, 16);
    }
    ctx->client_conn = client_conn;
    pthread_mutex_lock(&runtime->exec_mu);
    ctx->next = runtime->exec_head;
    runtime->exec_head = ctx;
    pthread_mutex_unlock(&runtime->exec_mu);
    return ctx;
}

static NsExecContext *ns_exec_ctx_pop(NsRuntime *runtime, const uint8_t corr_id[16]) {
    pthread_mutex_lock(&runtime->exec_mu);
    NsExecContext *prev = NULL;
    NsExecContext *ctx = runtime->exec_head;
    while (ctx) {
        if (memcmp(ctx->server_corr_id, corr_id, 16) == 0) {
            if (prev) {
                prev->next = ctx->next;
            } else {
                runtime->exec_head = ctx->next;
            }
            pthread_mutex_unlock(&runtime->exec_mu);
            return ctx;
        }
        prev = ctx;
        ctx = ctx->next;
    }
    pthread_mutex_unlock(&runtime->exec_mu);
    return NULL;
}

static int ns_exec_ctx_append(NsRuntime *runtime, const uint8_t corr_id[16],
                              const uint8_t *data, size_t len) {
    int rc = -1;
    pthread_mutex_lock(&runtime->exec_mu);
    NsExecContext *ctx = runtime->exec_head;
    while (ctx) {
        if (memcmp(ctx->server_corr_id, corr_id, 16) == 0) {
            size_t needed = ctx->len + len;
            if (needed > ctx->cap) {
                size_t new_cap = ctx->cap ? ctx->cap : 4096;
                while (new_cap < needed) {
                    new_cap *= 2;
                }
                uint8_t *new_data = realloc(ctx->data, new_cap);
                if (!new_data) {
                    pthread_mutex_unlock(&runtime->exec_mu);
                    return -1;
                }
                ctx->data = new_data;
                ctx->cap = new_cap;
            }
            memcpy(ctx->data + ctx->len, data, len);
            ctx->len += len;
            rc = 0;
            break;
        }
        ctx = ctx->next;
    }
    pthread_mutex_unlock(&runtime->exec_mu);
    return rc;
}

static void ns_exec_cancel_for_conn(NsRuntime *runtime, NsConn *conn) {
    pthread_mutex_lock(&runtime->exec_mu);
    NsExecContext *ctx = runtime->exec_head;
    while (ctx) {
        if (ctx->client_conn == conn) {
            ctx->client_conn = NULL;
        }
        ctx = ctx->next;
    }
    pthread_mutex_unlock(&runtime->exec_mu);
}

static void ns_exec_fail_for_server(NsRuntime *runtime, uint64_t server_id, const char *message) {
    if (!runtime || server_id == 0) {
        return;
    }
    NsExecContext *failed = NULL;
    pthread_mutex_lock(&runtime->exec_mu);
    NsExecContext **link = &runtime->exec_head;
    while (*link) {
        NsExecContext *ctx = *link;
        if (ctx->server_id == server_id) {
            *link = ctx->next;
            ctx->next = failed;
            failed = ctx;
        } else {
            link = &ctx->next;
        }
    }
    pthread_mutex_unlock(&runtime->exec_mu);

    while (failed) {
        NsExecContext *next = failed->next;
        ns_send_exec_error(failed, NULL, message ? message : "Storage server disconnected");
        ns_exec_ctx_free(failed);
        failed = next;
    }
}

static void ns_exec_ctx_free(NsExecContext *ctx) {
    if (!ctx) {
        return;
    }
    free(ctx->data);
    free(ctx);
}

static void ns_apply_summary_to_file(NsFile *file, const Nfs__FileSummary *summary) {
    if (!file || !summary) {
        return;
    }
    file->summary.size_bytes = summary->size_bytes;
    file->summary.word_count = summary->word_count;
    file->summary.char_count = summary->char_count;
    file->summary.created_unix = summary->created_unix;
    file->summary.updated_unix = summary->updated_unix;
    file->summary.last_access_unix = summary->last_access_unix;
    file->summary.version = summary->version;
}

static uint32_t ns_lookup_file_placement(NsRuntime *runtime, const char *filename,
                                         uint64_t user_id, bool need_write,
                                         NsFilePlacement *placement, char *msg, size_t msg_len) {
    pthread_rwlock_rdlock(&runtime->state_lock);
    NsFile *file = ns_state_get_file_by_name(runtime->state, filename);
    if (!file) {
        pthread_rwlock_unlock(&runtime->state_lock);
        if (msg && msg_len) {
            snprintf(msg, msg_len, "File not found");
        }
        return NS_ERR_NOT_FOUND;
    }
    bool allowed = need_write ? ns_state_user_can_write(runtime->state, file->file_id, user_id)
                              : ns_state_user_can_read(runtime->state, file->file_id, user_id);
    if (!allowed) {
        pthread_rwlock_unlock(&runtime->state_lock);
        if (msg && msg_len) {
            snprintf(msg, msg_len, "Access denied");
        }
        return NS_ERR_FORBIDDEN;
    }
    uint64_t file_id = file->file_id;
    uint64_t version = file->summary.version;
    pthread_rwlock_unlock(&runtime->state_lock);
    pthread_mutex_lock(&runtime->servers_mu);
    NsFileLocation *loc = ns_ht_get_u64(&runtime->file_locations, file_id);
    if (!loc || loc->server_id == 0) {
        pthread_mutex_unlock(&runtime->servers_mu);
        if (msg && msg_len) {
            snprintf(msg, msg_len, "File server unavailable");
        }
        return NS_ERR_SS_UNAVAILABLE;
    }
    NsServerConnInfo *node = ns_runtime_find_server(runtime, loc->server_id);
    if (!node || !node->conn || !ns_server_conn_available_locked(runtime, node, ns_now_seconds())) {
        pthread_mutex_unlock(&runtime->servers_mu);
        if (msg && msg_len) {
            snprintf(msg, msg_len, "File server unavailable");
        }
        return NS_ERR_SS_UNAVAILABLE;
    }
    if (placement) {
        memset(placement, 0, sizeof(*placement));
        placement->file_id = file_id;
        placement->server_id = loc->server_id;
        placement->version = version;
        snprintf(placement->server_addr, sizeof(placement->server_addr), "%s", node->client_addr);
        placement->server_port = node->client_port;
    }
    pthread_mutex_unlock(&runtime->servers_mu);
    return NS_ERR_OK;
}

static void ns_send_ticket(NsConn *conn, const NsFrameHeader *hdr, uint16_t opcode,
                           const NsFilePlacement *placement, uint64_t user_id,
                           const char *operation) {
    NsRuntime *runtime = NS_RUNTIME_FROM_CONN(conn);
    Nfs__TicketResp resp = NFS__TICKET_RESP__INIT;
    Nfs__Status status;
    ns_status_ok(&status);
    resp.status = &status;
    Nfs__Ticket ticket = NFS__TICKET__INIT;
    ticket.server_addr = (char *)placement->server_addr;
    ticket.server_port = placement->server_port;
    ticket.file_id = placement->file_id;
    ticket.user_id = user_id;
    ticket.server_id = placement->server_id;
    ticket.version = placement->version;
    ticket.expires_unix = ns_now_seconds() + 60;
    ticket.operation = (char *)operation;
    resp.ticket = &ticket;
    ns_send_client_response_ex(conn, hdr, opcode, (ProtobufCMessage *)&resp, &status,
                               placement->file_id, placement->server_id);
    if (runtime) {
        ns_ticket_record_store(runtime, hdr ? hdr->corr_id : NULL, placement, user_id, operation);
    }
}

static void ns_handle_read_ticket(NsConn *conn, const NsFrameHeader *hdr, const uint8_t *payload) {
    NsRuntime *runtime = NS_RUNTIME_FROM_CONN(conn);
    Nfs__TicketResp resp = NFS__TICKET_RESP__INIT;
    Nfs__Status status;
    char status_msg[256];
    resp.status = &status;
    uint32_t err = ns_client_check_session(conn, status_msg, sizeof(status_msg));
    if (err != NS_ERR_OK) {
        ns_status_set(&status, status_msg, sizeof(status_msg), err, "%s", status_msg);
        ns_send_client_response(conn, hdr, NS_OPCODE_READ_TICKET, (ProtobufCMessage *)&resp, &status);
        return;
    }
    if (!payload || hdr->payload_len == 0) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_BAD_REQUEST, "Missing payload");
        ns_send_client_response(conn, hdr, NS_OPCODE_READ_TICKET, (ProtobufCMessage *)&resp, &status);
        return;
    }
    Nfs__ReadTicketReq *req = nfs__read_ticket_req__unpack(NULL, hdr->payload_len, payload);
    if (!req || !ns_validate_filename(req->filename)) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_BAD_REQUEST, "Invalid filename");
        ns_send_client_response(conn, hdr, NS_OPCODE_READ_TICKET, (ProtobufCMessage *)&resp, &status);
        if (req) {
            nfs__read_ticket_req__free_unpacked(req, NULL);
        }
        return;
    }
    NsFilePlacement placement;
    uint32_t code = ns_prepare_ticket(runtime, req->filename, conn->u.client.user_id, false, &placement,
                                      status_msg, sizeof(status_msg));
    if (code != NS_ERR_OK) {
        ns_status_set(&status, status_msg, sizeof(status_msg), code, status_msg);
        ns_send_client_response(conn, hdr, NS_OPCODE_READ_TICKET, (ProtobufCMessage *)&resp, &status);
        nfs__read_ticket_req__free_unpacked(req, NULL);
        return;
    }
    ns_send_ticket(conn, hdr, NS_OPCODE_READ_TICKET, &placement, conn->u.client.user_id, "READ");
    nfs__read_ticket_req__free_unpacked(req, NULL);
}

static void ns_handle_stream_ticket(NsConn *conn, const NsFrameHeader *hdr, const uint8_t *payload) {
    NsRuntime *runtime = NS_RUNTIME_FROM_CONN(conn);
    Nfs__TicketResp resp = NFS__TICKET_RESP__INIT;
    Nfs__Status status;
    char status_msg[256];
    resp.status = &status;
    uint32_t err = ns_client_check_session(conn, status_msg, sizeof(status_msg));
    if (err != NS_ERR_OK) {
        ns_status_set(&status, status_msg, sizeof(status_msg), err, "%s", status_msg);
        ns_send_client_response(conn, hdr, NS_OPCODE_STREAM_TICKET, (ProtobufCMessage *)&resp, &status);
        return;
    }
    if (!payload || hdr->payload_len == 0) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_BAD_REQUEST, "Missing payload");
        ns_send_client_response(conn, hdr, NS_OPCODE_STREAM_TICKET, (ProtobufCMessage *)&resp, &status);
        return;
    }
    Nfs__StreamTicketReq *req = nfs__stream_ticket_req__unpack(NULL, hdr->payload_len, payload);
    if (!req || !ns_validate_filename(req->filename)) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_BAD_REQUEST, "Invalid filename");
        ns_send_client_response(conn, hdr, NS_OPCODE_STREAM_TICKET, (ProtobufCMessage *)&resp, &status);
        if (req) {
            nfs__stream_ticket_req__free_unpacked(req, NULL);
        }
        return;
    }
    NsFilePlacement placement;
    uint32_t code = ns_prepare_ticket(runtime, req->filename, conn->u.client.user_id, false, &placement,
                                      status_msg, sizeof(status_msg));
    if (code != NS_ERR_OK) {
        ns_status_set(&status, status_msg, sizeof(status_msg), code, status_msg);
        ns_send_client_response(conn, hdr, NS_OPCODE_STREAM_TICKET, (ProtobufCMessage *)&resp, &status);
        nfs__stream_ticket_req__free_unpacked(req, NULL);
        return;
    }
    ns_send_ticket(conn, hdr, NS_OPCODE_STREAM_TICKET, &placement, conn->u.client.user_id, "STREAM");
    nfs__stream_ticket_req__free_unpacked(req, NULL);
}

static void ns_handle_undo_ticket(NsConn *conn, const NsFrameHeader *hdr, const uint8_t *payload) {
    NsRuntime *runtime = NS_RUNTIME_FROM_CONN(conn);
    Nfs__TicketResp resp = NFS__TICKET_RESP__INIT;
    Nfs__Status status;
    char status_msg[256];
    resp.status = &status;
    uint32_t err = ns_client_check_session(conn, status_msg, sizeof(status_msg));
    if (err != NS_ERR_OK) {
        ns_status_set(&status, status_msg, sizeof(status_msg), err, "%s", status_msg);
        ns_send_client_response(conn, hdr, NS_OPCODE_UNDO_TICKET, (ProtobufCMessage *)&resp, &status);
        return;
    }
    if (!payload || hdr->payload_len == 0) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_BAD_REQUEST, "Missing payload");
        ns_send_client_response(conn, hdr, NS_OPCODE_UNDO_TICKET, (ProtobufCMessage *)&resp, &status);
        return;
    }
    Nfs__UndoTicketReq *req = nfs__undo_ticket_req__unpack(NULL, hdr->payload_len, payload);
    if (!req || !ns_validate_filename(req->filename)) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_BAD_REQUEST, "Invalid filename");
        ns_send_client_response(conn, hdr, NS_OPCODE_UNDO_TICKET, (ProtobufCMessage *)&resp, &status);
        if (req) {
            nfs__undo_ticket_req__free_unpacked(req, NULL);
        }
        return;
    }
    NsFilePlacement placement;
    uint32_t code = ns_prepare_ticket(runtime, req->filename, conn->u.client.user_id, true, &placement,
                                      status_msg, sizeof(status_msg));
    if (code != NS_ERR_OK) {
        ns_status_set(&status, status_msg, sizeof(status_msg), code, status_msg);
        ns_send_client_response(conn, hdr, NS_OPCODE_UNDO_TICKET, (ProtobufCMessage *)&resp, &status);
        nfs__undo_ticket_req__free_unpacked(req, NULL);
        return;
    }
    ns_send_ticket(conn, hdr, NS_OPCODE_UNDO_TICKET, &placement, conn->u.client.user_id, "UNDO");
    nfs__undo_ticket_req__free_unpacked(req, NULL);
}

static void ns_handle_write_ticket(NsConn *conn, const NsFrameHeader *hdr, const uint8_t *payload) {
    NsRuntime *runtime = NS_RUNTIME_FROM_CONN(conn);
    Nfs__TicketResp resp = NFS__TICKET_RESP__INIT;
    Nfs__Status status;
    char status_msg[256];
    resp.status = &status;
    uint32_t err = ns_client_check_session(conn, status_msg, sizeof(status_msg));
    if (err != NS_ERR_OK) {
        ns_status_set(&status, status_msg, sizeof(status_msg), err, "%s", status_msg);
        ns_send_client_response(conn, hdr, NS_OPCODE_WRITE_TICKET, (ProtobufCMessage *)&resp, &status);
        return;
    }
    if (!payload || hdr->payload_len == 0) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_BAD_REQUEST, "Missing payload");
        ns_send_client_response(conn, hdr, NS_OPCODE_WRITE_TICKET, (ProtobufCMessage *)&resp, &status);
        return;
    }
    Nfs__WriteTicketReq *req = nfs__write_ticket_req__unpack(NULL, hdr->payload_len, payload);
    if (!req || !ns_validate_filename(req->filename)) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_BAD_REQUEST, "Invalid filename");
        ns_send_client_response(conn, hdr, NS_OPCODE_WRITE_TICKET, (ProtobufCMessage *)&resp, &status);
        if (req) {
            nfs__write_ticket_req__free_unpacked(req, NULL);
        }
        return;
    }
    NsFilePlacement placement;
    uint32_t code = ns_prepare_ticket(runtime, req->filename, conn->u.client.user_id, true, &placement,
                                      status_msg, sizeof(status_msg));
    if (code != NS_ERR_OK) {
        ns_status_set(&status, status_msg, sizeof(status_msg), code, status_msg);
        ns_send_client_response(conn, hdr, NS_OPCODE_WRITE_TICKET, (ProtobufCMessage *)&resp, &status);
        nfs__write_ticket_req__free_unpacked(req, NULL);
        return;
    }
    ns_send_ticket(conn, hdr, NS_OPCODE_WRITE_TICKET, &placement, conn->u.client.user_id, "WRITE");
    nfs__write_ticket_req__free_unpacked(req, NULL);
}

static void ns_handle_checkpoint_ticket_common(NsConn *conn, const NsFrameHeader *hdr,
                                               const uint8_t *payload, uint16_t opcode,
                                               const char *operation, bool need_write) {
    NsRuntime *runtime = NS_RUNTIME_FROM_CONN(conn);
    Nfs__TicketResp resp = NFS__TICKET_RESP__INIT;
    Nfs__Status status;
    char status_msg[256];
    resp.status = &status;
    uint32_t err = ns_client_check_session(conn, status_msg, sizeof(status_msg));
    if (err != NS_ERR_OK) {
        ns_status_set(&status, status_msg, sizeof(status_msg), err, "%s", status_msg);
        ns_send_client_response(conn, hdr, opcode, (ProtobufCMessage *)&resp, &status);
        return;
    }
    if (!payload || hdr->payload_len == 0) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_BAD_REQUEST, "Missing payload");
        ns_send_client_response(conn, hdr, opcode, (ProtobufCMessage *)&resp, &status);
        return;
    }
    Nfs__CheckpointTicketReq *req = nfs__checkpoint_ticket_req__unpack(NULL, hdr->payload_len, payload);
    if (!req || !ns_validate_filename(req->filename) || !ns_validate_tag(req->tag)) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_BAD_REQUEST, "Invalid filename or tag");
        ns_send_client_response(conn, hdr, opcode, (ProtobufCMessage *)&resp, &status);
        if (req) {
            nfs__checkpoint_ticket_req__free_unpacked(req, NULL);
        }
        return;
    }
    NsFilePlacement placement;
    uint32_t code = ns_prepare_ticket(runtime, req->filename, conn->u.client.user_id, need_write,
                                      &placement, status_msg, sizeof(status_msg));
    if (code != NS_ERR_OK) {
        ns_status_set(&status, status_msg, sizeof(status_msg), code, status_msg);
        ns_send_client_response(conn, hdr, opcode, (ProtobufCMessage *)&resp, &status);
        nfs__checkpoint_ticket_req__free_unpacked(req, NULL);
        return;
    }
    ns_send_ticket(conn, hdr, opcode, &placement, conn->u.client.user_id, operation);
    nfs__checkpoint_ticket_req__free_unpacked(req, NULL);
}

static void ns_handle_checkpoint_ticket(NsConn *conn, const NsFrameHeader *hdr, const uint8_t *payload) {
    ns_handle_checkpoint_ticket_common(conn, hdr, payload, NS_OPCODE_CHECKPOINT_TICKET,
                                       "CHECKPOINT_CREATE", true);
}

static void ns_handle_view_checkpoint_ticket(NsConn *conn, const NsFrameHeader *hdr,
                                             const uint8_t *payload) {
    ns_handle_checkpoint_ticket_common(conn, hdr, payload, NS_OPCODE_VIEWCHECKPOINT_TICKET,
                                       "CHECKPOINT_VIEW", false);
}

static void ns_handle_revert_ticket(NsConn *conn, const NsFrameHeader *hdr, const uint8_t *payload) {
    ns_handle_checkpoint_ticket_common(conn, hdr, payload, NS_OPCODE_REVERT_TICKET,
                                       "CHECKPOINT_REVERT", true);
}

static void ns_handle_list_checkpoints_ticket(NsConn *conn, const NsFrameHeader *hdr,
                                              const uint8_t *payload) {
    NsRuntime *runtime = NS_RUNTIME_FROM_CONN(conn);
    Nfs__TicketResp resp = NFS__TICKET_RESP__INIT;
    Nfs__Status status;
    char status_msg[256];
    resp.status = &status;
    uint32_t err = ns_client_check_session(conn, status_msg, sizeof(status_msg));
    if (err != NS_ERR_OK) {
        ns_status_set(&status, status_msg, sizeof(status_msg), err, "%s", status_msg);
        ns_send_client_response(conn, hdr, NS_OPCODE_LISTCHECKPOINTS_TICKET, (ProtobufCMessage *)&resp, &status);
        return;
    }
    if (!payload || hdr->payload_len == 0) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_BAD_REQUEST, "Missing payload");
        ns_send_client_response(conn, hdr, NS_OPCODE_LISTCHECKPOINTS_TICKET, (ProtobufCMessage *)&resp, &status);
        return;
    }
    Nfs__ListCheckpointsTicketReq *req =
        nfs__list_checkpoints_ticket_req__unpack(NULL, hdr->payload_len, payload);
    if (!req || !ns_validate_filename(req->filename)) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_BAD_REQUEST, "Invalid filename");
        ns_send_client_response(conn, hdr, NS_OPCODE_LISTCHECKPOINTS_TICKET, (ProtobufCMessage *)&resp, &status);
        if (req) {
            nfs__list_checkpoints_ticket_req__free_unpacked(req, NULL);
        }
        return;
    }
    NsFilePlacement placement;
    uint32_t code = ns_prepare_ticket(runtime, req->filename, conn->u.client.user_id, false, &placement,
                                      status_msg, sizeof(status_msg));
    if (code != NS_ERR_OK) {
        ns_status_set(&status, status_msg, sizeof(status_msg), code, status_msg);
        ns_send_client_response(conn, hdr, NS_OPCODE_LISTCHECKPOINTS_TICKET, (ProtobufCMessage *)&resp, &status);
        nfs__list_checkpoints_ticket_req__free_unpacked(req, NULL);
        return;
    }
    ns_send_ticket(conn, hdr, NS_OPCODE_LISTCHECKPOINTS_TICKET, &placement, conn->u.client.user_id,
                   "CHECKPOINT_LIST");
    nfs__list_checkpoints_ticket_req__free_unpacked(req, NULL);
}

static uint32_t ns_prepare_ticket(NsRuntime *runtime, const char *filename, uint64_t user_id,
                                  bool need_write, NsFilePlacement *placement,
                                  char *msg, size_t msg_len) {
    uint32_t code = ns_lookup_file_placement(runtime, filename, user_id, need_write, placement, msg, msg_len);
    if (code != NS_ERR_OK) {
        return code;
    }
    NsServerConnInfo *info = ns_runtime_get_server_conn(runtime, placement->server_id);
    if (!info || !info->conn) {
        if (msg && msg_len) {
            snprintf(msg, msg_len, "Storage server offline");
        }
        return NS_ERR_SS_UNAVAILABLE;
    }
    return NS_ERR_OK;
}

static uint32_t ns_request_file_metadata(NsRuntime *runtime, const NsFrameHeader *hdr, uint64_t file_id,
                                         char *msg, size_t msg_len) {
    (void)hdr;
    if (file_id == 0) {
        if (msg && msg_len) {
            snprintf(msg, msg_len, "Invalid file");
        }
        return NS_ERR_BAD_REQUEST;
    }
    uint64_t server_id = 0;
    if (!ns_runtime_get_file_server_id(runtime, file_id, &server_id)) {
        if (msg && msg_len) {
            snprintf(msg, msg_len, "File server unavailable");
        }
        return NS_ERR_SS_UNAVAILABLE;
    }
    NsServerConnInfo *server = ns_runtime_get_server_conn(runtime, server_id);
    if (!server || !server->conn) {
        if (msg && msg_len) {
            snprintf(msg, msg_len, "Storage server offline");
        }
        return NS_ERR_SS_UNAVAILABLE;
    }
    Nfs__SsFileMetadataRequest req = NFS__SS_FILE_METADATA_REQUEST__INIT;
    req.server_id = server->server_id;
    req.file_id = file_id;
    NsRpcResult rpc;
    ns_rpc_result_init(&rpc);
    rpc.target_file_id = file_id;
    uint8_t ss_corr_id[16];
    ns_generate_corr_id(ss_corr_id);
    NsPendingRequest *node =
        ns_pending_register(runtime, NS_OPCODE_SS_FILE_METADATA_REQUEST, &rpc, ss_corr_id,
                            server->server_id);
    if (!node) {
        ns_rpc_result_destroy(&rpc);
        if (msg && msg_len) {
            snprintf(msg, msg_len, "Internal error");
        }
        return NS_ERR_INTERNAL;
    }
    if (ns_enqueue_send(server->conn, ss_corr_id, NS_OPCODE_SS_FILE_METADATA_REQUEST, NS_FLAG_REQ,
                        (ProtobufCMessage *)&req, NULL, file_id, server->server_id) != 0) {
        NsPendingRequest *removed = ns_pending_remove(runtime, ss_corr_id);
        if (removed) {
            free(removed);
        }
        ns_rpc_result_destroy(&rpc);
        if (msg && msg_len) {
            snprintf(msg, msg_len, "Failed to reach storage server");
        }
        return NS_ERR_SS_UNAVAILABLE;
    }
    uint32_t code = ns_rpc_result_wait(&rpc, 5000, msg, msg_len);
    ns_rpc_result_destroy(&rpc);
    if (code != NS_ERR_OK) {
        NsPendingRequest *removed = ns_pending_remove(runtime, ss_corr_id);
        if (removed) {
            free(removed);
        }
    }
    return code;
}

static int ns_buffer_append(uint8_t **buf, size_t *len, size_t *cap, const uint8_t *chunk, size_t chunk_len) {
    if (chunk_len == 0) {
        return 0;
    }
    size_t needed = *len + chunk_len;
    if (needed > *cap) {
        size_t new_cap = *cap ? *cap : 4096;
        while (new_cap < needed) {
            new_cap *= 2;
        }
        uint8_t *new_buf = realloc(*buf, new_cap);
        if (!new_buf) {
            return -1;
        }
        *buf = new_buf;
        *cap = new_cap;
    }
    memcpy(*buf + *len, chunk, chunk_len);
    *len += chunk_len;
    return 0;
}

static int ns_capture_pipes(int out_fd, int err_fd, uint8_t **stdout_buf, size_t *stdout_len,
                            uint8_t **stderr_buf, size_t *stderr_len) {
    size_t stdout_cap = 0, stderr_cap = 0;
    *stdout_buf = NULL;
    *stderr_buf = NULL;
    *stdout_len = 0;
    *stderr_len = 0;
    int flags = fcntl(out_fd, F_GETFL, 0);
    fcntl(out_fd, F_SETFL, flags | O_NONBLOCK);
    flags = fcntl(err_fd, F_GETFL, 0);
    fcntl(err_fd, F_SETFL, flags | O_NONBLOCK);
    bool out_open = true;
    bool err_open = true;
    while (out_open || err_open) {
        struct pollfd pfds[2];
        nfds_t nfds = 0;
        if (out_open) {
            pfds[nfds].fd = out_fd;
            pfds[nfds].events = POLLIN;
            pfds[nfds].revents = 0;
            nfds++;
        }
        if (err_open) {
            pfds[nfds].fd = err_fd;
            pfds[nfds].events = POLLIN;
            pfds[nfds].revents = 0;
            nfds++;
        }
        int rc = poll(pfds, nfds, 500);
        if (rc < 0) {
            if (errno == EINTR) {
                continue;
            }
            if (out_open) {
                close(out_fd);
            }
            if (err_open) {
                close(err_fd);
            }
            return -1;
        }
        if (rc == 0) {
            continue;
        }
        nfds_t idx = 0;
        if (out_open) {
            if (pfds[idx].revents & (POLLIN | POLLHUP)) {
                while (true) {
                    uint8_t buf[4096];
                    ssize_t n = read(out_fd, buf, sizeof(buf));
                    if (n > 0) {
                        if (ns_buffer_append(stdout_buf, stdout_len, &stdout_cap, buf, (size_t)n) != 0) {
                            return -1;
                        }
                    } else if (n == 0) {
                        out_open = false;
                        close(out_fd);
                        break;
                    } else {
                        if (errno == EAGAIN || errno == EWOULDBLOCK) {
                            break;
                        }
                        if (out_open) {
                            close(out_fd);
                        }
                        if (err_open) {
                            close(err_fd);
                        }
                        return -1;
                    }
                }
            }
            idx++;
        }
        if (err_open) {
            if (pfds[idx].revents & (POLLIN | POLLHUP)) {
                while (true) {
                    uint8_t buf[4096];
                    ssize_t n = read(err_fd, buf, sizeof(buf));
                    if (n > 0) {
                        if (ns_buffer_append(stderr_buf, stderr_len, &stderr_cap, buf, (size_t)n) != 0) {
                            return -1;
                        }
                    } else if (n == 0) {
                        err_open = false;
                        close(err_fd);
                        break;
                    } else {
                        if (errno == EAGAIN || errno == EWOULDBLOCK) {
                            break;
                        }
                        if (out_open) {
                            close(out_fd);
                        }
                        if (err_open) {
                            close(err_fd);
                        }
                        return -1;
                    }
                }
            }
        }
    }
    return 0;
}

static int ns_run_exec_script(NsRuntime *runtime, const uint8_t *data, size_t len,
                              uint8_t **stdout_buf, size_t *stdout_len,
                              uint8_t **stderr_buf, size_t *stderr_len,
                              int *exit_code, char *err, size_t err_len) {
    char tmpl[PATH_MAX];
    int tmpl_len = snprintf(tmpl, sizeof(tmpl), "%s/execXXXXXX", runtime->config->tmp_dir);
    if (tmpl_len < 0 || (size_t)tmpl_len >= sizeof(tmpl)) {
        if (err && err_len) {
            snprintf(err, err_len, "exec tmp path too long");
        }
        return -1;
    }
    int fd = mkstemp(tmpl);
    if (fd < 0) {
        if (err && err_len) {
            snprintf(err, err_len, "mkstemp failed: %s", strerror(errno));
        }
        return -1;
    }
    if (len > 0 && write(fd, data, len) != (ssize_t)len) {
        if (err && err_len) {
            snprintf(err, err_len, "write failed: %s", strerror(errno));
        }
        close(fd);
        unlink(tmpl);
        return -1;
    }
    close(fd);
    int out_pipe[2];
    int err_pipe[2];
    if (pipe(out_pipe) != 0) {
        if (err && err_len) {
            snprintf(err, err_len, "pipe failed: %s", strerror(errno));
        }
        unlink(tmpl);
        return -1;
    }
    if (pipe(err_pipe) != 0) {
        if (err && err_len) {
            snprintf(err, err_len, "pipe failed: %s", strerror(errno));
        }
        close(out_pipe[0]);
        close(out_pipe[1]);
        unlink(tmpl);
        return -1;
    }
    pid_t pid = fork();
    if (pid < 0) {
        if (err && err_len) {
            snprintf(err, err_len, "fork failed: %s", strerror(errno));
        }
        close(out_pipe[0]);
        close(out_pipe[1]);
        close(err_pipe[0]);
        close(err_pipe[1]);
        unlink(tmpl);
        return -1;
    }
    if (pid == 0) {
        struct rlimit rl;
        rl.rlim_cur = RLIM_INFINITY;
        rl.rlim_max = RLIM_INFINITY;
        setrlimit(RLIMIT_CPU, &rl);
        rl.rlim_cur = RLIM_INFINITY;
        rl.rlim_max = RLIM_INFINITY;
        setrlimit(RLIMIT_AS, &rl);
        int devnull = open("/dev/null", O_RDONLY);
        if (devnull >= 0) {
            dup2(devnull, STDIN_FILENO);
            close(devnull);
        }
        dup2(out_pipe[1], STDOUT_FILENO);
        dup2(err_pipe[1], STDERR_FILENO);
        close(out_pipe[0]);
        close(out_pipe[1]);
        close(err_pipe[0]);
        close(err_pipe[1]);
        execl("/bin/sh", "sh", tmpl, (char *)NULL);
        _exit(127);
    }
    close(out_pipe[1]);
    close(err_pipe[1]);
    int capture_rc = ns_capture_pipes(out_pipe[0], err_pipe[0], stdout_buf, stdout_len, stderr_buf, stderr_len);
    if (capture_rc != 0) {
        if (err && err_len) {
            snprintf(err, err_len, "Failed to capture output");
        }
        kill(pid, SIGKILL);
        waitpid(pid, NULL, 0);
        unlink(tmpl);
        return -1;
    }
    int status_val = 0;
    if (waitpid(pid, &status_val, 0) < 0) {
        if (err && err_len) {
            snprintf(err, err_len, "waitpid failed: %s", strerror(errno));
        }
        unlink(tmpl);
        return -1;
    }
    if (exit_code) {
        if (WIFEXITED(status_val)) {
            *exit_code = WEXITSTATUS(status_val);
        } else if (WIFSIGNALED(status_val)) {
            *exit_code = 128 + WTERMSIG(status_val);
        } else {
            *exit_code = -1;
        }
    }
    unlink(tmpl);
    return 0;
}

static void ns_server_update_health_locked(NsRuntime *runtime, NsServerConnInfo *node, bool healthy) {
    if (!node) {
        return;
    }
    if (node->healthy == healthy) {
        return;
    }
    node->healthy = healthy;
    if (healthy) {
        NS_LOG_INFO(runtime->logger, "Storage server %llu marked healthy", (unsigned long long)node->server_id);
    } else {
        NS_LOG_WARN(runtime->logger, "Storage server %llu marked unhealthy (heartbeat timeout)",
                    (unsigned long long)node->server_id);
    }
}

static bool ns_server_conn_available_locked(NsRuntime *runtime, NsServerConnInfo *node, uint64_t now) {
    if (!node || !node->conn) {
        ns_server_update_health_locked(runtime, node, false);
        return false;
    }
    uint64_t last = node->last_heartbeat;
    if (last > now) {
        last = now;
    }
    uint64_t timeout = runtime->heartbeat_timeout ? runtime->heartbeat_timeout : 10;
    if (now - last > timeout) {
        ns_server_update_health_locked(runtime, node, false);
        return false;
    }
    ns_server_update_health_locked(runtime, node, true);
    return true;
}

static NsServerConnInfo *ns_runtime_find_server(NsRuntime *runtime, uint64_t server_id) {
    if (!runtime) {
        return NULL;
    }
    return ns_ht_get_u64(&runtime->server_index, server_id);
}

static void ns_runtime_destroy_tables(NsRuntime *runtime) {
    if (!runtime) {
        return;
    }
    if (runtime->file_locations.entries) {
        for (size_t i = 0; i < runtime->file_locations.capacity; ++i) {
            NsHashEntry *entry = &runtime->file_locations.entries[i];
            if (entry->in_use && entry->value) {
                free(entry->value);
                entry->value = NULL;
            }
        }
    }
    ns_ht_destroy(&runtime->file_locations);
    ns_ht_destroy(&runtime->server_index);
    if (runtime->active_users.entries) {
        for (size_t i = 0; i < runtime->active_users.capacity; ++i) {
            NsHashEntry *entry = &runtime->active_users.entries[i];
            if (entry->in_use && entry->value) {
                free(entry->value);
                entry->value = NULL;
            }
        }
    }
    ns_ht_destroy(&runtime->active_users);
}

static void ns_runtime_free_struct(NsRuntime *runtime) {
    if (!runtime) {
        return;
    }
    ns_info_cache_destroy(&runtime->info_cache);
    ns_runtime_destroy_tables(runtime);
    free(runtime);
}

static void ns_log_payload_hex(NsRuntime *runtime, uint16_t opcode,
                               const uint8_t *payload, size_t len) {
    if (!runtime || !runtime->verbose_debug || !payload || len == 0) {
        return;
    }
    size_t limit = len;
    bool truncated = false;
    if (limit > NS_VERBOSE_DUMP_LIMIT) {
        limit = NS_VERBOSE_DUMP_LIMIT;
        truncated = true;
    }
    size_t buf_len = (limit * 2) + 1;
    char *hex = malloc(buf_len);
    if (!hex) {
        return;
    }
    static const char hexchars[] = "0123456789abcdef";
    for (size_t i = 0; i < limit; ++i) {
        hex[i * 2] = hexchars[(payload[i] >> 4) & 0xF];
        hex[i * 2 + 1] = hexchars[payload[i] & 0xF];
    }
    hex[limit * 2] = '\0';
    NS_LOG_INFO(runtime->logger,
                "TX payload opcode=0x%04x bytes=%zu%s data=%s",
                opcode, len, truncated ? " (truncated)" : "", hex);
    free(hex);
}

static bool ns_addr_is_wildcard(const char *addr) {
    if (!addr || !*addr) {
        return true;
    }
    if (strcmp(addr, "0.0.0.0") == 0 || strcmp(addr, "::") == 0 || strcmp(addr, "*") == 0) {
        return true;
    }
    return false;
}

static void ns_runtime_clear_active_user(NsRuntime *runtime, uint64_t user_id, NsConn *conn) {
    if (!runtime || user_id == 0) {
        return;
    }
    pthread_mutex_lock(&runtime->active_users_mu);
    NsActiveUser *entry = ns_ht_get_u64(&runtime->active_users, user_id);
    if (entry && (!conn || entry->conn == conn)) {
        ns_ht_remove_u64(&runtime->active_users, user_id);
        free(entry);
    }
    pthread_mutex_unlock(&runtime->active_users_mu);
}

static void ns_client_logout(NsConn *conn) {
    if (!conn || conn->type != NS_CONN_CLIENT || !conn->u.client.logged_in) {
        return;
    }
    NsRuntime *runtime = NS_RUNTIME_FROM_CONN(conn);
    if (runtime) {
        ns_runtime_clear_active_user(runtime, conn->u.client.user_id, conn);
    }
    conn->u.client.logged_in = false;
    conn->u.client.user_id = 0;
    conn->u.client.username[0] = '\0';
    conn->u.client.login_time = 0;
    conn->u.client.login_expires = 0;
}

static bool ns_runtime_get_file_server_id(NsRuntime *runtime, uint64_t file_id, uint64_t *server_id_out) {
    if (!runtime) {
        return false;
    }
    bool found = false;
    pthread_mutex_lock(&runtime->servers_mu);
    NsFileLocation *loc = ns_ht_get_u64(&runtime->file_locations, file_id);
    if (loc && loc->server_id != 0) {
        if (server_id_out) {
            *server_id_out = loc->server_id;
        }
        found = true;
    }
    pthread_mutex_unlock(&runtime->servers_mu);
    return found;
}

static void ns_runtime_set_file_location(NsRuntime *runtime, uint64_t file_id, uint64_t server_id) {
    if (!runtime) {
        return;
    }
    pthread_mutex_lock(&runtime->servers_mu);
    NsFileLocation *loc = ns_ht_get_u64(&runtime->file_locations, file_id);
    if (!loc) {
        loc = calloc(1, sizeof(*loc));
        if (!loc) {
            NS_LOG_WARN(runtime->logger, "Failed to allocate placement for file %" PRIu64, file_id);
            pthread_mutex_unlock(&runtime->servers_mu);
            return;
        }
        loc->file_id = file_id;
        loc->server_id = server_id;
        if (!ns_ht_put_u64(&runtime->file_locations, file_id, loc)) {
            NS_LOG_WARN(runtime->logger, "Failed to record placement for file %" PRIu64, file_id);
            free(loc);
        }
    } else {
        loc->server_id = server_id;
    }
    pthread_mutex_unlock(&runtime->servers_mu);
}

static void ns_runtime_clear_file_location(NsRuntime *runtime, uint64_t file_id) {
    if (!runtime) {
        return;
    }
    pthread_mutex_lock(&runtime->servers_mu);
    NsFileLocation *loc = ns_ht_get_u64(&runtime->file_locations, file_id);
    if (loc) {
        ns_ht_remove_u64(&runtime->file_locations, file_id);
        free(loc);
    }
    pthread_mutex_unlock(&runtime->servers_mu);
}

static void ns_runtime_send_delete_request(NsRuntime *runtime, NsServerConnInfo *server_info,
                                           uint64_t file_id, const char *filename) {
    if (!runtime || !server_info || !server_info->conn) {
        return;
    }
    Nfs__SsDeleteReq cleanup = NFS__SS_DELETE_REQ__INIT;
    cleanup.server_id = server_info->server_id;
    cleanup.file_id = file_id;
    cleanup.filename = (char *)(filename ? filename : "");
    uint8_t corr[16];
    ns_generate_corr_id(corr);
    if (ns_enqueue_send(server_info->conn, corr, NS_OPCODE_SS_DELETE, NS_FLAG_REQ,
                        (ProtobufCMessage *)&cleanup, NULL, file_id, server_info->server_id) != 0) {
        NS_LOG_WARN(runtime->logger,
                    "Failed to send rollback delete for file %" PRIu64 " on server %" PRIu64,
                    file_id,
                    server_info->server_id);
    }
}

static void ns_runtime_clear_server_locations_locked(NsRuntime *runtime, uint64_t server_id) {
    if (!runtime) {
        return;
    }
    NsHashTable *ht = &runtime->file_locations;
    if (!ht->entries || ht->size == 0) {
        return;
    }
    uint64_t *ids = malloc(ht->size * sizeof(uint64_t));
    if (!ids) {
        NS_LOG_WARN(runtime->logger, "Failed to allocate buffer clearing placements for server %" PRIu64,
                    server_id);
        return;
    }
    size_t count = 0;
    for (size_t i = 0; i < ht->capacity; ++i) {
        NsHashEntry *entry = &ht->entries[i];
        if (!entry->in_use) {
            continue;
        }
        NsFileLocation *loc = entry->value;
        if (loc && loc->server_id == server_id) {
            ids[count++] = entry->key_u64;
        }
    }
    for (size_t i = 0; i < count; ++i) {
        NsFileLocation *loc = ns_ht_get_u64(ht, ids[i]);
        if (loc) {
            ns_ht_remove_u64(ht, ids[i]);
            free(loc);
        }
    }
    free(ids);
}

static void ns_runtime_add_server_conn(NsRuntime *runtime, uint64_t server_id, NsConn *conn,
                                       const char *client_addr, uint32_t client_port,
                                       const char *control_addr, uint32_t control_port) {
    pthread_mutex_lock(&runtime->servers_mu);
    NsServerConnInfo *node = ns_runtime_find_server(runtime, server_id);
    if (!node) {
        node = calloc(1, sizeof(*node));
        if (node) {
            node->server_id = server_id;
            node->next = runtime->servers;
            runtime->servers = node;
            if (!ns_ht_put_u64(&runtime->server_index, server_id, node)) {
                NS_LOG_ERROR(runtime->logger, "Failed to index server %" PRIu64, server_id);
                runtime->servers = node->next;
                free(node);
                node = NULL;
            }
        }
    }
    if (node) {
        node->conn = conn;
        node->last_heartbeat = ns_now_seconds();
        if (!ns_addr_is_wildcard(client_addr)) {
            snprintf(node->client_addr, sizeof(node->client_addr), "%s", client_addr);
        } else {
            snprintf(node->client_addr, sizeof(node->client_addr), "%s", conn->peer_addr);
        }
        node->client_port = client_port ? client_port : conn->peer_port;
        if (!ns_addr_is_wildcard(control_addr)) {
            snprintf(node->control_addr, sizeof(node->control_addr), "%s", control_addr);
        } else {
            snprintf(node->control_addr, sizeof(node->control_addr), "%s", conn->peer_addr);
        }
        node->control_port = control_port ? control_port : conn->peer_port;
        ns_server_update_health_locked(runtime, node, true);
    }
    pthread_mutex_unlock(&runtime->servers_mu);
}

static void ns_runtime_remove_server_conn(NsRuntime *runtime, uint64_t server_id, NsConn *conn) {
    pthread_mutex_lock(&runtime->servers_mu);
    NsServerConnInfo *node = runtime->servers;
    while (node) {
        if (node->server_id == server_id && node->conn == conn) {
            node->conn = NULL;
            ns_server_update_health_locked(runtime, node, false);
            ns_runtime_clear_server_locations_locked(runtime, server_id);
            break;
        }
        node = node->next;
    }
    pthread_mutex_unlock(&runtime->servers_mu);
    ns_fail_pending_for_server(runtime, server_id, NS_ERR_SS_UNAVAILABLE,
                               "Storage server disconnected");
    ns_exec_fail_for_server(runtime, server_id, "Storage server disconnected");
}

static NsServerConnInfo *ns_runtime_pick_server(NsRuntime *runtime) {
    pthread_mutex_lock(&runtime->servers_mu);
    NsServerConnInfo *node = runtime->servers;
    NsServerConnInfo *best = NULL;
    uint64_t now = ns_now_seconds();
    uint64_t max_avail = 0;
    uint64_t max_busy = 0;
    for (NsServerConnInfo *cur = node; cur; cur = cur->next) {
        if (!ns_server_conn_available_locked(runtime, cur, now)) {
            continue;
        }
        uint64_t avail = (cur->free_bytes > 0) ? cur->free_bytes : 0;
        if (avail > max_avail) {
            max_avail = avail;
        }
        if (cur->busy > max_busy) {
            max_busy = cur->busy;
        }
    }
    const double free_weight = 0.7;
    const double busy_weight = 0.3;
    double best_score = -1.0;
    while (node) {
        if (ns_server_conn_available_locked(runtime, node, now)) {
            uint64_t avail = (node->free_bytes > 0) ? node->free_bytes : 0;
            double free_ratio = 0.0;
            if (max_avail > 0) {
                free_ratio = (double)avail / (double)max_avail;
            }
            double busy_score = 1.0;
            if (max_busy > 0) {
                uint64_t headroom = (max_busy > node->busy) ? (max_busy - node->busy) : 0;
                busy_score = (double)headroom / (double)max_busy;
            }
            double score = (max_avail > 0)
                               ? (free_ratio * free_weight + busy_score * busy_weight)
                               : busy_score;
            if (score > best_score) {
                best_score = score;
                best = node;
            } else if (score == best_score && best) {
                if (node->files < best->files ||
                    (node->files == best->files && node->server_id < best->server_id)) {
                    best = node;
                }
            }
        }
        node = node->next;
    }
    pthread_mutex_unlock(&runtime->servers_mu);
    return best;
}

static void *ns_maintenance_main(void *arg) {
    NsRuntime *runtime = arg;
    uint64_t last_snapshot = ns_now_seconds();
    while (!runtime->shutting_down) {
        uint64_t now = ns_now_seconds();
        pthread_mutex_lock(&runtime->servers_mu);
        NsServerConnInfo *node = runtime->servers;
        while (node) {
            (void)ns_server_conn_available_locked(runtime, node, now);
            node = node->next;
        }
        pthread_mutex_unlock(&runtime->servers_mu);
        ns_ticket_record_prune(runtime, now);
        if (runtime->persist && now - last_snapshot >= 60) {
            ns_persist_request_flush(runtime->persist, true);
            last_snapshot = now;
        }
        struct timespec ts;
        ts.tv_sec = 1;
        ts.tv_nsec = 0;
        nanosleep(&ts, NULL);
    }
    return NULL;
}

static NsServerConnInfo *ns_runtime_get_server_conn(NsRuntime *runtime, uint64_t server_id) {
    pthread_mutex_lock(&runtime->servers_mu);
    NsServerConnInfo *node = ns_runtime_find_server(runtime, server_id);
    NsServerConnInfo *result = NULL;
    if (node) {
        uint64_t now = ns_now_seconds();
        if (ns_server_conn_available_locked(runtime, node, now)) {
            result = node;
        }
    }
    pthread_mutex_unlock(&runtime->servers_mu);
    return result;
}

static void ns_request_ss_list_files(NsRuntime *runtime, NsConn *conn, uint64_t server_id) {
    (void)runtime;
    uint8_t corr[16];
    ns_generate_corr_id(corr);
    Nfs__SsListFilesReq req = NFS__SS_LIST_FILES_REQ__INIT;
    req.server_id = server_id;
    ns_conn_send_message(conn, corr, NS_OPCODE_SS_LIST_FILES, NS_FLAG_REQ,
                        (ProtobufCMessage *)&req, NULL, 0, server_id);
}

static void ns_conn_destroy(NsConn *conn) {
    if (!conn) {
        return;
    }
    NsSendBuffer *buf = conn->send_head;
    while (buf) {
        NsSendBuffer *next = buf->next;
        free(buf->data);
        free(buf);
        buf = next;
    }
    if (conn->fd >= 0) {
        close(conn->fd);
        conn->fd = -1;
    }
    ns_frame_reader_reset(&conn->reader);
    free(conn);
}

static uint32_t ns_conn_event_mask(NsConn *conn) {
    uint32_t events = EPOLLIN | EPOLLRDHUP;
    if (conn->send_head) {
        events |= EPOLLOUT;
    }
    return events;
}

static void ns_conn_update_events(NsConn *conn) {
    if (!conn || !conn->worker) {
        return;
    }
    struct epoll_event ev;
    memset(&ev, 0, sizeof(ev));
    ev.events = ns_conn_event_mask(conn);
    ev.data.ptr = conn;
    if (epoll_ctl(conn->worker->epoll_fd, EPOLL_CTL_MOD, conn->fd, &ev) != 0) {
        NS_LOG_ERROR(conn->worker->runtime->logger, "epoll_ctl mod failed: %s", strerror(errno));
    }
}

static int ns_conn_flush_send(NsConn *conn) {
    while (conn->send_head) {
        NsSendBuffer *buf = conn->send_head;
        while (buf->sent < buf->len) {
            ssize_t n = write(conn->fd, buf->data + buf->sent, buf->len - buf->sent);
            if (n > 0) {
                buf->sent += (size_t)n;
            } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
                ns_conn_update_events(conn);
                return 0;
            } else if (n < 0 && errno == EINTR) {
                continue;
            } else {
                return -1;
            }
        }
        conn->send_head = buf->next;
        if (!conn->send_head) {
            conn->send_tail = NULL;
        }
        free(buf->data);
        free(buf);
    }
    ns_conn_update_events(conn);
    return 0;
}

static int ns_conn_queue_bytes(NsConn *conn, uint8_t *data, size_t len) {
    NsSendBuffer *buf = calloc(1, sizeof(*buf));
    if (!buf) {
        free(data);
        return -1;
    }
    buf->data = data;
    buf->len = len;
    if (!conn->send_head) {
        conn->send_head = conn->send_tail = buf;
    } else {
        conn->send_tail->next = buf;
        conn->send_tail = buf;
    }
    return ns_conn_flush_send(conn);
}

static int ns_conn_send_message(NsConn *conn, const uint8_t corr_id[16], uint16_t opcode,
                                uint16_t flags, ProtobufCMessage *message,
                                const Nfs__Status *status_hint, uint64_t file_id_hint,
                                uint64_t server_id_hint) {
    size_t payload_len = message ? protobuf_c_message_get_packed_size(message) : 0;
    size_t total_len = NS_FRAME_HEADER_LEN + payload_len;
    uint8_t *buf = malloc(total_len);
    if (!buf) {
        return -1;
    }
    buf[0] = 'N';
    buf[1] = 'F';
    buf[2] = 'S';
    buf[3] = '1';
    buf[4] = 1;
    buf[5] = NS_FRAME_HEADER_LEN;
    uint16_t opcode_le = TO_LE16(opcode);
    uint16_t flags_le = TO_LE16(flags);
    memcpy(buf + 6, &opcode_le, sizeof(opcode_le));
    memcpy(buf + 8, &flags_le, sizeof(flags_le));
    if (corr_id) {
        memcpy(buf + 10, corr_id, 16);
    } else {
        memset(buf + 10, 0, 16);
    }
    uint32_t payload_le = TO_LE32((uint32_t)payload_len);
    memcpy(buf + 26, &payload_le, sizeof(payload_le));
    if (payload_len > 0 && message) {
        protobuf_c_message_pack(message, buf + NS_FRAME_HEADER_LEN);
    }
    NsRuntime *runtime = (conn && conn->worker) ? conn->worker->runtime : NULL;
    if (runtime && runtime->verbose_debug && payload_len > 0) {
        ns_log_payload_hex(runtime, opcode, buf + NS_FRAME_HEADER_LEN, payload_len);
    }
    char corr_buf[37];
    ns_corr_to_string(corr_id ? corr_id : (uint8_t[16]){0}, corr_buf);
    int rc = ns_conn_queue_bytes(conn, buf, total_len);
    if (runtime) {
        uint32_t status_code = status_hint ? status_hint->error_code : NS_STATUS_UNKNOWN;
        ns_runtime_log_frame(runtime, conn, corr_id, opcode, flags, "TX", status_code,
                             file_id_hint, server_id_hint);
    }
    return rc;
}

static int ns_send_client_response_ex(NsConn *conn, const NsFrameHeader *req_hdr, uint16_t opcode,
                                      ProtobufCMessage *message, const Nfs__Status *status,
                                      uint64_t file_id_hint, uint64_t server_id_hint) {
    uint16_t flags = NS_FLAG_RESP;
    if (status && status->error_code != NS_ERR_OK) {
        flags |= NS_FLAG_ERROR;
    }
    const uint8_t *corr_id = req_hdr ? req_hdr->corr_id : NULL;
    return ns_conn_send_message(conn, corr_id, opcode, flags, message, status,
                                file_id_hint, server_id_hint);
}

static int ns_send_client_response(NsConn *conn, const NsFrameHeader *req_hdr, uint16_t opcode,
                                   ProtobufCMessage *message, const Nfs__Status *status) {
    return ns_send_client_response_ex(conn, req_hdr, opcode, message, status, 0, 0);
}

static int ns_set_nonblocking(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0) {
        return -1;
    }
    if (fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) {
        return -1;
    }
    return 0;
}

static int ns_create_listener(uint16_t port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        return -1;
    }
    int yes = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));
#ifdef SO_REUSEPORT
    setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &yes, sizeof(yes));
#endif
    struct sockaddr_in addr = {
        .sin_family = AF_INET,
        .sin_addr.s_addr = htonl(INADDR_ANY),
        .sin_port = htons(port),
    };
    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        close(fd);
        return -1;
    }
    if (ns_set_nonblocking(fd) != 0) {
        close(fd);
        return -1;
    }
    if (listen(fd, 128) != 0) {
        close(fd);
        return -1;
    }
    return fd;
}

static NsConn *ns_conn_create(int fd, NsConnType type) {
    NsConn *conn = calloc(1, sizeof(*conn));
    if (!conn) {
        return NULL;
    }
    conn->fd = fd;
    conn->type = type;
    ns_frame_reader_init(&conn->reader);
    return conn;
}

static void ns_worker_queue_push(NsWorker *worker, NsWorkItem *item) {
    pthread_mutex_lock(&worker->queue_mu);
    if (!worker->queue_tail) {
        worker->queue_head = worker->queue_tail = item;
    } else {
        worker->queue_tail->next = item;
        worker->queue_tail = item;
    }
    pthread_mutex_unlock(&worker->queue_mu);
    uint64_t one = 1;
    ssize_t rc = write(worker->event_fd, &one, sizeof(one));
    (void)rc;
}

static void ns_worker_attach_conn(NsWorker *worker, NsConn *conn) {
    conn->worker = worker;
    conn->next = NULL;
    conn->prev = worker->conn_tail;
    if (worker->conn_tail) {
        worker->conn_tail->next = conn;
    } else {
        worker->conn_head = conn;
    }
    worker->conn_tail = conn;
    struct epoll_event ev;
    memset(&ev, 0, sizeof(ev));
    ev.events = EPOLLIN | EPOLLRDHUP;
    ev.data.ptr = conn;
    if (epoll_ctl(worker->epoll_fd, EPOLL_CTL_ADD, conn->fd, &ev) != 0) {
        NS_LOG_ERROR(worker->runtime->logger, "epoll_ctl add failed: %s", strerror(errno));
        ns_conn_destroy(conn);
        return;
    }
    atomic_fetch_add_explicit(&worker->conn_count, 1, memory_order_relaxed);
}

static void ns_worker_detach_conn(NsWorker *worker, NsConn *conn, const char *reason) {
    if (!conn) {
        return;
    }
    epoll_ctl(worker->epoll_fd, EPOLL_CTL_DEL, conn->fd, NULL);
    if (conn->prev) {
        conn->prev->next = conn->next;
    } else {
        worker->conn_head = conn->next;
    }
    if (conn->next) {
        conn->next->prev = conn->prev;
    } else {
        worker->conn_tail = conn->prev;
    }
    size_t prev = atomic_load_explicit(&worker->conn_count, memory_order_relaxed);
    while (prev > 0 &&
           !atomic_compare_exchange_weak_explicit(&worker->conn_count, &prev, prev - 1,
                                                  memory_order_relaxed, memory_order_relaxed)) {
        if (prev == 0) {
            break;
        }
    }
    if (conn->worker && conn->worker->runtime) {
        if (conn->type == NS_CONN_SS) {
            ns_runtime_remove_server_conn(conn->worker->runtime, conn->u.ss.server_id, conn);
        } else if (conn->type == NS_CONN_CLIENT) {
            ns_runtime_clear_active_user(conn->worker->runtime, conn->u.client.user_id, conn);
            ns_exec_cancel_for_conn(conn->worker->runtime, conn);
        }
        if (conn->type == NS_CONN_CLIENT || conn->type == NS_CONN_SS) {
            NS_LOG_INFO(conn->worker->runtime->logger,
                        "Closing %s connection %s:%u fd=%d (%s)",
                        conn->type == NS_CONN_CLIENT ? "client" : "storage server",
                        conn->peer_addr[0] ? conn->peer_addr : "unknown",
                        conn->peer_port,
                        conn->fd,
                        reason ? reason : "shutdown");
        }
    }
    ns_conn_destroy(conn);
}

static int ns_worker_handle_frame(void *user, const NsFrameHeader *hdr, const uint8_t *payload) {
    NsConn *conn = user;
    if (hdr) {
        ns_runtime_log_frame(conn->worker->runtime, conn, hdr->corr_id, hdr->opcode,
                             hdr->flags, "RX", NS_STATUS_UNKNOWN, 0, 0);
    }
    if (conn->type == NS_CONN_CLIENT) {
        return ns_handle_client_frame(conn, hdr, payload);
    } else if (conn->type == NS_CONN_SS) {
        return ns_handle_ss_frame(conn, hdr, payload);
    }
    return -1;
}

static int ns_conn_on_readable(NsConn *conn) {
    uint8_t buf[4096];
    while (true) {
        ssize_t n = read(conn->fd, buf, sizeof(buf));
        if (n > 0) {
            if (ns_frame_reader_feed(&conn->reader, buf, (size_t)n,
                                     ns_worker_handle_frame, conn,
                                     conn->worker->runtime->logger) != 0) {
                NS_LOG_ERROR(conn->worker->runtime->logger,
                             "Read parse failure fd=%d peer=%s:%u", conn->fd, conn->peer_addr,
                             conn->peer_port);
                return -1;
            }
        } else if (n == 0) {
            NS_LOG_INFO(conn->worker->runtime->logger,
                        "Peer closed fd=%d peer=%s:%u", conn->fd, conn->peer_addr, conn->peer_port);
            return -1;
        } else {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                break;
            }
            if (errno == EINTR) {
                continue;
            }
            NS_LOG_ERROR(conn->worker->runtime->logger, "Read error fd=%d peer=%s:%u err=%s",
                         conn->fd, conn->peer_addr, conn->peer_port, strerror(errno));
            return -1;
        }
    }
    return 0;
}

static void ns_worker_handle_conn_event(NsWorker *worker, NsConn *conn, uint32_t events) {
    if (events & (EPOLLERR | EPOLLHUP | EPOLLRDHUP)) {
        NS_LOG_WARN(worker->runtime->logger,
                    "Epoll event close fd=%d peer=%s:%u events=0x%x",
                    conn->fd, conn->peer_addr, conn->peer_port, events);
        ns_worker_detach_conn(worker, conn, "epoll error");
        return;
    }
    if (events & EPOLLIN) {
        if (ns_conn_on_readable(conn) != 0) {
            ns_worker_detach_conn(worker, conn, "read failure");
            return;
        }
    }
    if ((events & EPOLLOUT) && conn->send_head) {
        if (ns_conn_flush_send(conn) != 0) {
            ns_worker_detach_conn(worker, conn, "write failure");
            return;
        }
    }
    if (conn->closing && !conn->send_head) {
        ns_worker_detach_conn(worker, conn, "graceful close");
    }
}

static void ns_worker_process_queue(NsWorker *worker) {
    NsWorkItem *items = NULL;
    pthread_mutex_lock(&worker->queue_mu);
    items = worker->queue_head;
    worker->queue_head = worker->queue_tail = NULL;
    pthread_mutex_unlock(&worker->queue_mu);
    while (items) {
        NsWorkItem *next = items->next;
        if (items->cmd == NS_WORK_CMD_ADD_CONN) {
            if (items->conn) {
                ns_worker_attach_conn(worker, items->conn);
            }
        } else if (items->cmd == NS_WORK_CMD_SHUTDOWN) {
            worker->should_stop = true;
        } else if (items->cmd == NS_WORK_CMD_SEND_BYTES) {
            if (items->conn && items->send_buf && items->send_len) {
                if (ns_conn_queue_bytes(items->conn, items->send_buf, items->send_len) != 0) {
                    NS_LOG_WARN(worker->runtime->logger,
                                "Send bytes failed fd=%d peer=%s:%u",
                                items->conn->fd, items->conn->peer_addr, items->conn->peer_port);
                    free(items->send_buf);
                }
            } else if (items->send_buf) {
                free(items->send_buf);
            }
        }
        free(items);
        items = next;
    }
}

static void *ns_worker_thread_main(void *arg) {
    NsWorker *worker = arg;
    struct epoll_event events[NS_MAX_EVENTS];
    while (true) {
        int n = epoll_wait(worker->epoll_fd, events, NS_MAX_EVENTS, 500);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            break;
        }
        if (n == 0) {
            // timeout
        }
        if (n > 0) {
            for (int i = 0; i < n; ++i) {
                if (events[i].data.ptr == NULL) {
                    uint64_t value;
                    ssize_t rc = read(worker->event_fd, &value, sizeof(value));
                    (void)rc;
                    ns_worker_process_queue(worker);
                } else {
                    NsConn *conn = events[i].data.ptr;
                    ns_worker_handle_conn_event(worker, conn, events[i].events);
                }
            }
        }
        if (worker->should_stop &&
            atomic_load_explicit(&worker->conn_count, memory_order_relaxed) == 0) {
            break;
        }
    }
    NsConn *conn = worker->conn_head;
    while (conn) {
        NsConn *next = conn->next;
        ns_conn_destroy(conn);
        conn = next;
    }
    return NULL;
}

static int ns_worker_init(NsWorker *worker, struct NsRuntime *runtime, NsConnType type, int id) {
    memset(worker, 0, sizeof(*worker));
    worker->runtime = runtime;
    worker->type = type;
    worker->id = id;
    worker->epoll_fd = epoll_create1(EPOLL_CLOEXEC);
    if (worker->epoll_fd < 0) {
        return -1;
    }
    worker->event_fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (worker->event_fd < 0) {
        close(worker->epoll_fd);
        return -1;
    }
    if (pthread_mutex_init(&worker->queue_mu, NULL) != 0) {
        close(worker->event_fd);
        close(worker->epoll_fd);
        return -1;
    }
    struct epoll_event ev;
    memset(&ev, 0, sizeof(ev));
    ev.events = EPOLLIN;
    ev.data.ptr = NULL;
    if (epoll_ctl(worker->epoll_fd, EPOLL_CTL_ADD, worker->event_fd, &ev) != 0) {
        pthread_mutex_destroy(&worker->queue_mu);
        close(worker->event_fd);
        close(worker->epoll_fd);
        return -1;
    }
    if (pthread_create(&worker->thread, NULL, ns_worker_thread_main, worker) != 0) {
        epoll_ctl(worker->epoll_fd, EPOLL_CTL_DEL, worker->event_fd, NULL);
        pthread_mutex_destroy(&worker->queue_mu);
        close(worker->event_fd);
        close(worker->epoll_fd);
        return -1;
    }
    return 0;
}

static void ns_worker_shutdown(NsWorker *worker) {
    if (!worker) {
        return;
    }
    NsWorkItem *item = calloc(1, sizeof(*item));
    if (item) {
        item->cmd = NS_WORK_CMD_SHUTDOWN;
        ns_worker_queue_push(worker, item);
    } else {
        worker->should_stop = true;
        uint64_t one = 1;
        ssize_t rc = write(worker->event_fd, &one, sizeof(one));
        (void)rc;
    }
    pthread_join(worker->thread, NULL);
    epoll_ctl(worker->epoll_fd, EPOLL_CTL_DEL, worker->event_fd, NULL);
    close(worker->event_fd);
    close(worker->epoll_fd);
    pthread_mutex_destroy(&worker->queue_mu);
}

static int ns_worker_pool_init(NsWorkerPool *pool, NsRuntime *runtime, NsConnType type, size_t count) {
    memset(pool, 0, sizeof(*pool));
    pool->worker_count = count;
    pool->threshold = 2;
    if (pthread_mutex_init(&pool->lb_mu, NULL) != 0) {
        return -1;
    }
    pool->workers = calloc(count, sizeof(NsWorker));
    if (!pool->workers) {
        pthread_mutex_destroy(&pool->lb_mu);
        return -1;
    }
    for (size_t i = 0; i < count; ++i) {
        if (ns_worker_init(&pool->workers[i], runtime, type, (int)i) != 0) {
            for (size_t j = 0; j < i; ++j) {
                ns_worker_shutdown(&pool->workers[j]);
            }
            free(pool->workers);
            pthread_mutex_destroy(&pool->lb_mu);
            return -1;
        }
    }
    return 0;
}

static void ns_worker_pool_shutdown(NsWorkerPool *pool) {
    if (!pool || !pool->workers) {
        return;
    }
    for (size_t i = 0; i < pool->worker_count; ++i) {
        ns_worker_shutdown(&pool->workers[i]);
    }
    free(pool->workers);
    pthread_mutex_destroy(&pool->lb_mu);
    pool->workers = NULL;
    pool->worker_count = 0;
}

static NsWorker *ns_worker_pool_pick(NsWorkerPool *pool) {
    if (!pool || pool->worker_count == 0) {
        return NULL;
    }
    pthread_mutex_lock(&pool->lb_mu);
    size_t start = pool->next_index;
    NsWorker *selected = NULL;
    for (size_t i = 0; i < pool->worker_count; ++i) {
        size_t idx = (start + i) % pool->worker_count;
        NsWorker *candidate = &pool->workers[idx];
        size_t load = atomic_load_explicit(&candidate->conn_count, memory_order_relaxed);
        if (load < pool->threshold) {
            selected = candidate;
            pool->next_index = (idx + 1) % pool->worker_count;
            break;
        }
    }
    if (!selected) {
        pool->threshold *= 2;
        selected = &pool->workers[pool->next_index];
        pool->next_index = (pool->next_index + 1) % pool->worker_count;
    }
    pthread_mutex_unlock(&pool->lb_mu);
    return selected;
}

static int ns_worker_pool_add_conn(NsWorkerPool *pool, NsConn *conn) {
    NsWorker *worker = ns_worker_pool_pick(pool);
    if (!worker) {
        return -1;
    }
    NsWorkItem *item = calloc(1, sizeof(*item));
    if (!item) {
        return -1;
    }
    item->cmd = NS_WORK_CMD_ADD_CONN;
    item->conn = conn;
    ns_worker_queue_push(worker, item);
    return 0;
}

static void ns_send_not_implemented(NsConn *conn, const NsFrameHeader *hdr) {
    Nfs__Status status;
    ns_status_set(&status, NULL, 0, NS_ERR_NOT_IMPLEMENTED, NULL);
    ns_send_client_response(conn, hdr, hdr ? hdr->opcode : 0, NULL, &status);
}

static void ns_handle_register(NsConn *conn, const NsFrameHeader *hdr, const uint8_t *payload) {
    NsRuntime *runtime = NS_RUNTIME_FROM_CONN(conn);
    Nfs__RegisterResp resp = NFS__REGISTER_RESP__INIT;
    Nfs__Status status;
    char status_msg[256];
    resp.status = &status;
    if (!payload || hdr->payload_len == 0) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_BAD_REQUEST, "Missing payload");
        ns_send_client_response(conn, hdr, NS_OPCODE_REGISTER, (ProtobufCMessage *)&resp, &status);
        return;
    }
    Nfs__RegisterReq *req = nfs__register_req__unpack(NULL, hdr->payload_len, payload);
    if (!req || !ns_validate_username(req->username)) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_BAD_REQUEST, "Invalid username");
        ns_send_client_response(conn, hdr, NS_OPCODE_REGISTER, (ProtobufCMessage *)&resp, &status);
        if (req) {
            nfs__register_req__free_unpacked(req, NULL);
        }
        return;
    }
    NsUser *user = NULL;
    pthread_rwlock_wrlock(&runtime->state_lock);
    NsUser *existing = ns_state_get_user_by_name(runtime->state, req->username);
    if (!existing) {
        user = ns_state_add_user(runtime->state, runtime->state->next_user_id, req->username);
    }
    pthread_rwlock_unlock(&runtime->state_lock);
    if (existing || !user) {
        uint32_t code = existing ? NS_ERR_NAME_EXISTS : NS_ERR_INTERNAL;
        ns_status_set(&status, status_msg, sizeof(status_msg), code,
                      existing ? "Username already exists" : "Unable to create user");
        ns_send_client_response(conn, hdr, NS_OPCODE_REGISTER, (ProtobufCMessage *)&resp, &status);
        nfs__register_req__free_unpacked(req, NULL);
        return;
    }
    NsJournalEntry entry = {0};
    entry.op = NS_JOURNAL_OP_ADD_USER;
    entry.data.add_user.user_id = user->user_id;
    snprintf(entry.data.add_user.username, sizeof(entry.data.add_user.username), "%s", user->username);
    ns_persist_append_entry(runtime->persist, &entry);

    resp.user_id = user->user_id;
    ns_status_ok(&status);
    ns_send_client_response(conn, hdr, NS_OPCODE_REGISTER, (ProtobufCMessage *)&resp, &status);
    nfs__register_req__free_unpacked(req, NULL);
}

static void ns_handle_login(NsConn *conn, const NsFrameHeader *hdr, const uint8_t *payload) {
    NsRuntime *runtime = NS_RUNTIME_FROM_CONN(conn);
    Nfs__LoginResp resp = NFS__LOGIN_RESP__INIT;
    Nfs__Status status;
    char status_msg[256];
    resp.status = &status;
    if (!payload || hdr->payload_len == 0) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_BAD_REQUEST, "Missing payload");
        ns_send_client_response(conn, hdr, NS_OPCODE_LOGIN, (ProtobufCMessage *)&resp, &status);
        return;
    }
    Nfs__LoginReq *req = nfs__login_req__unpack(NULL, hdr->payload_len, payload);
    if (!req || !ns_validate_username(req->username)) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_BAD_REQUEST, "Invalid username");
        ns_send_client_response(conn, hdr, NS_OPCODE_LOGIN, (ProtobufCMessage *)&resp, &status);
        if (req) {
            nfs__login_req__free_unpacked(req, NULL);
        }
        return;
    }
    NsUser *user = NULL;
    pthread_rwlock_rdlock(&runtime->state_lock);
    user = ns_state_get_user_by_name(runtime->state, req->username);
    pthread_rwlock_unlock(&runtime->state_lock);
    if (!user) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_NOT_FOUND, "Unknown user");
        ns_send_client_response(conn, hdr, NS_OPCODE_LOGIN, (ProtobufCMessage *)&resp, &status);
        nfs__login_req__free_unpacked(req, NULL);
        return;
    }
    bool conflict = false;
    bool slot_error = false;
    char conflict_addr[INET_ADDRSTRLEN];
    uint16_t conflict_port = 0;
    pthread_mutex_lock(&runtime->active_users_mu);
    NsActiveUser *slot = ns_ht_get_u64(&runtime->active_users, user->user_id);
    if (slot && slot->conn && slot->conn != conn) {
        conflict = true;
        snprintf(conflict_addr, sizeof(conflict_addr), "%s",
                 slot->conn->peer_addr[0] ? slot->conn->peer_addr : "unknown");
        conflict_port = slot->conn->peer_port;
    } else {
        if (!slot) {
            slot = calloc(1, sizeof(*slot));
            if (!slot) {
                slot_error = true;
            } else {
                slot->user_id = user->user_id;
                if (!ns_ht_put_u64(&runtime->active_users, slot->user_id, slot)) {
                    free(slot);
                    slot = NULL;
                    slot_error = true;
                }
            }
        }
        if (!slot_error && slot) {
            slot->conn = conn;
        }
    }
    pthread_mutex_unlock(&runtime->active_users_mu);
    if (conflict) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_ALREADY_LOGGED_IN,
                      "User already logged in from %s:%u", conflict_addr, conflict_port);
        ns_send_client_response(conn, hdr, NS_OPCODE_LOGIN, (ProtobufCMessage *)&resp, &status);
        nfs__login_req__free_unpacked(req, NULL);
        return;
    }
    if (slot_error) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_INTERNAL, "Unable to register session");
        ns_send_client_response(conn, hdr, NS_OPCODE_LOGIN, (ProtobufCMessage *)&resp, &status);
        nfs__login_req__free_unpacked(req, NULL);
        return;
    }
    if (conn->u.client.logged_in && conn->u.client.user_id != user->user_id) {
        ns_client_logout(conn);
    }
    uint64_t now = ns_now_seconds();
    conn->u.client.logged_in = true;
    conn->u.client.user_id = user->user_id;
    snprintf(conn->u.client.username, sizeof(conn->u.client.username), "%s", user->username);
    conn->u.client.login_time = now;
    conn->u.client.login_expires = now + NS_SESSION_TIMEOUT_SECONDS;

    resp.user_id = user->user_id;
    resp.expires_unix = (int64_t)conn->u.client.login_expires;
    ns_status_ok(&status);
    ns_send_client_response(conn, hdr, NS_OPCODE_LOGIN, (ProtobufCMessage *)&resp, &status);
    nfs__login_req__free_unpacked(req, NULL);
}

static void ns_handle_disconnect(NsConn *conn, const NsFrameHeader *hdr) {
    Nfs__Status status;
    ns_status_ok(&status);
    ns_client_logout(conn);
    ns_send_client_response(conn, hdr, NS_OPCODE_DISCONNECT, NULL, &status);
    conn->closing = true;
}

static void ns_handle_view(NsConn *conn, const NsFrameHeader *hdr, const uint8_t *payload) {
    NsRuntime *runtime = NS_RUNTIME_FROM_CONN(conn);
    Nfs__ViewResp resp = NFS__VIEW_RESP__INIT;
    Nfs__Status status;
    char status_msg[256];
    resp.status = &status;
    uint32_t err = ns_client_check_session(conn, status_msg, sizeof(status_msg));
    if (err != NS_ERR_OK) {
        ns_status_set(&status, status_msg, sizeof(status_msg), err, "%s", status_msg);
        ns_send_client_response(conn, hdr, NS_OPCODE_VIEW, (ProtobufCMessage *)&resp, &status);
        return;
    }
    Nfs__ViewReq *req = NULL;
    if (payload && hdr->payload_len > 0) {
        req = nfs__view_req__unpack(NULL, hdr->payload_len, payload);
    }
    uint32_t flags = req ? req->view_flags : 0;
    bool view_all = (flags & 0x1) != 0;
    bool view_long = (flags & 0x2) != 0;

    NsSummaryCopy *copies = NULL;
    Nfs__FileSummary **file_ptrs = NULL;
    size_t file_count = 0;
    bool failure = false;
    pthread_rwlock_rdlock(&runtime->state_lock);
    size_t total = runtime->state->files.len;
    if (total > 0) {
        copies = calloc(total, sizeof(NsSummaryCopy));
        file_ptrs = calloc(total, sizeof(Nfs__FileSummary *));
    }
    if ((total > 0 && (!copies || !file_ptrs))) {
        failure = true;
    } else {
        for (size_t i = 0; !failure && i < runtime->state->files.len; ++i) {
            NsFile *file = runtime->state->files.items[i];
            bool include = view_all;
            if (!include) {
                include = (file->owner_user_id == conn->u.client.user_id) ||
                          ns_state_user_can_read(runtime->state, file->file_id,
                                                 conn->u.client.user_id);
            }
            if (!include) {
                continue;
            }
            NsSummaryCopy *copy = &copies[file_count];
            ns_summary_copy_init(copy);
            if (view_long) {
                if (ns_summary_copy_from_file(file, copy) != 0) {
                    failure = true;
                    break;
                }
            } else {
                copy->proto.file_id = file->file_id;
                copy->filename = ns_runtime_strdup(file->filename ? file->filename : "");
                copy->owner = ns_runtime_strdup(
                    file->owner_username ? file->owner_username : "");
                if (!copy->filename || !copy->owner) {
                    failure = true;
                    break;
                }
                copy->proto.filename = copy->filename;
                copy->proto.owner = copy->owner;
            }
            file_ptrs[file_count] = &copy->proto;
            file_count++;
        }
    }
    pthread_rwlock_unlock(&runtime->state_lock);

    if (failure) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_INTERNAL,
                      "Unable to build view response");
        resp.files = NULL;
        resp.n_files = 0;
    } else {
        resp.n_files = file_count;
        resp.files = file_ptrs;
        ns_status_ok(&status);
    }
    ns_send_client_response(conn, hdr, NS_OPCODE_VIEW, (ProtobufCMessage *)&resp, &status);
    if (copies) {
        for (size_t i = 0; i < file_count; ++i) {
            ns_summary_copy_free(&copies[i]);
        }
    }
    free(copies);
    free(file_ptrs);
    if (req) {
        nfs__view_req__free_unpacked(req, NULL);
    }
}

static void ns_handle_list_users(NsConn *conn, const NsFrameHeader *hdr, const uint8_t *payload) {
    (void)payload;
    NsRuntime *runtime = NS_RUNTIME_FROM_CONN(conn);
    Nfs__ListUsersResp resp = NFS__LIST_USERS_RESP__INIT;
    Nfs__Status status;
    char status_msg[256];
    resp.status = &status;
    uint32_t err = ns_client_check_session(conn, status_msg, sizeof(status_msg));
    if (err != NS_ERR_OK) {
        ns_status_set(&status, status_msg, sizeof(status_msg), err, "%s", status_msg);
        ns_send_client_response(conn, hdr, NS_OPCODE_LIST_USERS, (ProtobufCMessage *)&resp, &status);
        return;
    }
    pthread_rwlock_rdlock(&runtime->state_lock);
    size_t total = runtime->state->users.len;
    Nfs__UserSummary *storage = NULL;
    Nfs__UserSummary **ptrs = NULL;
    bool failure = false;
    if (total > 0) {
        storage = calloc(total, sizeof(Nfs__UserSummary));
        ptrs = calloc(total, sizeof(Nfs__UserSummary *));
        if (!storage || !ptrs) {
            failure = true;
        }
    }
    for (size_t i = 0; !failure && i < total; ++i) {
        NsUser *user = runtime->state->users.items[i];
        Nfs__UserSummary *summary = &storage[i];
        nfs__user_summary__init(summary);
        summary->user_id = user->user_id;
        summary->username = ns_runtime_strdup(user->username);
        if (!summary->username) {
            failure = true;
            break;
        }
        ptrs[i] = summary;
    }
    pthread_rwlock_unlock(&runtime->state_lock);

    if (failure) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_INTERNAL,
                      "Unable to list users");
        resp.n_users = 0;
        resp.users = NULL;
    } else {
        resp.n_users = total;
        resp.users = ptrs;
        ns_status_ok(&status);
    }
    ns_send_client_response(conn, hdr, NS_OPCODE_LIST_USERS, (ProtobufCMessage *)&resp, &status);
    if (storage) {
        for (size_t i = 0; i < total; ++i) {
            free(storage[i].username);
        }
    }
    free(ptrs);
    free(storage);
}

static void ns_handle_info(NsConn *conn, const NsFrameHeader *hdr, const uint8_t *payload) {
    NsRuntime *runtime = NS_RUNTIME_FROM_CONN(conn);
    Nfs__InfoResp resp = NFS__INFO_RESP__INIT;
    Nfs__Status status;
    char status_msg[256];
    resp.status = &status;
    uint32_t err = ns_client_check_session(conn, status_msg, sizeof(status_msg));
    if (err != NS_ERR_OK) {
        ns_status_set(&status, status_msg, sizeof(status_msg), err, "%s", status_msg);
        ns_send_client_response(conn, hdr, NS_OPCODE_INFO, (ProtobufCMessage *)&resp, &status);
        return;
    }
    if (!payload || hdr->payload_len == 0) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_BAD_REQUEST, "Missing payload");
        ns_send_client_response(conn, hdr, NS_OPCODE_INFO, (ProtobufCMessage *)&resp, &status);
        return;
    }
    Nfs__InfoReq *req = nfs__info_req__unpack(NULL, hdr->payload_len, payload);
    if (!req || !ns_validate_filename(req->filename)) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_BAD_REQUEST, "Invalid filename");
        ns_send_client_response(conn, hdr, NS_OPCODE_INFO, (ProtobufCMessage *)&resp, &status);
        if (req) {
            nfs__info_req__free_unpacked(req, NULL);
        }
        return;
    }

    pthread_rwlock_rdlock(&runtime->state_lock);
    NsFile *file = ns_state_get_file_by_name(runtime->state, req->filename);
    pthread_rwlock_unlock(&runtime->state_lock);

    if (!file) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_NOT_FOUND, "File not found");
        ns_send_client_response(conn, hdr, NS_OPCODE_INFO, (ProtobufCMessage *)&resp, &status);
        nfs__info_req__free_unpacked(req, NULL);
        return;
    }

    NsInfoCacheSnapshot snapshot;
    memset(&snapshot, 0, sizeof(snapshot));
    if (ns_info_cache_get(&runtime->info_cache, req->filename, &snapshot)) {
        resp.info = &snapshot.summary.proto;
        resp.readers = snapshot.readers;
        resp.n_readers = snapshot.n_readers;
        resp.writers = snapshot.writers;
        resp.n_writers = snapshot.n_writers;
        ns_status_ok(&status);
        ns_send_client_response_ex(conn, hdr, NS_OPCODE_INFO, (ProtobufCMessage *)&resp, &status,
                                   snapshot.summary.proto.file_id, 0);
        ns_info_cache_snapshot_free(&snapshot);
        nfs__info_req__free_unpacked(req, NULL);
        return;
    }

    NsStringArray readers = {0};
    NsStringArray writers = {0};
    NsSummaryCopy summary_copy;
    memset(&summary_copy, 0, sizeof(summary_copy));
    bool failure = false;

    pthread_rwlock_rdlock(&runtime->state_lock);
    file = ns_state_get_file_by_name(runtime->state, req->filename);
    if (file) {
        if (ns_summary_copy_from_file(file, &summary_copy) != 0) {
            failure = true;
        } else {
            NsUser *owner = ns_state_get_user_by_id(runtime->state, file->owner_user_id);
            if (owner) {
                failure = !ns_string_array_push(&readers, owner->username) ||
                          !ns_string_array_push(&writers, owner->username);
            }
            for (size_t i = 0; !failure && i < runtime->state->acls.len; ++i) {
                NsAccess *access = runtime->state->acls.items[i];
                if (access->file_id != file->file_id) {
                    continue;
                }
                NsUser *user = ns_state_get_user_by_id(runtime->state, access->user_id);
                if (!user) {
                    continue;
                }
                if (!ns_string_array_push(&readers, user->username)) {
                    failure = true;
                    break;
                }
                if (access->can_write && !ns_string_array_push(&writers, user->username)) {
                    failure = true;
                    break;
                }
            }
        }
    }
    pthread_rwlock_unlock(&runtime->state_lock);

    if (!file || failure) {
        ns_summary_copy_free(&summary_copy);
        ns_string_array_free(&readers);
        ns_string_array_free(&writers);
        uint32_t code = failure ? NS_ERR_INTERNAL : NS_ERR_NOT_FOUND;
        const char *msg = failure ? "Unable to fetch file info" : "File not found";
        ns_status_set(&status, status_msg, sizeof(status_msg), code, msg);
        ns_send_client_response(conn, hdr, NS_OPCODE_INFO, (ProtobufCMessage *)&resp, &status);
        nfs__info_req__free_unpacked(req, NULL);
        return;
    }

    char meta_msg[256];
    uint32_t meta_code = ns_request_file_metadata(runtime, hdr, summary_copy.proto.file_id,
                                                  meta_msg, sizeof(meta_msg));
    if (meta_code != NS_ERR_OK && meta_code != NS_ERR_SS_UNAVAILABLE) {
        NS_LOG_WARN(runtime->logger, "Metadata refresh failed: %s", meta_msg);
    } else if (meta_code == NS_ERR_OK) {
        ns_summary_copy_free(&summary_copy);
        ns_summary_copy_init(&summary_copy);
        pthread_rwlock_rdlock(&runtime->state_lock);
        file = ns_state_get_file_by_name(runtime->state, req->filename);
        int refresh_rc = (file && ns_summary_copy_from_file(file, &summary_copy) == 0) ? 0 : -1;
        pthread_rwlock_unlock(&runtime->state_lock);
        if (refresh_rc != 0) {
            ns_summary_copy_free(&summary_copy);
            ns_string_array_free(&readers);
            ns_string_array_free(&writers);
            ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_INTERNAL,
                          "Unable to refresh metadata");
            ns_send_client_response(conn, hdr, NS_OPCODE_INFO, (ProtobufCMessage *)&resp, &status);
            nfs__info_req__free_unpacked(req, NULL);
            return;
        }
    }

    ns_info_cache_store(&runtime->info_cache, req->filename, &summary_copy,
                        readers.items, readers.count, writers.items, writers.count);

    resp.info = &summary_copy.proto;
    resp.readers = readers.items;
    resp.n_readers = readers.count;
    resp.writers = writers.items;
    resp.n_writers = writers.count;
    ns_status_ok(&status);
    ns_send_client_response_ex(conn, hdr, NS_OPCODE_INFO, (ProtobufCMessage *)&resp, &status,
                               summary_copy.proto.file_id, 0);
    ns_summary_copy_free(&summary_copy);
    ns_string_array_free(&readers);
    ns_string_array_free(&writers);
    nfs__info_req__free_unpacked(req, NULL);
}

static void ns_handle_add_access(NsConn *conn, const NsFrameHeader *hdr, const uint8_t *payload) {
    NsRuntime *runtime = NS_RUNTIME_FROM_CONN(conn);
    Nfs__MutateAccessResp resp = NFS__MUTATE_ACCESS_RESP__INIT;
    Nfs__Status status;
    char status_msg[256];
    resp.status = &status;
    uint32_t err = ns_client_check_session(conn, status_msg, sizeof(status_msg));
    if (err != NS_ERR_OK) {
        ns_status_set(&status, status_msg, sizeof(status_msg), err, "%s", status_msg);
        ns_send_client_response(conn, hdr, NS_OPCODE_ADD_ACCESS, (ProtobufCMessage *)&resp, &status);
        return;
    }
    if (!payload || hdr->payload_len == 0) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_BAD_REQUEST, "Missing payload");
        ns_send_client_response(conn, hdr, NS_OPCODE_ADD_ACCESS, (ProtobufCMessage *)&resp, &status);
        return;
    }
    Nfs__AddAccessReq *req = nfs__add_access_req__unpack(NULL, hdr->payload_len, payload);
    if (!req || !ns_validate_filename(req->filename) || !ns_validate_username(req->target_user)) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_BAD_REQUEST, "Invalid arguments");
        ns_send_client_response(conn, hdr, NS_OPCODE_ADD_ACCESS, (ProtobufCMessage *)&resp, &status);
        if (req) {
            nfs__add_access_req__free_unpacked(req, NULL);
        }
        return;
    }
    pthread_rwlock_wrlock(&runtime->state_lock);
    NsFile *file = ns_state_get_file_by_name(runtime->state, req->filename);
    NsUser *target = ns_state_get_user_by_name(runtime->state, req->target_user);
    bool is_owner = file && file->owner_user_id == conn->u.client.user_id;
    bool updated = false;
    bool can_write = req->mode == NFS__ACCESS_MODE__WRITE;
    bool file_found = file != NULL;
    bool target_found = target != NULL;
    uint64_t file_id = file_found ? file->file_id : 0;
    uint64_t target_id = target_found ? target->user_id : 0;
    if (file && target && is_owner && target->user_id != file->owner_user_id) {
        if (ns_state_set_access(runtime->state, file->file_id, target->user_id, can_write)) {
            updated = true;
        }
    }
    pthread_rwlock_unlock(&runtime->state_lock);
    if (!file_found) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_NOT_FOUND, "File not found");
    } else if (!target_found) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_NOT_FOUND, "Target user not found");
    } else if (!is_owner) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_FORBIDDEN, "Only owner may modify access");
    } else if (!updated) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_INTERNAL, "Failed to update ACL");
    } else {
        ns_status_ok(&status);
        NsJournalEntry entry = {0};
        entry.op = NS_JOURNAL_OP_SET_ACL;
        entry.data.set_acl.file_id = file_id;
        entry.data.set_acl.user_id = target_id;
        entry.data.set_acl.can_write = can_write;
        ns_persist_append_entry(runtime->persist, &entry);
        ns_info_cache_invalidate(&runtime->info_cache, req->filename);
    }
    ns_send_client_response(conn, hdr, NS_OPCODE_ADD_ACCESS, (ProtobufCMessage *)&resp, &status);
    if (req) {
        nfs__add_access_req__free_unpacked(req, NULL);
    }
}

static void ns_handle_remove_access(NsConn *conn, const NsFrameHeader *hdr, const uint8_t *payload) {
    NsRuntime *runtime = NS_RUNTIME_FROM_CONN(conn);
    Nfs__MutateAccessResp resp = NFS__MUTATE_ACCESS_RESP__INIT;
    Nfs__Status status;
    char status_msg[256];
    resp.status = &status;
    uint32_t err = ns_client_check_session(conn, status_msg, sizeof(status_msg));
    if (err != NS_ERR_OK) {
        ns_status_set(&status, status_msg, sizeof(status_msg), err, "%s", status_msg);
        ns_send_client_response(conn, hdr, NS_OPCODE_REM_ACCESS, (ProtobufCMessage *)&resp, &status);
        return;
    }
    if (!payload || hdr->payload_len == 0) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_BAD_REQUEST, "Missing payload");
        ns_send_client_response(conn, hdr, NS_OPCODE_REM_ACCESS, (ProtobufCMessage *)&resp, &status);
        return;
    }
    Nfs__RemAccessReq *req = nfs__rem_access_req__unpack(NULL, hdr->payload_len, payload);
    if (!req || !ns_validate_filename(req->filename) || !ns_validate_username(req->target_user)) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_BAD_REQUEST, "Invalid arguments");
        ns_send_client_response(conn, hdr, NS_OPCODE_REM_ACCESS, (ProtobufCMessage *)&resp, &status);
        if (req) {
            nfs__rem_access_req__free_unpacked(req, NULL);
        }
        return;
    }
    bool removed = false;
    bool permitted = false;
    pthread_rwlock_wrlock(&runtime->state_lock);
    NsFile *file = ns_state_get_file_by_name(runtime->state, req->filename);
    NsUser *target = ns_state_get_user_by_name(runtime->state, req->target_user);
    bool file_found = file != NULL;
    bool target_found = target != NULL;
    uint64_t file_id = file_found ? file->file_id : 0;
    uint64_t target_id = target_found ? target->user_id : 0;
    if (file && target && file->owner_user_id == conn->u.client.user_id &&
        target->user_id != file->owner_user_id) {
        permitted = true;
        size_t before = runtime->state->acls.len;
        ns_state_remove_access(runtime->state, file->file_id, target->user_id);
        removed = (before != runtime->state->acls.len);
    }
    pthread_rwlock_unlock(&runtime->state_lock);
    if (!file_found) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_NOT_FOUND, "File not found");
    } else if (!target_found) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_NOT_FOUND, "Target user not found");
    } else if (!permitted) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_FORBIDDEN, "Only owner may modify access");
    } else {
        ns_status_ok(&status);
        if (removed) {
            NsJournalEntry entry = {0};
            entry.op = NS_JOURNAL_OP_REMOVE_ACL;
            entry.data.remove_acl.file_id = file_id;
            entry.data.remove_acl.user_id = target_id;
            ns_persist_append_entry(runtime->persist, &entry);
            ns_info_cache_invalidate(&runtime->info_cache, req->filename);
        }
    }
    ns_send_client_response(conn, hdr, NS_OPCODE_REM_ACCESS, (ProtobufCMessage *)&resp, &status);
    if (req) {
        nfs__rem_access_req__free_unpacked(req, NULL);
    }
}

static void ns_handle_exec(NsConn *conn, const NsFrameHeader *hdr, const uint8_t *payload) {
    NsRuntime *runtime = NS_RUNTIME_FROM_CONN(conn);
    Nfs__ExecResp resp = NFS__EXEC_RESP__INIT;
    Nfs__Status status;
    char status_msg[256];
    resp.status = &status;
    uint32_t err = ns_client_check_session(conn, status_msg, sizeof(status_msg));
    if (err != NS_ERR_OK) {
        ns_status_set(&status, status_msg, sizeof(status_msg), err, "%s", status_msg);
        ns_send_client_response(conn, hdr, NS_OPCODE_EXECUTE, (ProtobufCMessage *)&resp, &status);
        return;
    }
    if (!payload || hdr->payload_len == 0) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_BAD_REQUEST, "Missing payload");
        ns_send_client_response(conn, hdr, NS_OPCODE_EXECUTE, (ProtobufCMessage *)&resp, &status);
        return;
    }
    Nfs__ExecReq *req = nfs__exec_req__unpack(NULL, hdr->payload_len, payload);
    if (!req || !ns_validate_filename(req->filename)) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_BAD_REQUEST, "Invalid filename");
        ns_send_client_response(conn, hdr, NS_OPCODE_EXECUTE, (ProtobufCMessage *)&resp, &status);
        if (req) {
            nfs__exec_req__free_unpacked(req, NULL);
        }
        return;
    }
    NsFilePlacement placement;
    uint32_t code = ns_prepare_ticket(runtime, req->filename, conn->u.client.user_id, false, &placement,
                                      status_msg, sizeof(status_msg));
    if (code != NS_ERR_OK) {
        ns_status_set(&status, status_msg, sizeof(status_msg), code, status_msg);
        ns_send_client_response(conn, hdr, NS_OPCODE_EXECUTE, (ProtobufCMessage *)&resp, &status);
        nfs__exec_req__free_unpacked(req, NULL);
        return;
    }
    NsServerConnInfo *server_info = ns_runtime_get_server_conn(runtime, placement.server_id);
    if (!server_info || !server_info->conn) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_SS_UNAVAILABLE, "Storage server offline");
        ns_send_client_response(conn, hdr, NS_OPCODE_EXECUTE, (ProtobufCMessage *)&resp, &status);
        nfs__exec_req__free_unpacked(req, NULL);
        return;
    }
    uint8_t ss_corr_id[16];
    ns_generate_corr_id(ss_corr_id);
    NsExecContext *ctx = ns_exec_ctx_create(runtime, conn, hdr->corr_id, ss_corr_id);
    if (!ctx) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_INTERNAL, "Unable to allocate exec context");
        ns_send_client_response(conn, hdr, NS_OPCODE_EXECUTE, (ProtobufCMessage *)&resp, &status);
        nfs__exec_req__free_unpacked(req, NULL);
        return;
    }
    ctx->file_id = placement.file_id;
    ctx->server_id = placement.server_id;

    Nfs__SsFetchFileReq fetch = NFS__SS_FETCH_FILE_REQ__INIT;
    fetch.server_id = placement.server_id;
    fetch.file_id = placement.file_id;

    if (ns_enqueue_send(server_info->conn, ss_corr_id, NS_OPCODE_SS_FETCH_FILE, NS_FLAG_REQ,
                        (ProtobufCMessage *)&fetch, NULL, placement.file_id, placement.server_id) != 0) {
        NsExecContext *removed = ns_exec_ctx_pop(runtime, ss_corr_id);
        if (removed) {
            ns_exec_ctx_free(removed);
        }
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_SS_UNAVAILABLE, "Failed to reach storage server");
        ns_send_client_response(conn, hdr, NS_OPCODE_EXECUTE, (ProtobufCMessage *)&resp, &status);
        nfs__exec_req__free_unpacked(req, NULL);
        return;
    }
    nfs__exec_req__free_unpacked(req, NULL);
}
static void ns_handle_delete(NsConn *conn, const NsFrameHeader *hdr, const uint8_t *payload) {
    NsRuntime *runtime = NS_RUNTIME_FROM_CONN(conn);
    Nfs__DeleteResp resp = NFS__DELETE_RESP__INIT;
    Nfs__Status status;
    char status_msg[256];
    resp.status = &status;
    uint32_t err = ns_client_check_session(conn, status_msg, sizeof(status_msg));
    if (err != NS_ERR_OK) {
        ns_status_set(&status, status_msg, sizeof(status_msg), err, "%s", status_msg);
        ns_send_client_response(conn, hdr, NS_OPCODE_DELETE, (ProtobufCMessage *)&resp, &status);
        return;
    }
    if (!payload || hdr->payload_len == 0) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_BAD_REQUEST, "Missing payload");
        ns_send_client_response(conn, hdr, NS_OPCODE_DELETE, (ProtobufCMessage *)&resp, &status);
        return;
    }
    Nfs__DeleteReq *req = nfs__delete_req__unpack(NULL, hdr->payload_len, payload);
    if (!req || !ns_validate_filename(req->filename)) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_BAD_REQUEST, "Invalid filename");
        ns_send_client_response(conn, hdr, NS_OPCODE_DELETE, (ProtobufCMessage *)&resp, &status);
        if (req) {
            nfs__delete_req__free_unpacked(req, NULL);
        }
        return;
    }
    pthread_rwlock_wrlock(&runtime->state_lock);
    NsFile *file = ns_state_get_file_by_name(runtime->state, req->filename);
    if (!file) {
        pthread_rwlock_unlock(&runtime->state_lock);
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_NOT_FOUND, "File not found");
        ns_send_client_response(conn, hdr, NS_OPCODE_DELETE, (ProtobufCMessage *)&resp, &status);
        nfs__delete_req__free_unpacked(req, NULL);
        return;
    }
    if (file->owner_user_id != conn->u.client.user_id) {
        pthread_rwlock_unlock(&runtime->state_lock);
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_FORBIDDEN, "Only owner may delete");
        ns_send_client_response(conn, hdr, NS_OPCODE_DELETE, (ProtobufCMessage *)&resp, &status);
        nfs__delete_req__free_unpacked(req, NULL);
        return;
    }
    uint64_t file_id = file->file_id;
    pthread_rwlock_unlock(&runtime->state_lock);

    uint64_t server_id = 0;
    if (!ns_runtime_get_file_server_id(runtime, file_id, &server_id)) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_SS_UNAVAILABLE,
                      "Storage server unavailable");
        ns_send_client_response(conn, hdr, NS_OPCODE_DELETE, (ProtobufCMessage *)&resp, &status);
        nfs__delete_req__free_unpacked(req, NULL);
        return;
    }
    NsServerConnInfo *server_info = ns_runtime_get_server_conn(runtime, server_id);
    if (!server_info || !server_info->conn) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_SS_UNAVAILABLE, "Storage server unavailable");
        ns_send_client_response(conn, hdr, NS_OPCODE_DELETE, (ProtobufCMessage *)&resp, &status);
        nfs__delete_req__free_unpacked(req, NULL);
        return;
    }

    Nfs__SsDeleteReq ss_req = NFS__SS_DELETE_REQ__INIT;
    ss_req.server_id = server_id;
    ss_req.file_id = file_id;
    ss_req.filename = req->filename;

    NsRpcResult rpc;
    ns_rpc_result_init(&rpc);
    uint8_t ss_corr_id[16];
    ns_generate_corr_id(ss_corr_id);
    NsPendingRequest *pending = ns_pending_register(runtime, NS_OPCODE_SS_DELETE, &rpc, ss_corr_id,
                                                    server_id);
    if (!pending) {
        ns_rpc_result_destroy(&rpc);
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_INTERNAL, "Internal error");
        ns_send_client_response(conn, hdr, NS_OPCODE_DELETE, (ProtobufCMessage *)&resp, &status);
        nfs__delete_req__free_unpacked(req, NULL);
        return;
    }
    if (ns_enqueue_send(server_info->conn, ss_corr_id, NS_OPCODE_SS_DELETE, NS_FLAG_REQ,
                        (ProtobufCMessage *)&ss_req, NULL, file_id, server_id) != 0) {
        NsPendingRequest *removed = ns_pending_remove(runtime, ss_corr_id);
        if (removed) {
            free(removed);
        }
        ns_rpc_result_destroy(&rpc);
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_SS_UNAVAILABLE,
                      "Failed to reach storage server");
        ns_send_client_response(conn, hdr, NS_OPCODE_DELETE, (ProtobufCMessage *)&resp, &status);
        nfs__delete_req__free_unpacked(req, NULL);
        return;
    }
    uint32_t rpc_code = ns_rpc_result_wait(&rpc, 5000, status_msg, sizeof(status_msg));
    ns_rpc_result_destroy(&rpc);
    if (rpc_code != NS_ERR_OK) {
        NsPendingRequest *removed = ns_pending_remove(runtime, ss_corr_id);
        if (removed) {
            free(removed);
        }
        ns_status_set(&status, status_msg, sizeof(status_msg), rpc_code, status_msg);
        ns_send_client_response(conn, hdr, NS_OPCODE_DELETE, (ProtobufCMessage *)&resp, &status);
        nfs__delete_req__free_unpacked(req, NULL);
        return;
    }

    pthread_rwlock_wrlock(&runtime->state_lock);
    ns_state_remove_file(runtime->state, file_id);
    ns_state_clear_acls(runtime->state, file_id);
    pthread_rwlock_unlock(&runtime->state_lock);
    ns_runtime_clear_file_location(runtime, file_id);

    NsJournalEntry entry = {0};
    entry.op = NS_JOURNAL_OP_DELETE_FILE;
    entry.data.delete_file.file_id = file_id;
    ns_persist_append_entry(runtime->persist, &entry);
    ns_info_cache_invalidate(&runtime->info_cache, req->filename);

    ns_status_ok(&status);
    ns_send_client_response(conn, hdr, NS_OPCODE_DELETE, (ProtobufCMessage *)&resp, &status);
    nfs__delete_req__free_unpacked(req, NULL);
}

static void ns_handle_create(NsConn *conn, const NsFrameHeader *hdr, const uint8_t *payload) {
    NsRuntime *runtime = NS_RUNTIME_FROM_CONN(conn);
    Nfs__CreateResp resp = NFS__CREATE_RESP__INIT;
    Nfs__Status status;
    char status_msg[256];
    resp.status = &status;
    uint32_t err = ns_client_check_session(conn, status_msg, sizeof(status_msg));
    if (err != NS_ERR_OK) {
        ns_status_set(&status, status_msg, sizeof(status_msg), err, "%s", status_msg);
        ns_send_client_response(conn, hdr, NS_OPCODE_CREATE, (ProtobufCMessage *)&resp, &status);
        return;
    }
    if (!payload || hdr->payload_len == 0) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_BAD_REQUEST, "Missing payload");
        ns_send_client_response(conn, hdr, NS_OPCODE_CREATE, (ProtobufCMessage *)&resp, &status);
        return;
    }
    Nfs__CreateReq *req = nfs__create_req__unpack(NULL, hdr->payload_len, payload);
    if (!req || !ns_validate_filename(req->filename)) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_BAD_REQUEST, "Invalid filename");
        ns_send_client_response(conn, hdr, NS_OPCODE_CREATE, (ProtobufCMessage *)&resp, &status);
        if (req) {
            nfs__create_req__free_unpacked(req, NULL);
        }
        return;
    }
    pthread_rwlock_wrlock(&runtime->state_lock);
    NsFile *existing = ns_state_get_file_by_name(runtime->state, req->filename);
    if (existing) {
        pthread_rwlock_unlock(&runtime->state_lock);
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_NAME_EXISTS, "File exists");
        ns_send_client_response(conn, hdr, NS_OPCODE_CREATE, (ProtobufCMessage *)&resp, &status);
        nfs__create_req__free_unpacked(req, NULL);
        return;
    }
    uint64_t file_id = runtime->state->next_file_id++;
    pthread_rwlock_unlock(&runtime->state_lock);

    NsServerConnInfo *server_info = ns_runtime_pick_server(runtime);
    if (!server_info || !server_info->conn) {
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_SS_UNAVAILABLE, "No storage server");
        ns_send_client_response(conn, hdr, NS_OPCODE_CREATE, (ProtobufCMessage *)&resp, &status);
        nfs__create_req__free_unpacked(req, NULL);
        return;
    }

    Nfs__SsCreateReq ss_req = NFS__SS_CREATE_REQ__INIT;
    ss_req.server_id = server_info->server_id;
    ss_req.file_id = file_id;
    ss_req.filename = req->filename;
    ss_req.owner = conn->u.client.username;

    NsRpcResult rpc;
    ns_rpc_result_init(&rpc);
    uint8_t ss_corr_id[16];
    ns_generate_corr_id(ss_corr_id);
    NsPendingRequest *pending = ns_pending_register(runtime, NS_OPCODE_SS_CREATE, &rpc, ss_corr_id,
                                                    server_info->server_id);
    if (!pending) {
        ns_rpc_result_destroy(&rpc);
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_INTERNAL, "Internal error");
        ns_send_client_response(conn, hdr, NS_OPCODE_CREATE, (ProtobufCMessage *)&resp, &status);
        nfs__create_req__free_unpacked(req, NULL);
        return;
    }
    if (ns_enqueue_send(server_info->conn, ss_corr_id, NS_OPCODE_SS_CREATE, NS_FLAG_REQ,
                        (ProtobufCMessage *)&ss_req, NULL, file_id, server_info->server_id) != 0) {
        NsPendingRequest *removed = ns_pending_remove(runtime, ss_corr_id);
        if (removed) {
            free(removed);
        }
        ns_rpc_result_destroy(&rpc);
        ns_status_set(&status, status_msg, sizeof(status_msg), NS_ERR_SS_UNAVAILABLE,
                      "Failed to reach storage server");
        ns_send_client_response(conn, hdr, NS_OPCODE_CREATE, (ProtobufCMessage *)&resp, &status);
        nfs__create_req__free_unpacked(req, NULL);
        return;
    }
    uint32_t rpc_code = ns_rpc_result_wait(&rpc, 5000, status_msg, sizeof(status_msg));
    ns_rpc_result_destroy(&rpc);
    if (rpc_code != NS_ERR_OK) {
        NsPendingRequest *removed = ns_pending_remove(runtime, ss_corr_id);
        if (removed) {
            free(removed);
        }
        ns_status_set(&status, status_msg, sizeof(status_msg), rpc_code, status_msg);
        ns_send_client_response(conn, hdr, NS_OPCODE_CREATE, (ProtobufCMessage *)&resp, &status);
        nfs__create_req__free_unpacked(req, NULL);
        return;
    }

    pthread_rwlock_wrlock(&runtime->state_lock);
    NsFile *created = ns_state_add_file(runtime->state, file_id, req->filename, conn->u.client.user_id,
                                        conn->u.client.username);
    if (created) {
        ns_state_set_file_primary_server(created, server_info->server_id);
    }
    pthread_rwlock_unlock(&runtime->state_lock);
    if (!created) {
        pthread_rwlock_rdlock(&runtime->state_lock);
        NsFile *dup = ns_state_get_file_by_name(runtime->state, req->filename);
        pthread_rwlock_unlock(&runtime->state_lock);
        uint32_t code = dup ? NS_ERR_NAME_EXISTS : NS_ERR_INTERNAL;
        const char *msg = dup ? "File exists" : "Failed to record file";
        ns_runtime_send_delete_request(runtime, server_info, file_id, req->filename);
        ns_status_set(&status, status_msg, sizeof(status_msg), code, msg);
        ns_send_client_response(conn, hdr, NS_OPCODE_CREATE, (ProtobufCMessage *)&resp, &status);
        nfs__create_req__free_unpacked(req, NULL);
        return;
    }

    ns_runtime_set_file_location(runtime, file_id, server_info->server_id);

    NsJournalEntry entry = {0};
    entry.op = NS_JOURNAL_OP_ADD_FILE;
    entry.data.add_file.file_id = file_id;
    snprintf(entry.data.add_file.filename, sizeof(entry.data.add_file.filename), "%s", req->filename);
    entry.data.add_file.owner_user_id = conn->u.client.user_id;
    snprintf(entry.data.add_file.owner_username, sizeof(entry.data.add_file.owner_username), "%s",
             conn->u.client.username);
    ns_persist_append_entry(runtime->persist, &entry);

    resp.file_id = file_id;
    ns_status_ok(&status);
    ns_send_client_response(conn, hdr, NS_OPCODE_CREATE, (ProtobufCMessage *)&resp, &status);
    nfs__create_req__free_unpacked(req, NULL);
}

static int ns_handle_client_frame(NsConn *conn, const NsFrameHeader *hdr, const uint8_t *payload) {
    if (!hdr) {
        return -1;
    }
    switch (hdr->opcode) {
    case NS_OPCODE_REGISTER:
        ns_handle_register(conn, hdr, payload);
        break;
    case NS_OPCODE_LOGIN:
        ns_handle_login(conn, hdr, payload);
        break;
    case NS_OPCODE_DISCONNECT:
        ns_handle_disconnect(conn, hdr);
        break;
    case NS_OPCODE_VIEW:
        ns_handle_view(conn, hdr, payload);
        break;
    case NS_OPCODE_INFO:
        ns_handle_info(conn, hdr, payload);
        break;
    case NS_OPCODE_LIST_USERS:
        ns_handle_list_users(conn, hdr, payload);
        break;
    case NS_OPCODE_ADD_ACCESS:
        ns_handle_add_access(conn, hdr, payload);
        break;
    case NS_OPCODE_REM_ACCESS:
        ns_handle_remove_access(conn, hdr, payload);
        break;
    case NS_OPCODE_CREATE:
        ns_handle_create(conn, hdr, payload);
        break;
    case NS_OPCODE_DELETE:
        ns_handle_delete(conn, hdr, payload);
        break;
    case NS_OPCODE_EXECUTE:
        ns_handle_exec(conn, hdr, payload);
        break;
    case NS_OPCODE_READ_TICKET:
        ns_handle_read_ticket(conn, hdr, payload);
        break;
    case NS_OPCODE_WRITE_TICKET:
        ns_handle_write_ticket(conn, hdr, payload);
        break;
    case NS_OPCODE_STREAM_TICKET:
        ns_handle_stream_ticket(conn, hdr, payload);
        break;
    case NS_OPCODE_UNDO_TICKET:
        ns_handle_undo_ticket(conn, hdr, payload);
        break;
    case NS_OPCODE_CHECKPOINT_TICKET:
        ns_handle_checkpoint_ticket(conn, hdr, payload);
        break;
    case NS_OPCODE_VIEWCHECKPOINT_TICKET:
        ns_handle_view_checkpoint_ticket(conn, hdr, payload);
        break;
    case NS_OPCODE_REVERT_TICKET:
        ns_handle_revert_ticket(conn, hdr, payload);
        break;
    case NS_OPCODE_LISTCHECKPOINTS_TICKET:
        ns_handle_list_checkpoints_ticket(conn, hdr, payload);
        break;
    default:
        NS_LOG_WARN(conn->worker->runtime->logger, "Unknown opcode 0x%04x", hdr->opcode);
        ns_send_not_implemented(conn, hdr);
        break;
    }
    if (hdr->flags & NS_FLAG_STOP) {
        ns_client_logout(conn);
        conn->closing = true;
    }
    return 0;
}

static void ns_handle_ss_register(NsConn *conn, const NsFrameHeader *hdr, const uint8_t *payload) {
    NsRuntime *runtime = NS_RUNTIME_FROM_CONN(conn);
    Nfs__SsRegisterResp resp = NFS__SS_REGISTER_RESP__INIT;
    Nfs__Status status;
    ns_status_ok(&status);
    resp.status = &status;
    if (!payload || hdr->payload_len == 0) {
        ns_status_set(&status, NULL, 0, NS_ERR_BAD_REQUEST, "Missing payload");
        ns_conn_send_message(conn, hdr->corr_id, NS_OPCODE_SS_REGISTER, NS_FLAG_RESP | NS_FLAG_ERROR,
                             (ProtobufCMessage *)&resp, resp.status, 0, conn->u.ss.server_id);
        return;
    }
    Nfs__SsRegisterReq *req = nfs__ss_register_req__unpack(NULL, hdr->payload_len, payload);
    if (!req) {
        ns_status_set(&status, NULL, 0, NS_ERR_BAD_REQUEST, "Malformed register request");
        ns_conn_send_message(conn, hdr->corr_id, NS_OPCODE_SS_REGISTER, NS_FLAG_RESP | NS_FLAG_ERROR,
                             (ProtobufCMessage *)&resp, resp.status, 0, conn->u.ss.server_id);
        return;
    }
    uint64_t server_id = 0;
    NS_LOG_INFO(runtime->logger,
                "Storage server register request from %s:%u server_id=%llu files=%zu",
                conn->peer_addr[0] ? conn->peer_addr : "unknown", conn->peer_port,
                (unsigned long long)req->server_id, (size_t)req->n_files);
    pthread_mutex_lock(&runtime->servers_mu);
    server_id = runtime->next_server_id;
    runtime->next_server_id = server_id + 1;
    pthread_mutex_unlock(&runtime->servers_mu);
    NS_LOG_INFO(runtime->logger, "Assigning new server_id=%llu", (unsigned long long)server_id);
    if (server_id == 0) {
        ns_status_set(&status, NULL, 0, NS_ERR_INTERNAL, "Failed to register server");
        ns_conn_send_message(conn, hdr->corr_id, NS_OPCODE_SS_REGISTER, NS_FLAG_RESP | NS_FLAG_ERROR,
                             (ProtobufCMessage *)&resp, resp.status, 0, conn->u.ss.server_id);
        nfs__ss_register_req__free_unpacked(req, NULL);
        return;
    }
    conn->u.ss.server_id = server_id;
    conn->u.ss.registered = true;
    ns_runtime_add_server_conn(runtime, server_id, conn,
                               req->ss_client_addr, req->ss_client_port,
                               req->ss_control_addr, req->ss_control_port);
    resp.assigned_server_id = server_id;
    ns_conn_send_message(conn, hdr->corr_id, NS_OPCODE_SS_REGISTER, NS_FLAG_RESP,
                         (ProtobufCMessage *)&resp, resp.status, 0, conn->u.ss.server_id);
    NS_LOG_INFO(runtime->logger, "Storage server %s:%u registered as %llu",
                conn->peer_addr, conn->peer_port, (unsigned long long)server_id);
    nfs__ss_register_req__free_unpacked(req, NULL);
    ns_request_ss_list_files(runtime, conn, server_id);
}

static void ns_handle_ss_heartbeat(NsConn *conn, const NsFrameHeader *hdr, const uint8_t *payload) {
    NsRuntime *runtime = NS_RUNTIME_FROM_CONN(conn);
    if (conn->u.ss.server_id == 0) {
        return;
    }
    Nfs__SsHeartbeat *hb = NULL;
    if (payload && hdr->payload_len > 0) {
        hb = nfs__ss_heartbeat__unpack(NULL, hdr->payload_len, payload);
    }
    pthread_mutex_lock(&runtime->servers_mu);
    NsServerConnInfo *node = ns_runtime_find_server(runtime, conn->u.ss.server_id);
    if (node) {
        node->last_heartbeat = ns_now_seconds();
        if (hb) {
            node->free_bytes = hb->free_bytes;
            node->files = hb->files;
            node->busy = hb->busy;
        }
        ns_server_update_health_locked(runtime, node, true);
    }
    pthread_mutex_unlock(&runtime->servers_mu);
    if (hb) {
        nfs__ss_heartbeat__free_unpacked(hb, NULL);
    }
    Nfs__SsHeartbeatResp resp = NFS__SS_HEARTBEAT_RESP__INIT;
    Nfs__Status status;
    ns_status_ok(&status);
    resp.status = &status;
    ns_conn_send_message(conn, hdr->corr_id, NS_OPCODE_SS_HEARTBEAT, NS_FLAG_RESP,
                         (ProtobufCMessage *)&resp, resp.status, 0, conn->u.ss.server_id);
}

static void ns_handle_ss_file_update(NsConn *conn, const NsFrameHeader *hdr, const uint8_t *payload) {
    NsRuntime *runtime = NS_RUNTIME_FROM_CONN(conn);
    if (!payload || hdr->payload_len == 0) {
        return;
    }
    Nfs__SsFileUpdateNotify *notify =
        nfs__ss_file_update_notify__unpack(NULL, hdr->payload_len, payload);
    if (!notify) {
        return;
    }
    bool refresh_needed = false;
    if (notify->summary) {
        pthread_rwlock_wrlock(&runtime->state_lock);
        NsFile *file = ns_state_get_file_by_id(runtime->state, notify->file_id);
        if (file) {
            file->summary.size_bytes = notify->summary->size_bytes;
            file->summary.word_count = notify->summary->word_count;
            file->summary.char_count = notify->summary->char_count;
            file->summary.created_unix = notify->summary->created_unix;
            file->summary.updated_unix = notify->summary->updated_unix;
            file->summary.last_access_unix = notify->summary->last_access_unix;
            file->summary.version = notify->summary->version;
            ns_state_set_file_primary_server(file, notify->server_id);
        }
        if (!file) {
            refresh_needed = true;
        }
        pthread_rwlock_unlock(&runtime->state_lock);
        if (file && file->filename) {
            ns_info_cache_invalidate(&runtime->info_cache, file->filename);
        }
    }
    if (refresh_needed && conn && conn->u.ss.server_id != 0) {
        NS_LOG_INFO(runtime->logger,
                    "Requesting full file list from ss:%" PRIu64
                    " after update for unknown file_id=%" PRIu64,
                    conn->u.ss.server_id,
                    notify->file_id);
        ns_request_ss_list_files(runtime, conn, conn->u.ss.server_id);
    }
    if (notify && notify->summary && runtime->persist) {
        NsJournalEntry entry = {0};
        entry.op = NS_JOURNAL_OP_UPDATE_FILE_SUMMARY;
        entry.data.update_file.file_id = notify->file_id;
        entry.data.update_file.size_bytes = notify->summary->size_bytes;
        entry.data.update_file.word_count = notify->summary->word_count;
        entry.data.update_file.char_count = notify->summary->char_count;
        entry.data.update_file.created_unix = notify->summary->created_unix;
        entry.data.update_file.updated_unix = notify->summary->updated_unix;
        entry.data.update_file.last_access_unix = notify->summary->last_access_unix;
        entry.data.update_file.version = notify->summary->version;
        entry.data.update_file.server_id = notify->server_id;
        ns_persist_append_entry(runtime->persist, &entry);
    }
    Nfs__SsFileUpdateNotifyResp resp = NFS__SS_FILE_UPDATE_NOTIFY_RESP__INIT;
    Nfs__Status status;
    ns_status_ok(&status);
    resp.status = &status;
    ns_conn_send_message(conn, hdr->corr_id, NS_OPCODE_SS_FILE_UPDATE_NOTIFY, NS_FLAG_RESP,
                         (ProtobufCMessage *)&resp, resp.status, notify ? notify->file_id : 0,
                         conn->u.ss.server_id);
    nfs__ss_file_update_notify__free_unpacked(notify, NULL);
}

static void ns_handle_ss_list_files_resp(NsConn *conn, const NsFrameHeader *hdr, const uint8_t *payload) {
    NsRuntime *runtime = NS_RUNTIME_FROM_CONN(conn);
    if (!payload || hdr->payload_len == 0) {
        return;
    }
    Nfs__SsListFilesResp *resp = nfs__ss_list_files_resp__unpack(NULL, hdr->payload_len, payload);
    if (!resp) {
        return;
    }
    if (!resp->status || resp->status->error_code != NS_ERR_OK) {
        NS_LOG_WARN(runtime->logger, "SS list files error: %s",
                    resp->status && resp->status->error_message ? resp->status->error_message : "unknown");
        nfs__ss_list_files_resp__free_unpacked(resp, NULL);
        return;
    }
    pthread_mutex_lock(&runtime->servers_mu);
    ns_runtime_clear_server_locations_locked(runtime, conn->u.ss.server_id);
    pthread_mutex_unlock(&runtime->servers_mu);
    pthread_rwlock_wrlock(&runtime->state_lock);
    for (size_t i = 0; i < resp->n_files; ++i) {
        Nfs__FileSummary *summary = resp->files[i];
        if (!summary || !summary->filename) {
            continue;
        }
        NsUser *owner = NULL;
        if (summary->owner && *summary->owner) {
            owner = ns_state_get_user_by_name(runtime->state, summary->owner);
            if (!owner) {
                owner = ns_state_add_user(runtime->state, runtime->state->next_user_id, summary->owner);
            }
        }
        NsFile *file = ns_state_get_file_by_id(runtime->state, summary->file_id);
        if (!file) {
            uint64_t owner_id = owner ? owner->user_id : 0;
            const char *owner_name = owner ? owner->username : summary->owner;
            file = ns_state_add_file(runtime->state, summary->file_id, summary->filename, owner_id,
                                     owner_name ? owner_name : "");
        }
        if (file) {
            ns_apply_summary_to_file(file, summary);
            ns_state_set_file_primary_server(file, conn->u.ss.server_id);
            ns_runtime_set_file_location(runtime, file->file_id, conn->u.ss.server_id);
        }
    }
    pthread_rwlock_unlock(&runtime->state_lock);
    nfs__ss_list_files_resp__free_unpacked(resp, NULL);
}

static void ns_handle_ss_create_resp(NsRuntime *runtime, const NsFrameHeader *hdr, const uint8_t *payload) {
    Nfs__SsCreateResp *resp = NULL;
    if (payload && hdr->payload_len > 0) {
        resp = nfs__ss_create_resp__unpack(NULL, hdr->payload_len, payload);
    }
    uint32_t code = NS_ERR_INTERNAL;
    const char *msg = "Invalid response";
    if (resp && resp->status) {
        code = resp->status->error_code;
        msg = resp->status->error_message ? resp->status->error_message : "";
    }
    ns_pending_complete(runtime, hdr, code, msg);
    if (resp) {
        nfs__ss_create_resp__free_unpacked(resp, NULL);
    }
}

static void ns_handle_ss_delete_resp(NsRuntime *runtime, const NsFrameHeader *hdr, const uint8_t *payload) {
    Nfs__SsDeleteResp *resp = NULL;
    if (payload && hdr->payload_len > 0) {
        resp = nfs__ss_delete_resp__unpack(NULL, hdr->payload_len, payload);
    }
    uint32_t code = NS_ERR_INTERNAL;
    const char *msg = "Invalid response";
    if (resp && resp->status) {
        code = resp->status->error_code;
        msg = resp->status->error_message ? resp->status->error_message : "";
    }
    ns_pending_complete(runtime, hdr, code, msg);
    if (resp) {
        nfs__ss_delete_resp__free_unpacked(resp, NULL);
    }
}

static void ns_handle_ss_file_metadata_resp(NsRuntime *runtime, const NsFrameHeader *hdr,
                                            const uint8_t *payload) {
    Nfs__SsFileMetadataResp *resp = NULL;
    if (payload && hdr->payload_len > 0) {
        resp = nfs__ss_file_metadata_resp__unpack(NULL, hdr->payload_len, payload);
    }
    NsPendingRequest *node = ns_pending_remove(runtime, hdr->corr_id);
    NsRpcResult *rpc = node ? node->result : NULL;
    uint32_t code = NS_ERR_INTERNAL;
    const char *msg = "Metadata error";
    if (resp && resp->status) {
        code = resp->status->error_code;
        msg = resp->status->error_message ? resp->status->error_message : "";
    } else if (!resp) {
        msg = "Malformed response";
    }
    if (code == NS_ERR_OK && resp && resp->summary) {
        pthread_rwlock_wrlock(&runtime->state_lock);
        NsFile *file = NULL;
        if (rpc && rpc->target_file_id == resp->summary->file_id) {
            file = ns_state_get_file_by_id(runtime->state, rpc->target_file_id);
        } else {
            file = ns_state_get_file_by_id(runtime->state, resp->summary->file_id);
        }
        if (file) {
            ns_apply_summary_to_file(file, resp->summary);
        }
        pthread_rwlock_unlock(&runtime->state_lock);
        if (file && file->filename) {
            ns_info_cache_invalidate(&runtime->info_cache, file->filename);
        }
    }
    if (rpc) {
        ns_rpc_result_complete(rpc, code, msg);
    }
    if (node) {
        free(node);
    }
    if (resp) {
        nfs__ss_file_metadata_resp__free_unpacked(resp, NULL);
    }
}

static void ns_handle_ss_fetch_chunk(NsRuntime *runtime, const NsFrameHeader *hdr, const uint8_t *payload) {
    if (!payload || hdr->payload_len == 0) {
        return;
    }
    Nfs__SsFetchChunk *chunk = nfs__ss_fetch_chunk__unpack(NULL, hdr->payload_len, payload);
    if (!chunk) {
        return;
    }
    if (chunk->data.len > 0) {
        ns_exec_ctx_append(runtime, hdr->corr_id, chunk->data.data, chunk->data.len);
    }
    nfs__ss_fetch_chunk__free_unpacked(chunk, NULL);
}

static void ns_send_exec_error(NsExecContext *ctx, const NsFrameHeader *hdr, const char *message) {
    (void)hdr;
    if (!ctx || !ctx->client_conn) {
        return;
    }
    Nfs__ExecResp resp = NFS__EXEC_RESP__INIT;
    Nfs__Status status;
    ns_status_set(&status, NULL, 0, NS_ERR_EXECUTION_FAILED, message ? message : "Execution failed");
    resp.status = &status;
    ns_enqueue_send(ctx->client_conn, ctx->client_corr_id, NS_OPCODE_EXECUTE,
                    NS_FLAG_RESP | NS_FLAG_ERROR, (ProtobufCMessage *)&resp, &status,
                    ctx->file_id, ctx->server_id);
}

static void ns_handle_ss_fetch_done(NsConn *conn, const NsFrameHeader *hdr, const uint8_t *payload) {
    NsRuntime *runtime = NS_RUNTIME_FROM_CONN(conn);
    Nfs__SsFetchDone *done = NULL;
    if (payload && hdr->payload_len > 0) {
        done = nfs__ss_fetch_done__unpack(NULL, hdr->payload_len, payload);
    }
    NsExecContext *ctx = ns_exec_ctx_pop(runtime, hdr->corr_id);
    if (!ctx) {
        if (done) {
            nfs__ss_fetch_done__free_unpacked(done, NULL);
        }
        return;
    }
    if (!ctx->client_conn) {
        ns_exec_ctx_free(ctx);
        if (done) {
            nfs__ss_fetch_done__free_unpacked(done, NULL);
        }
        return;
    }
    uint32_t code = NS_ERR_INTERNAL;
    const char *msg = "Invalid fetch response";
    if (done && done->status) {
        code = done->status->error_code;
        msg = done->status->error_message ? done->status->error_message : "";
    }
    if (!done || !done->status || code != NS_ERR_OK) {
        ns_send_exec_error(ctx, hdr, msg);
        ns_exec_ctx_free(ctx);
        if (done) {
            nfs__ss_fetch_done__free_unpacked(done, NULL);
        }
        return;
    }
    uint8_t *stdout_data = NULL;
    uint8_t *stderr_data = NULL;
    size_t stdout_len = 0;
    size_t stderr_len = 0;
    int exit_code = -1;
    char err_msg[256];
    if (ns_run_exec_script(runtime, ctx->data, ctx->len, &stdout_data, &stdout_len,
                           &stderr_data, &stderr_len, &exit_code, err_msg, sizeof(err_msg)) != 0) {
        ns_send_exec_error(ctx, hdr, err_msg);
        ns_exec_ctx_free(ctx);
        if (done) {
            nfs__ss_fetch_done__free_unpacked(done, NULL);
        }
        free(stdout_data);
        free(stderr_data);
        return;
    }
    Nfs__ExecResp resp = NFS__EXEC_RESP__INIT;
    Nfs__Status status;
    ns_status_ok(&status);
    resp.status = &status;
    resp.stdout.data = stdout_data;
    resp.stdout.len = stdout_len;
    resp.stderr.data = stderr_data;
    resp.stderr.len = stderr_len;
    resp.exit_code = exit_code;
    ns_enqueue_send(ctx->client_conn, ctx->client_corr_id, NS_OPCODE_EXECUTE, NS_FLAG_RESP,
                    (ProtobufCMessage *)&resp, &status, ctx->file_id, ctx->server_id);
    free(stdout_data);
    free(stderr_data);
    ns_exec_ctx_free(ctx);
    if (done) {
        nfs__ss_fetch_done__free_unpacked(done, NULL);
    }
}

static int ns_handle_ss_frame(NsConn *conn, const NsFrameHeader *hdr, const uint8_t *payload) {
    NsRuntime *runtime = NS_RUNTIME_FROM_CONN(conn);
    switch (hdr->opcode) {
    case NS_OPCODE_SS_REGISTER:
        ns_handle_ss_register(conn, hdr, payload);
        break;
    case NS_OPCODE_SS_HEARTBEAT:
        ns_handle_ss_heartbeat(conn, hdr, payload);
        break;
    case NS_OPCODE_SS_FILE_UPDATE_NOTIFY:
        ns_handle_ss_file_update(conn, hdr, payload);
        break;
    case NS_OPCODE_SS_CREATE:
        ns_handle_ss_create_resp(runtime, hdr, payload);
        break;
    case NS_OPCODE_SS_DELETE:
        ns_handle_ss_delete_resp(runtime, hdr, payload);
        break;
    case NS_OPCODE_SS_LIST_FILES:
        ns_handle_ss_list_files_resp(conn, hdr, payload);
        break;
    case NS_OPCODE_SS_FILE_METADATA_RESP:
        ns_handle_ss_file_metadata_resp(runtime, hdr, payload);
        break;
    case NS_OPCODE_SS_FETCH_FILE:
        if (hdr->flags & NS_FLAG_MORE) {
            ns_handle_ss_fetch_chunk(runtime, hdr, payload);
        } else {
            ns_handle_ss_fetch_done(conn, hdr, payload);
        }
        break;
    default:
        NS_LOG_WARN(runtime->logger, "Unhandled SS opcode 0x%04x", hdr->opcode);
        break;
    }
    return 0;
}
static int ns_accept_connection(int listen_fd, NsConnType type, NsRuntime *runtime, NsWorkerPool *pool) {
    while (true) {
        struct sockaddr_in addr;
        socklen_t len = sizeof(addr);
        int fd = accept(listen_fd, (struct sockaddr *)&addr, &len);
        if (fd < 0) {
            if (errno == EINTR) {
                continue;
            }
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                return 0;
            }
            NS_LOG_ERROR(runtime->logger, "accept failed: %s", strerror(errno));
            return -1;
        }
        if (ns_set_nonblocking(fd) != 0) {
            close(fd);
            continue;
        }
        NsConn *conn = ns_conn_create(fd, type);
        if (!conn) {
            close(fd);
            continue;
        }
        inet_ntop(AF_INET, &addr.sin_addr, conn->peer_addr, sizeof(conn->peer_addr));
        conn->peer_port = ntohs(addr.sin_port);
        NS_LOG_INFO(runtime->logger, "Accepted %s connection from %s:%u (fd=%d)",
                    type == NS_CONN_CLIENT ? "client" : "storage server",
                    conn->peer_addr, conn->peer_port, fd);
        if (ns_worker_pool_add_conn(pool, conn) != 0) {
            NS_LOG_WARN(runtime->logger, "Dropping connection, no worker available");
            ns_conn_destroy(conn);
            return -1;
        }
    }
}

static void *ns_acceptor_main(void *arg) {
    NsRuntime *runtime = arg;
    struct pollfd fds[2];
    while (!runtime->shutting_down) {
        int nfds = 0;
        if (runtime->client_listen_fd >= 0) {
            fds[nfds].fd = runtime->client_listen_fd;
            fds[nfds].events = POLLIN;
            fds[nfds].revents = 0;
            nfds++;
        }
        if (runtime->ss_listen_fd >= 0) {
            fds[nfds].fd = runtime->ss_listen_fd;
            fds[nfds].events = POLLIN;
            fds[nfds].revents = 0;
            nfds++;
        }
        if (nfds == 0) {
            break;
        }
        int rc = poll(fds, nfds, 500);
        if (rc < 0) {
            if (errno == EINTR) {
                continue;
            }
            break;
        }
        if (rc == 0) {
            continue;
        }
        int idx = 0;
        if (runtime->client_listen_fd >= 0) {
            if (fds[idx].revents & POLLIN) {
                ns_accept_connection(runtime->client_listen_fd, NS_CONN_CLIENT, runtime,
                                     &runtime->client_pool);
            }
            idx++;
        }
        if (runtime->ss_listen_fd >= 0) {
            if (fds[idx].revents & POLLIN) {
                ns_accept_connection(runtime->ss_listen_fd, NS_CONN_SS, runtime,
                                     &runtime->ss_pool);
            }
        }
    }
    return NULL;
}

int ns_runtime_start(NsRuntime **runtime_out, NsConfig *cfg, NsLogger *logger,
                     NsState *state, NsPersistCtx *persist) {
    if (!runtime_out || !cfg || !logger || !state) {
        return -1;
    }
    NsRuntime *runtime = calloc(1, sizeof(*runtime));
    if (!runtime) {
        return -1;
    }
    runtime->config = cfg;
    runtime->logger = logger;
    runtime->state = state;
    runtime->persist = persist;
    if (pthread_rwlock_init(&runtime->state_lock, NULL) != 0) {
        ns_runtime_free_struct(runtime);
        return -1;
    }
    if (persist) {
        ns_persist_attach_state_lock(persist, &runtime->state_lock);
    }
    if (pthread_mutex_init(&runtime->servers_mu, NULL) != 0) {
        pthread_rwlock_destroy(&runtime->state_lock);
        ns_runtime_free_struct(runtime);
        return -1;
    }
    if (pthread_mutex_init(&runtime->pending_mu, NULL) != 0) {
        pthread_mutex_destroy(&runtime->servers_mu);
        pthread_rwlock_destroy(&runtime->state_lock);
        ns_runtime_free_struct(runtime);
        return -1;
    }
    if (pthread_mutex_init(&runtime->exec_mu, NULL) != 0) {
        pthread_mutex_destroy(&runtime->pending_mu);
        pthread_mutex_destroy(&runtime->servers_mu);
        pthread_rwlock_destroy(&runtime->state_lock);
        ns_runtime_free_struct(runtime);
        return -1;
    }
    if (pthread_mutex_init(&runtime->active_users_mu, NULL) != 0) {
        pthread_mutex_destroy(&runtime->exec_mu);
        pthread_mutex_destroy(&runtime->pending_mu);
        pthread_mutex_destroy(&runtime->servers_mu);
        pthread_rwlock_destroy(&runtime->state_lock);
        ns_runtime_free_struct(runtime);
        return -1;
    }
    if (pthread_mutex_init(&runtime->tickets_mu, NULL) != 0) {
        pthread_mutex_destroy(&runtime->active_users_mu);
        pthread_mutex_destroy(&runtime->exec_mu);
        pthread_mutex_destroy(&runtime->pending_mu);
        pthread_mutex_destroy(&runtime->servers_mu);
        pthread_rwlock_destroy(&runtime->state_lock);
        ns_runtime_free_struct(runtime);
        return -1;
    }
    runtime->tickets_head = NULL;
    runtime->servers = NULL;
    ns_ht_init(&runtime->server_index, NS_HASH_KEY_U64);
    ns_ht_init(&runtime->file_locations, NS_HASH_KEY_U64);
    ns_ht_init(&runtime->active_users, NS_HASH_KEY_U64);
    runtime->next_server_id = 1;
    if (ns_info_cache_init(&runtime->info_cache, NS_INFO_CACHE_CAPACITY) != 0) {
        NS_LOG_ERROR(logger, "Failed to initialize info cache");
        pthread_mutex_destroy(&runtime->tickets_mu);
        pthread_mutex_destroy(&runtime->active_users_mu);
        pthread_mutex_destroy(&runtime->exec_mu);
        pthread_mutex_destroy(&runtime->pending_mu);
        pthread_mutex_destroy(&runtime->servers_mu);
        pthread_rwlock_destroy(&runtime->state_lock);
        ns_runtime_free_struct(runtime);
        return -1;
    }
    ns_runtime_seed_file_locations(runtime);
    runtime->verbose_debug = NS_VERBOSE_DEBUG_DEFAULT ? true : false;
    runtime->pending_head = NULL;
    runtime->exec_head = NULL;

    uint32_t hb_interval = NS_HEARTBEAT_INTERVAL_DEFAULT;
    uint32_t hb_misses = NS_HEARTBEAT_MISSES_DEFAULT;
    const char *hb_interval_env = getenv("NS_HEARTBEAT_INTERVAL");
    if (hb_interval_env && *hb_interval_env) {
        char *end = NULL;
        long parsed = strtol(hb_interval_env, &end, 10);
        if (end != hb_interval_env && parsed > 0 && parsed <= UINT32_MAX) {
            hb_interval = (uint32_t)parsed;
        } else {
            NS_LOG_WARN(logger, "Ignoring invalid NS_HEARTBEAT_INTERVAL value: %s",
                        hb_interval_env);
        }
    }
    const char *hb_miss_env = getenv("NS_HEARTBEAT_MISSES");
    if (hb_miss_env && *hb_miss_env) {
        char *end = NULL;
        long parsed = strtol(hb_miss_env, &end, 10);
        if (end != hb_miss_env && parsed > 0 && parsed <= UINT32_MAX) {
            hb_misses = (uint32_t)parsed;
        } else {
            NS_LOG_WARN(logger, "Ignoring invalid NS_HEARTBEAT_MISSES value: %s", hb_miss_env);
        }
    }
    runtime->heartbeat_interval = hb_interval;
    uint64_t timeout = (uint64_t)hb_interval * (uint64_t)hb_misses;
    if (timeout > UINT32_MAX) {
        timeout = UINT32_MAX;
    }
    runtime->heartbeat_timeout = (uint32_t)timeout;

    const char *verbose_env = getenv("VERBOSE_DEBUGGING");
    if (verbose_env && *verbose_env) {
        if (strcmp(verbose_env, "1") == 0) {
            runtime->verbose_debug = true;
        } else if (strcmp(verbose_env, "0") == 0) {
            runtime->verbose_debug = false;
        } else {
            NS_LOG_WARN(logger, "Ignoring invalid VERBOSE_DEBUGGING value: %s", verbose_env);
        }
    }
    if (runtime->verbose_debug) {
        NS_LOG_INFO(logger, "Verbose debugging enabled (will log frame payloads)");
    }
    const char *hb_env = getenv("HEARTBEAT");
    if (hb_env && *hb_env) {
        char *end = NULL;
        unsigned long v = strtoul(hb_env, &end, 10);
        if (end != hb_env && v > 0 && v < 3600) {
            runtime->heartbeat_interval = (uint32_t)v;
            runtime->heartbeat_timeout = runtime->heartbeat_interval * 2;
            NS_LOG_INFO(logger, "Using HEARTBEAT=%lus (timeout=%lus)",
                        v, (unsigned long)(runtime->heartbeat_timeout));
        } else {
            NS_LOG_WARN(logger, "Ignoring invalid HEARTBEAT value: %s", hb_env);
        }
    }
    runtime->client_listen_fd = ns_create_listener(cfg->client_port);
    if (runtime->client_listen_fd < 0) {
        NS_LOG_ERROR(logger, "Failed to bind client listener on port %u", cfg->client_port);
        pthread_mutex_destroy(&runtime->tickets_mu);
        pthread_mutex_destroy(&runtime->active_users_mu);
        pthread_mutex_destroy(&runtime->exec_mu);
        pthread_mutex_destroy(&runtime->pending_mu);
        pthread_mutex_destroy(&runtime->servers_mu);
        pthread_rwlock_destroy(&runtime->state_lock);
        ns_runtime_free_struct(runtime);
        return -1;
    }
    runtime->ss_listen_fd = ns_create_listener(cfg->ss_port);
    if (runtime->ss_listen_fd < 0) {
        NS_LOG_ERROR(logger, "Failed to bind SS listener on port %u", cfg->ss_port);
        close(runtime->client_listen_fd);
        pthread_mutex_destroy(&runtime->tickets_mu);
        pthread_mutex_destroy(&runtime->active_users_mu);
        pthread_mutex_destroy(&runtime->exec_mu);
        pthread_mutex_destroy(&runtime->pending_mu);
        pthread_mutex_destroy(&runtime->servers_mu);
        pthread_rwlock_destroy(&runtime->state_lock);
        ns_runtime_free_struct(runtime);
        return -1;
    }
    if (ns_worker_pool_init(&runtime->client_pool, runtime, NS_CONN_CLIENT, NS_CLIENT_WORKERS) != 0) {
        NS_LOG_ERROR(logger, "Failed to start client worker pool");
        close(runtime->client_listen_fd);
        close(runtime->ss_listen_fd);
        pthread_mutex_destroy(&runtime->tickets_mu);
        pthread_mutex_destroy(&runtime->active_users_mu);
        pthread_mutex_destroy(&runtime->exec_mu);
        pthread_mutex_destroy(&runtime->pending_mu);
        pthread_mutex_destroy(&runtime->servers_mu);
        pthread_rwlock_destroy(&runtime->state_lock);
        ns_runtime_free_struct(runtime);
        return -1;
    }
    if (ns_worker_pool_init(&runtime->ss_pool, runtime, NS_CONN_SS, NS_SS_WORKERS) != 0) {
        NS_LOG_ERROR(logger, "Failed to start SS worker pool");
        ns_worker_pool_shutdown(&runtime->client_pool);
        close(runtime->client_listen_fd);
        close(runtime->ss_listen_fd);
        pthread_mutex_destroy(&runtime->tickets_mu);
        pthread_mutex_destroy(&runtime->active_users_mu);
        pthread_mutex_destroy(&runtime->exec_mu);
        pthread_mutex_destroy(&runtime->pending_mu);
        pthread_mutex_destroy(&runtime->servers_mu);
        pthread_rwlock_destroy(&runtime->state_lock);
        ns_runtime_free_struct(runtime);
        return -1;
    }
    runtime->acceptor_running = pthread_create(&runtime->acceptor_thread, NULL, ns_acceptor_main, runtime) == 0;
    if (!runtime->acceptor_running) {
        NS_LOG_ERROR(logger, "Failed to start acceptor thread");
        ns_worker_pool_shutdown(&runtime->ss_pool);
        ns_worker_pool_shutdown(&runtime->client_pool);
        close(runtime->client_listen_fd);
        close(runtime->ss_listen_fd);
        pthread_mutex_destroy(&runtime->tickets_mu);
        pthread_mutex_destroy(&runtime->active_users_mu);
        pthread_mutex_destroy(&runtime->exec_mu);
        pthread_mutex_destroy(&runtime->pending_mu);
        pthread_mutex_destroy(&runtime->servers_mu);
        pthread_rwlock_destroy(&runtime->state_lock);
        ns_runtime_free_struct(runtime);
        return -1;
    }
    runtime->maintenance_running = pthread_create(&runtime->maintenance_thread, NULL,
                                                  ns_maintenance_main, runtime) == 0;
    if (!runtime->maintenance_running) {
        NS_LOG_ERROR(logger, "Failed to start maintenance thread");
        runtime->shutting_down = true;
        pthread_join(runtime->acceptor_thread, NULL);
        runtime->acceptor_running = false;
        ns_worker_pool_shutdown(&runtime->ss_pool);
        ns_worker_pool_shutdown(&runtime->client_pool);
        close(runtime->client_listen_fd);
        close(runtime->ss_listen_fd);
        pthread_mutex_destroy(&runtime->active_users_mu);
        pthread_mutex_destroy(&runtime->exec_mu);
        pthread_mutex_destroy(&runtime->pending_mu);
        pthread_mutex_destroy(&runtime->servers_mu);
        pthread_rwlock_destroy(&runtime->state_lock);
        ns_runtime_free_struct(runtime);
        return -1;
    }
    *runtime_out = runtime;
    return 0;
}

void ns_runtime_stop(NsRuntime *runtime) {
    if (!runtime) {
        return;
    }
    runtime->shutting_down = true;
    if (runtime->client_listen_fd >= 0) {
        close(runtime->client_listen_fd);
        runtime->client_listen_fd = -1;
    }
    if (runtime->ss_listen_fd >= 0) {
        close(runtime->ss_listen_fd);
        runtime->ss_listen_fd = -1;
    }
    if (runtime->acceptor_running) {
        pthread_join(runtime->acceptor_thread, NULL);
        runtime->acceptor_running = false;
    }
    if (runtime->maintenance_running) {
        pthread_join(runtime->maintenance_thread, NULL);
        runtime->maintenance_running = false;
    }
    ns_worker_pool_shutdown(&runtime->client_pool);
    ns_worker_pool_shutdown(&runtime->ss_pool);
    NsServerConnInfo *srv = runtime->servers;
    while (srv) {
        NsServerConnInfo *next = srv->next;
        free(srv);
        srv = next;
    }
    NsPendingRequest *pending = runtime->pending_head;
    while (pending) {
        NsPendingRequest *next = pending->next;
        free(pending);
        pending = next;
    }
    pthread_mutex_lock(&runtime->tickets_mu);
    NsTicketRecord *ticket = runtime->tickets_head;
    runtime->tickets_head = NULL;
    pthread_mutex_unlock(&runtime->tickets_mu);
    while (ticket) {
        NsTicketRecord *next = ticket->next;
        free(ticket);
        ticket = next;
    }
    pthread_mutex_lock(&runtime->exec_mu);
    NsExecContext *exec = runtime->exec_head;
    runtime->exec_head = NULL;
    pthread_mutex_unlock(&runtime->exec_mu);
    while (exec) {
        NsExecContext *next = exec->next;
        ns_exec_ctx_free(exec);
        exec = next;
    }
    pthread_mutex_destroy(&runtime->pending_mu);
    pthread_mutex_destroy(&runtime->servers_mu);
    pthread_mutex_destroy(&runtime->active_users_mu);
    pthread_mutex_destroy(&runtime->exec_mu);
    pthread_mutex_destroy(&runtime->tickets_mu);
    pthread_rwlock_destroy(&runtime->state_lock);
    ns_runtime_free_struct(runtime);
}
