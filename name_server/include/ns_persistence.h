#ifndef NS_PERSISTENCE_H
#define NS_PERSISTENCE_H

#include "ns_common.h"
#include "ns_logger.h"
#include "ns_config.h"
#include "ns_state.h"

typedef enum {
    NS_JOURNAL_OP_ADD_USER = 1,
    NS_JOURNAL_OP_ADD_FILE = 2,
    NS_JOURNAL_OP_SET_ACL = 3,
    NS_JOURNAL_OP_REMOVE_ACL = 4,
    NS_JOURNAL_OP_REGISTER_SERVER = 5,
    NS_JOURNAL_OP_UPDATE_FILE_SUMMARY = 6,
    NS_JOURNAL_OP_DELETE_FILE = 7,
} NsJournalOp;

typedef struct {
    NsJournalOp op;
    union {
        struct {
            uint64_t user_id;
            char username[NS_MAX_USERNAME + 1];
        } add_user;
        struct {
            uint64_t file_id;
            char filename[NS_MAX_FILENAME + 1];
            uint64_t owner_user_id;
            char owner_username[NS_MAX_USERNAME + 1];
        } add_file;
        struct {
            uint64_t file_id;
            uint64_t user_id;
            bool can_write;
        } set_acl;
        struct {
            uint64_t file_id;
            uint64_t user_id;
        } remove_acl;
        struct {
            uint64_t server_id;
            char client_addr[NS_MAX_ADDR + 1];
            uint32_t client_port;
            char control_addr[NS_MAX_ADDR + 1];
            uint32_t control_port;
        } register_server;
        struct {
            uint64_t file_id;
            uint64_t size_bytes;
            uint64_t word_count;
            uint64_t char_count;
            int64_t created_unix;
            int64_t updated_unix;
            int64_t last_access_unix;
            uint64_t version;
            uint64_t server_id;
        } update_file;
        struct {
            uint64_t file_id;
        } delete_file;
    } data;
} NsJournalEntry;

typedef struct NsPersistCtx {
    NsState *state;
    const NsConfig *config;
    NsLogger *logger;
    FILE *journal_fp;
    pthread_mutex_t journal_mu;
    pthread_mutex_t flush_mu;
    pthread_cond_t flush_cv;
    pthread_cond_t flush_done_cv;
    pthread_t thread;
    bool thread_started;
    bool flush_requested;
    bool snapshot_requested;
    bool shutting_down;
    bool flush_in_progress;
    pthread_rwlock_t *state_lock;
} NsPersistCtx;

int ns_persist_ctx_init(NsPersistCtx *ctx, NsState *state, const NsConfig *cfg, NsLogger *logger);
void ns_persist_ctx_shutdown(NsPersistCtx *ctx);
int ns_persist_request_flush(NsPersistCtx *ctx, bool snapshot);
int ns_persist_flush_and_wait(NsPersistCtx *ctx, bool snapshot);
int ns_persist_append_entry(NsPersistCtx *ctx, const NsJournalEntry *entry);
void ns_persist_attach_state_lock(NsPersistCtx *ctx, pthread_rwlock_t *lock);

#endif /* NS_PERSISTENCE_H */
