#ifndef SS_CONTEXT_H
#define SS_CONTEXT_H

#include <pthread.h>
#include <stdatomic.h>

#include "ss_catalog.h"
#include "ss_config.h"
#include "ss_file_manager.h"
#include "ss_layout.h"

typedef struct SentenceLockEntry SentenceLockEntry;
struct SentenceLockEntry {
    uint64_t file_id;
    uint64_t sentence_id;
    uint8_t corr_id[16];
    int fd;
    SentenceLockEntry *next;
};

typedef struct {
    pthread_mutex_t mutex;
    SentenceLockEntry *head;
} SentenceLockTable;

typedef struct SsContext SsContext;
struct SsContext {
    SsConfig config;
    SsServerMeta meta;
    FileManager file_manager;
    SsCatalog catalog;
    SentenceLockTable sentence_locks;
    atomic_uint_fast64_t busy_count;
    uint64_t server_id;
    int client_listen_fd;
    int ns_control_fd;
    pthread_mutex_t ns_send_lock;
    atomic_int shutting_down;
    pthread_mutex_t meta_lock;
};

int ss_context_init(SsContext *ctx, const SsConfig *cfg, const SsServerMeta *meta);
void ss_context_destroy(SsContext *ctx);
int ss_context_set_server_id(SsContext *ctx, uint64_t server_id);
uint64_t ss_context_get_server_id(SsContext *ctx);
void ss_context_mark_busy(SsContext *ctx);
void ss_context_mark_idle(SsContext *ctx);
uint64_t ss_context_busy(const SsContext *ctx);
void ss_context_request_shutdown(SsContext *ctx);
int ss_context_is_shutting_down(const SsContext *ctx);
int ss_sentence_lock_acquire(SsContext *ctx, uint64_t file_id, uint64_t sentence_id, const uint8_t corr_id[16], int fd);
void ss_sentence_lock_release(SsContext *ctx, uint64_t file_id, uint64_t sentence_id, const uint8_t corr_id[16], int fd);
void ss_sentence_lock_release_fd(SsContext *ctx, int fd);
int ss_sentence_lock_has_file(SsContext *ctx, uint64_t file_id);
void ss_context_set_ns_fd(SsContext *ctx, int fd);
int ss_context_get_ns_fd(SsContext *ctx);

#endif
