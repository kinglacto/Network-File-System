#include "ss_context.h"

#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

int ss_context_init(SsContext *ctx, const SsConfig *cfg, const SsServerMeta *meta) {
    if (!ctx || !cfg || !meta) {
        errno = EINVAL;
        return -1;
    }
    memset(ctx, 0, sizeof(*ctx));
    ctx->config = *cfg;
    ctx->meta = *meta;
    ctx->server_id = meta->server_id;
    ctx->client_listen_fd = -1;
    ctx->ns_control_fd = -1;
    atomic_init(&ctx->shutting_down, 0);
    pthread_mutex_init(&ctx->sentence_locks.mutex, NULL);
    ctx->sentence_locks.head = NULL;
    atomic_init(&ctx->busy_count, 0);
    if (pthread_mutex_init(&ctx->meta_lock, NULL) != 0) {
        return -1;
    }
    if (pthread_mutex_init(&ctx->ns_send_lock, NULL) != 0) {
        pthread_mutex_destroy(&ctx->meta_lock);
        return -1;
    }
    if (ss_file_manager_init(&ctx->file_manager, &ctx->config) != 0) {
        pthread_mutex_destroy(&ctx->meta_lock);
        return -1;
    }
    if (ss_catalog_init(&ctx->catalog, &ctx->config) != 0) {
        ss_file_manager_destroy(&ctx->file_manager);
        pthread_mutex_destroy(&ctx->meta_lock);
        return -1;
    }
    return 0;
}

void ss_context_destroy(SsContext *ctx) {
    if (!ctx) {
        return;
    }
    if (ctx->client_listen_fd >= 0) {
        close(ctx->client_listen_fd);
        ctx->client_listen_fd = -1;
    }
    ss_catalog_destroy(&ctx->catalog);
    ss_file_manager_destroy(&ctx->file_manager);
    pthread_mutex_destroy(&ctx->sentence_locks.mutex);
    SentenceLockEntry *entry = ctx->sentence_locks.head;
    while (entry) {
        SentenceLockEntry *next = entry->next;
        free(entry);
        entry = next;
    }
    pthread_mutex_destroy(&ctx->ns_send_lock);
    pthread_mutex_destroy(&ctx->meta_lock);
}

int ss_context_set_server_id(SsContext *ctx, uint64_t server_id) {
    if (!ctx) {
        errno = EINVAL;
        return -1;
    }
    pthread_mutex_lock(&ctx->meta_lock);
    ctx->server_id = server_id;
    ctx->meta.server_id = server_id;
    pthread_mutex_unlock(&ctx->meta_lock);
    return 0;
}

uint64_t ss_context_get_server_id(SsContext *ctx) {
    if (!ctx) {
        return 0;
    }
    pthread_mutex_lock(&ctx->meta_lock);
    uint64_t sid = ctx->server_id;
    pthread_mutex_unlock(&ctx->meta_lock);
    return sid;
}

void ss_context_mark_busy(SsContext *ctx) {
    if (ctx) {
        atomic_fetch_add_explicit(&ctx->busy_count, 1, memory_order_relaxed);
    }
}

void ss_context_mark_idle(SsContext *ctx) {
    if (ctx) {
        atomic_fetch_sub_explicit(&ctx->busy_count, 1, memory_order_relaxed);
    }
}

uint64_t ss_context_busy(const SsContext *ctx) {
    if (!ctx) return 0;
    return atomic_load_explicit(&ctx->busy_count, memory_order_relaxed);
}

void ss_context_request_shutdown(SsContext *ctx) {
    if (!ctx) return;
    atomic_store_explicit(&ctx->shutting_down, 1, memory_order_relaxed);
}

int ss_context_is_shutting_down(const SsContext *ctx) {
    if (!ctx) return 1;
    return atomic_load_explicit(&ctx->shutting_down, memory_order_relaxed);
}

void ss_context_set_ns_fd(SsContext *ctx, int fd) {
    if (!ctx) return;
    pthread_mutex_lock(&ctx->ns_send_lock);
    ctx->ns_control_fd = fd;
    pthread_mutex_unlock(&ctx->ns_send_lock);
}

int ss_context_get_ns_fd(SsContext *ctx) {
    if (!ctx) return -1;
    pthread_mutex_lock(&ctx->ns_send_lock);
    int fd = ctx->ns_control_fd;
    pthread_mutex_unlock(&ctx->ns_send_lock);
    return fd;
}

int ss_sentence_lock_acquire(SsContext *ctx, uint64_t file_id, uint64_t sentence_id, const uint8_t corr_id[16], int fd) {
    if (!ctx) {
        errno = EINVAL;
        return -1;
    }
    pthread_mutex_lock(&ctx->sentence_locks.mutex);
    SentenceLockEntry *cur = ctx->sentence_locks.head;
    while (cur) {
        if (cur->file_id == file_id && cur->sentence_id == sentence_id) {
            if (memcmp(cur->corr_id, corr_id, 16) == 0 && cur->fd == fd) {
                pthread_mutex_unlock(&ctx->sentence_locks.mutex);
                return 0;
            }
            pthread_mutex_unlock(&ctx->sentence_locks.mutex);
            errno = EBUSY;
            return -1;
        }
        cur = cur->next;
    }
    SentenceLockEntry *entry = calloc(1, sizeof(SentenceLockEntry));
    if (!entry) {
        pthread_mutex_unlock(&ctx->sentence_locks.mutex);
        return -1;
    }
    entry->file_id = file_id;
    entry->sentence_id = sentence_id;
    entry->fd = fd;
    memcpy(entry->corr_id, corr_id, 16);
    entry->next = ctx->sentence_locks.head;
    ctx->sentence_locks.head = entry;
    pthread_mutex_unlock(&ctx->sentence_locks.mutex);
    return 0;
}

void ss_sentence_lock_release(SsContext *ctx, uint64_t file_id, uint64_t sentence_id, const uint8_t corr_id[16], int fd) {
    if (!ctx) {
        return;
    }
    pthread_mutex_lock(&ctx->sentence_locks.mutex);
    SentenceLockEntry *prev = NULL;
    SentenceLockEntry *cur = ctx->sentence_locks.head;
    while (cur) {
        if (cur->file_id == file_id && cur->sentence_id == sentence_id &&
            (corr_id == NULL || memcmp(cur->corr_id, corr_id, 16) == 0) &&
            (fd == -1 || cur->fd == fd)) {
            if (prev) {
                prev->next = cur->next;
            } else {
                ctx->sentence_locks.head = cur->next;
            }
            free(cur);
            break;
        }
        prev = cur;
        cur = cur->next;
    }
    pthread_mutex_unlock(&ctx->sentence_locks.mutex);
}

void ss_sentence_lock_release_fd(SsContext *ctx, int fd) {
    if (!ctx) {
        return;
    }
    pthread_mutex_lock(&ctx->sentence_locks.mutex);
    SentenceLockEntry *prev = NULL;
    SentenceLockEntry *cur = ctx->sentence_locks.head;
    while (cur) {
        SentenceLockEntry *next = cur->next;
        if (cur->fd == fd) {
            if (prev) {
                prev->next = next;
            } else {
                ctx->sentence_locks.head = next;
            }
            free(cur);
        } else {
            prev = cur;
        }
        cur = next;
    }
    pthread_mutex_unlock(&ctx->sentence_locks.mutex);
}

int ss_sentence_lock_has_file(SsContext *ctx, uint64_t file_id) {
    if (!ctx) return 0;
    pthread_mutex_lock(&ctx->sentence_locks.mutex);
    SentenceLockEntry *cur = ctx->sentence_locks.head;
    while (cur) {
        if (cur->file_id == file_id) {
            pthread_mutex_unlock(&ctx->sentence_locks.mutex);
            return 1;
        }
        cur = cur->next;
    }
    pthread_mutex_unlock(&ctx->sentence_locks.mutex);
    return 0;
}
