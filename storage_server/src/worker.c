#include "ss_worker.h"

#include <errno.h>
#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "ss_log.h"
#include "ss_net.h"
#include "ss_ops.h"

typedef struct WorkItem {
    SsClientConn conn;
    struct WorkItem *next;
} WorkItem;

struct SsWorkerPool {
    SsContext *ctx;
    size_t base_workers;
    pthread_t *threads;
    pthread_mutex_t lock;
    pthread_cond_t cond;
    WorkItem *head;
    WorkItem *tail;
    size_t pending;
    size_t idle;
    int shutdown;
};

static void ss_handle_client_connection(SsContext *ctx, SsClientConn *conn);
static void *worker_thread_main(void *arg);
static void *temp_worker_main(void *arg);

int ss_worker_pool_init(SsWorkerPool **pool_out, SsContext *ctx, size_t base_workers) {
    if (!pool_out || !ctx || base_workers == 0) {
        errno = EINVAL;
        return -1;
    }
    SsWorkerPool *pool = calloc(1, sizeof(SsWorkerPool));
    if (!pool) {
        return -1;
    }
    pool->ctx = ctx;
    pool->base_workers = base_workers;
    pool->threads = calloc(base_workers, sizeof(pthread_t));
    if (!pool->threads) {
        free(pool);
        return -1;
    }
    pthread_mutex_init(&pool->lock, NULL);
    pthread_cond_init(&pool->cond, NULL);
    for (size_t i = 0; i < base_workers; ++i) {
        if (pthread_create(&pool->threads[i], NULL, worker_thread_main, pool) != 0) {
            pool->shutdown = 1;
            pthread_cond_broadcast(&pool->cond);
            for (size_t j = 0; j < i; ++j) {
                pthread_join(pool->threads[j], NULL);
            }
            pthread_cond_destroy(&pool->cond);
            pthread_mutex_destroy(&pool->lock);
            free(pool->threads);
            free(pool);
            return -1;
        }
    }
    *pool_out = pool;
    return 0;
}

void ss_worker_pool_shutdown(SsWorkerPool *pool) {
    if (!pool) return;
    pthread_mutex_lock(&pool->lock);
    pool->shutdown = 1;
    pthread_cond_broadcast(&pool->cond);
    pthread_mutex_unlock(&pool->lock);
    for (size_t i = 0; i < pool->base_workers; ++i) {
        pthread_join(pool->threads[i], NULL);
    }
}

void ss_worker_pool_destroy(SsWorkerPool *pool) {
    if (!pool) return;
    WorkItem *item = pool->head;
    while (item) {
        WorkItem *next = item->next;
        close(item->conn.fd);
        free(item);
        item = next;
    }
    pthread_cond_destroy(&pool->cond);
    pthread_mutex_destroy(&pool->lock);
    free(pool->threads);
    free(pool);
}

static int enqueue_locked(SsWorkerPool *pool, const SsClientConn *conn) {
    WorkItem *item = malloc(sizeof(WorkItem));
    if (!item) {
        return -1;
    }
    item->conn = *conn;
    item->next = NULL;
    if (pool->tail) {
        pool->tail->next = item;
    } else {
        pool->head = item;
    }
    pool->tail = item;
    pool->pending++;
    pthread_cond_signal(&pool->cond);
    return 0;
}

int ss_worker_pool_enqueue(SsWorkerPool *pool, const SsClientConn *conn) {
    if (!pool || !conn) {
        errno = EINVAL;
        return -1;
    }
    pthread_mutex_lock(&pool->lock);
    if (pool->shutdown) {
        pthread_mutex_unlock(&pool->lock);
        return -1;
    }
    if (enqueue_locked(pool, conn) != 0) {
        pthread_mutex_unlock(&pool->lock);
        return -1;
    }
    if (pool->idle == 0) {
        pthread_t tmp_thread;
        if (pthread_create(&tmp_thread, NULL, temp_worker_main, pool) == 0) {
            pthread_detach(tmp_thread);
        }
    }
    pthread_mutex_unlock(&pool->lock);
    return 0;
}

static WorkItem *dequeue_locked(SsWorkerPool *pool) {
    WorkItem *item = pool->head;
    if (item) {
        pool->head = item->next;
        if (!pool->head) {
            pool->tail = NULL;
        }
        pool->pending--;
    }
    return item;
}

static void *worker_thread_main(void *arg) {
    SsWorkerPool *pool = (SsWorkerPool *)arg;
    while (1) {
        pthread_mutex_lock(&pool->lock);
        while (!pool->shutdown && pool->head == NULL) {
            pool->idle++;
            pthread_cond_wait(&pool->cond, &pool->lock);
            pool->idle--;
        }
        if (pool->shutdown && pool->head == NULL) {
            pthread_mutex_unlock(&pool->lock);
            break;
        }
        WorkItem *item = dequeue_locked(pool);
        pthread_mutex_unlock(&pool->lock);
        if (!item) continue;
        ss_handle_client_connection(pool->ctx, &item->conn);
        ss_log_msg("DEBUG", "Closing client connection fd=%d", item->conn.fd);
        close(item->conn.fd);
        free(item);
    }
    return NULL;
}

static void *temp_worker_main(void *arg) {
    SsWorkerPool *pool = (SsWorkerPool *)arg;
    pthread_mutex_lock(&pool->lock);
    WorkItem *item = dequeue_locked(pool);
    pthread_mutex_unlock(&pool->lock);
    if (!item) {
        return NULL;
    }
    ss_handle_client_connection(pool->ctx, &item->conn);
    ss_log_msg("DEBUG", "Closing temp client connection fd=%d", item->conn.fd);
    close(item->conn.fd);
    free(item);
    return NULL;
}

static void ss_handle_client_connection(SsContext *ctx, SsClientConn *conn) {
    ss_context_mark_busy(ctx);
    ss_ops_handle_connection(ctx, conn);
    ss_sentence_lock_release_fd(ctx, conn->fd);  // safety net: drop any locks held by this socket
    ss_context_mark_idle(ctx);
}
