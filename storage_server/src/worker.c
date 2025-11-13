#include "ss/worker.h"

#include <stdlib.h>
#include <string.h>
#include <unistd.h>

typedef struct ss_worker_thread {
    pthread_t thread;
    pthread_mutex_t lock;
    pthread_cond_t cond;
    bool has_job;
    bool terminate;
    bool is_fixed;
    ss_client_job_t job;
    struct ss_worker_pool *pool;
} ss_worker_thread_t;

struct ss_worker_pool {
    size_t fixed_count;
    ss_worker_thread_t *fixed;
    ss_connection_handler_t handler;
    void *handler_ctx;
    pthread_mutex_t lock;
    bool shutting_down;
};

static void *worker_main(void *arg) {
    ss_worker_thread_t *worker = arg;
    while (true) {
        pthread_mutex_lock(&worker->lock);
        while (!worker->has_job && !worker->terminate) {
            pthread_cond_wait(&worker->cond, &worker->lock);
        }
        if (worker->terminate && !worker->has_job) {
            pthread_mutex_unlock(&worker->lock);
            break;
        }
        ss_client_job_t job = worker->job;
        worker->has_job = false;
        pthread_mutex_unlock(&worker->lock);
        if (worker->pool->handler) {
            worker->pool->handler(worker->pool->handler_ctx, &job);
        }
        if (!worker->is_fixed) {
            break;
        }
    }
    if (!worker->is_fixed) {
        pthread_mutex_destroy(&worker->lock);
        pthread_cond_destroy(&worker->cond);
        free(worker);
    }
    return NULL;
}

static int worker_init(ss_worker_thread_t *worker, bool is_fixed, ss_worker_pool_t *pool) {
    memset(worker, 0, sizeof(*worker));
    worker->is_fixed = is_fixed;
    worker->pool = pool;
    if (pthread_mutex_init(&worker->lock, NULL) != 0) return -1;
    if (pthread_cond_init(&worker->cond, NULL) != 0) {
        pthread_mutex_destroy(&worker->lock);
        return -1;
    }
    if (pthread_create(&worker->thread, NULL, worker_main, worker) != 0) {
        pthread_cond_destroy(&worker->cond);
        pthread_mutex_destroy(&worker->lock);
        return -1;
    }
    return 0;
}

int ss_worker_pool_init(ss_worker_pool_t **pool_out, size_t fixed_workers, ss_connection_handler_t handler, void *ctx) {
    if (!pool_out || fixed_workers == 0) return -1;
    ss_worker_pool_t *pool = calloc(1, sizeof(*pool));
    if (!pool) return -1;
    pool->fixed_count = fixed_workers;
    pool->fixed = calloc(fixed_workers, sizeof(ss_worker_thread_t));
    if (!pool->fixed) {
        free(pool);
        return -1;
    }
    pool->handler = handler;
    pool->handler_ctx = ctx;
    pthread_mutex_init(&pool->lock, NULL);
    for (size_t i = 0; i < fixed_workers; ++i) {
        if (worker_init(&pool->fixed[i], true, pool) != 0) {
            ss_worker_pool_shutdown(pool);
            return -1;
        }
    }
    *pool_out = pool;
    return 0;
}

static bool worker_assign(ss_worker_thread_t *worker, const ss_client_job_t *job) {
    pthread_mutex_lock(&worker->lock);
    if (worker->has_job || worker->terminate) {
        pthread_mutex_unlock(&worker->lock);
        return false;
    }
    worker->job = *job;
    worker->has_job = true;
    pthread_cond_signal(&worker->cond);
    pthread_mutex_unlock(&worker->lock);
    return true;
}

static int spawn_ephemeral(ss_worker_pool_t *pool, const ss_client_job_t *job) {
    ss_worker_thread_t *worker = calloc(1, sizeof(*worker));
    if (!worker) return -1;
    worker->is_fixed = false;
    worker->pool = pool;
    worker->job = *job;
    worker->has_job = true;
    if (pthread_mutex_init(&worker->lock, NULL) != 0) {
        free(worker);
        return -1;
    }
    if (pthread_cond_init(&worker->cond, NULL) != 0) {
        pthread_mutex_destroy(&worker->lock);
        free(worker);
        return -1;
    }
    if (pthread_create(&worker->thread, NULL, worker_main, worker) != 0) {
        pthread_cond_destroy(&worker->cond);
        pthread_mutex_destroy(&worker->lock);
        free(worker);
        return -1;
    }
    pthread_detach(worker->thread);
    pthread_mutex_lock(&worker->lock);
    pthread_cond_signal(&worker->cond);
    pthread_mutex_unlock(&worker->lock);
    return 0;
}

int ss_worker_pool_submit(ss_worker_pool_t *pool, const ss_client_job_t *job) {
    if (!pool || !job) return -1;
    for (size_t i = 0; i < pool->fixed_count; ++i) {
        if (worker_assign(&pool->fixed[i], job)) {
            return 0;
        }
    }
    return spawn_ephemeral(pool, job);
}

void ss_worker_pool_shutdown(ss_worker_pool_t *pool) {
    if (!pool) return;
    pthread_mutex_lock(&pool->lock);
    pool->shutting_down = true;
    pthread_mutex_unlock(&pool->lock);
    for (size_t i = 0; i < pool->fixed_count; ++i) {
        pthread_mutex_lock(&pool->fixed[i].lock);
        pool->fixed[i].terminate = true;
        pthread_cond_signal(&pool->fixed[i].cond);
        pthread_mutex_unlock(&pool->fixed[i].lock);
        pthread_join(pool->fixed[i].thread, NULL);
        pthread_mutex_destroy(&pool->fixed[i].lock);
        pthread_cond_destroy(&pool->fixed[i].cond);
    }
    free(pool->fixed);
    pthread_mutex_destroy(&pool->lock);
    free(pool);
}
