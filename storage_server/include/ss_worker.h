#ifndef SS_WORKER_H
#define SS_WORKER_H

#include <pthread.h>
#include <stdint.h>

#include "ss_context.h"

typedef struct {
    int fd;
    char remote_ip[64];
    uint16_t remote_port;
} SsClientConn;

typedef struct SsWorkerPool SsWorkerPool;

int ss_worker_pool_init(SsWorkerPool **pool_out, SsContext *ctx, size_t base_workers);
void ss_worker_pool_shutdown(SsWorkerPool *pool);
void ss_worker_pool_destroy(SsWorkerPool *pool);
int ss_worker_pool_enqueue(SsWorkerPool *pool, const SsClientConn *conn);

#endif
