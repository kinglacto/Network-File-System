#ifndef SS_WORKER_H
#define SS_WORKER_H

#include "common.h"

typedef struct {
    int fd;
    struct sockaddr_storage addr;
    socklen_t addr_len;
} ss_client_job_t;

typedef int (*ss_connection_handler_t)(void *ctx, const ss_client_job_t *job);

typedef struct ss_worker_pool ss_worker_pool_t;

int ss_worker_pool_init(ss_worker_pool_t **pool_out, size_t fixed_workers, ss_connection_handler_t handler, void *ctx);
int ss_worker_pool_submit(ss_worker_pool_t *pool, const ss_client_job_t *job);
void ss_worker_pool_shutdown(ss_worker_pool_t *pool);

#endif
