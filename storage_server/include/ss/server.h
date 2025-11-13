#ifndef SS_SERVER_H
#define SS_SERVER_H

#include "common.h"
#include "config.h"
#include "jwt.h"
#include "logger.h"
#include "session.h"
#include "storage.h"

typedef struct ss_worker_pool ss_worker_pool_t;
struct ss_file_notify;

typedef struct {
    ss_config_t config;
    ss_logger_t logger;
    ss_storage_t storage;
    ss_session_manager_t sessions;
    ss_jwt_validator_t jwt;

    atomic_uint_fast64_t busy;

    int client_listener;
    int control_listener;

    pthread_t acceptor_thread;
    pthread_t ns_thread;
    bool acceptor_running;
    int ns_sock;
    bool ns_running;
    pthread_mutex_t notify_lock;
    pthread_cond_t notify_cond;
    struct ss_file_notify *notify_head;
    struct ss_file_notify *notify_tail;
    time_t last_heartbeat;

    ss_worker_pool_t *worker_pool;
    bool shutting_down;
} ss_server_t;

int ss_server_init(ss_server_t *server, const ss_config_t *config);
void ss_server_shutdown(ss_server_t *server);
int ss_server_run(ss_server_t *server);

#endif
