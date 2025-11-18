#ifndef CLIENT_SESSION_H
#define CLIENT_SESSION_H

#include "config.h"
#include "logging.h"

#include <stdint.h>
#include <stdbool.h>

typedef struct {
    int ns_fd;
    ClientConfig config;
    ClientLogger *logger;
    char username[64];
    uint64_t user_id;
    int64_t session_expires_unix;
    bool connected;
} ClientSession;

void session_init(ClientSession *session, ClientLogger *logger, const ClientConfig *cfg);
void session_close(ClientSession *session);
int session_connect_ns(ClientSession *session);
bool session_is_logged_in(const ClientSession *session);

#endif /* CLIENT_SESSION_H */
