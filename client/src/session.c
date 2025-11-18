#include "session.h"

#include "protocol.h"

#include <arpa/inet.h>
#include <errno.h>
#include <netdb.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

void session_init(ClientSession *session, ClientLogger *logger, const ClientConfig *cfg) {
    if (!session || !cfg) {
        return;
    }
    memset(session, 0, sizeof(*session));
    session->logger = logger;
    session->ns_fd = -1;
    session->user_id = 0;
    session->session_expires_unix = 0;
    session->connected = false;
    session->config = *cfg;
}

void session_close(ClientSession *session) {
    if (!session) return;
    if (session->ns_fd >= 0) {
        close(session->ns_fd);
        session->ns_fd = -1;
    }
    session->connected = false;
}

static int connect_tcp(const char *host, uint16_t port) {
    char port_str[8];
    snprintf(port_str, sizeof(port_str), "%u", port);
    struct addrinfo hints = {
        .ai_family = AF_UNSPEC,
        .ai_socktype = SOCK_STREAM,
    };
    struct addrinfo *res = NULL;
    int rc = getaddrinfo(host, port_str, &hints, &res);
    if (rc != 0) {
        errno = EINVAL;
        return -1;
    }
    int fd = -1;
    for (struct addrinfo *p = res; p; p = p->ai_next) {
        fd = socket(p->ai_family, p->ai_socktype, p->ai_protocol);
        if (fd < 0) {
            continue;
        }
        if (connect(fd, p->ai_addr, p->ai_addrlen) == 0) {
            break;
        }
        close(fd);
        fd = -1;
    }
    freeaddrinfo(res);
    return fd;
}

int session_connect_ns(ClientSession *session) {
    if (!session) {
        errno = EINVAL;
        return -1;
    }
    if (session->connected && session->ns_fd >= 0) {
        return 0;
    }
    int fd = connect_tcp(session->config.ns_host, session->config.ns_port);
    if (fd < 0) {
        return -1;
    }
    session->ns_fd = fd;
    session->connected = true;
    if (session->logger) {
        LOG_INFO(session->logger, "Connected to NS %s:%u (fd=%d)",
                 session->config.ns_host, session->config.ns_port, fd);
    }
    return 0;
}

bool session_is_logged_in(const ClientSession *session) {
    if (!session) return false;
    if (session->user_id == 0) return false;
    if (session->session_expires_unix == 0) return true;
    time_t now = time(NULL);
    return now <= session->session_expires_unix;
}

