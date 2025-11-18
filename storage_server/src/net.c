#include "ss_net.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/select.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <sys/types.h>
#include <unistd.h>

static int set_nonblocking(int fd, int nonblock) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0) {
        return -1;
    }
    if (nonblock) {
        flags |= O_NONBLOCK;
    } else {
        flags &= ~O_NONBLOCK;
    }
    return fcntl(fd, F_SETFL, flags);
}

static int set_common_sockopts(int fd) {
    int on = 1;
    if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &on, sizeof(on)) != 0) {
        return -1;
    }
#ifdef SO_REUSEPORT
    setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &on, sizeof(on));
#endif
    return 0;
}

int ss_net_listen(const char *addr, uint16_t port, int backlog) {
    char port_str[16];
    snprintf(port_str, sizeof(port_str), "%u", (unsigned)port);
    struct addrinfo hints;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_PASSIVE;
    struct addrinfo *res = NULL;
    int rc = getaddrinfo(addr && addr[0] ? addr : NULL, port_str, &hints, &res);
    if (rc != 0) {
        errno = EINVAL;
        return -1;
    }
    int listen_fd = -1;
    for (struct addrinfo *ai = res; ai; ai = ai->ai_next) {
        int fd = socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
        if (fd < 0) {
            continue;
        }
        if (set_common_sockopts(fd) != 0) {
            close(fd);
            continue;
        }
        if (bind(fd, ai->ai_addr, ai->ai_addrlen) != 0) {
            close(fd);
            continue;
        }
        if (listen(fd, backlog) != 0) {
            close(fd);
            continue;
        }
#ifdef SO_NOSIGPIPE
        int nosig = 1;
        setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &nosig, sizeof(nosig));
#endif
        listen_fd = fd;
        break;
    }
    freeaddrinfo(res);
    if (listen_fd < 0) {
        errno = EADDRNOTAVAIL;
    }
    return listen_fd;
}

int ss_net_connect(const char *addr, uint16_t port, int timeout_ms) {
    if (!addr) {
        errno = EINVAL;
        return -1;
    }
    char port_str[16];
    snprintf(port_str, sizeof(port_str), "%u", (unsigned)port);
    struct addrinfo hints;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = 0;
    struct addrinfo *res = NULL;
    int rc = getaddrinfo(addr, port_str, &hints, &res);
    if (rc != 0) {
        errno = EINVAL;
        return -1;
    }
    int sock = -1;
    for (struct addrinfo *ai = res; ai; ai = ai->ai_next) {
        int fd = socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
        if (fd < 0) {
            continue;
        }
        if (timeout_ms > 0) {
            if (set_nonblocking(fd, 1) != 0) {
                close(fd);
                continue;
            }
        }
        rc = connect(fd, ai->ai_addr, ai->ai_addrlen);
        if (rc == 0) {
            if (timeout_ms > 0) {
                set_nonblocking(fd, 0);
            }
#ifdef SO_NOSIGPIPE
            int nosig = 1;
            setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &nosig, sizeof(nosig));
#endif
            sock = fd;
            break;
        } else if (rc < 0 && errno == EINPROGRESS && timeout_ms > 0) {
            fd_set wfds;
            FD_ZERO(&wfds);
            FD_SET(fd, &wfds);
            struct timeval tv;
            tv.tv_sec = timeout_ms / 1000;
            tv.tv_usec = (timeout_ms % 1000) * 1000;
            rc = select(fd + 1, NULL, &wfds, NULL, &tv);
            if (rc > 0) {
                int err = 0;
                socklen_t errlen = sizeof(err);
                if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &errlen) == 0 && err == 0) {
                    set_nonblocking(fd, 0);
                    sock = fd;
                    break;
                }
                errno = err;
            } else if (rc == 0) {
                errno = ETIMEDOUT;
            }
        }
        close(fd);
    }
    freeaddrinfo(res);
    return sock;
}

int ss_net_accept(int listen_fd, char *ip_buf, size_t ip_buf_len, uint16_t *port_out) {
    struct sockaddr_storage addr;
    socklen_t len = sizeof(addr);
    int fd = accept(listen_fd, (struct sockaddr *)&addr, &len);
    if (fd < 0) {
        return -1;
    }
#ifdef SO_NOSIGPIPE
    int nosig = 1;
    setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &nosig, sizeof(nosig));
#endif
    if (ip_buf && ip_buf_len > 0) {
        void *src = NULL;
        if (addr.ss_family == AF_INET) {
            struct sockaddr_in *sin = (struct sockaddr_in *)&addr;
            src = &sin->sin_addr;
            if (port_out) {
                *port_out = ntohs(sin->sin_port);
            }
        } else if (addr.ss_family == AF_INET6) {
            struct sockaddr_in6 *sin6 = (struct sockaddr_in6 *)&addr;
            src = &sin6->sin6_addr;
            if (port_out) {
                *port_out = ntohs(sin6->sin6_port);
            }
        }
        if (src) {
            inet_ntop(addr.ss_family, src, ip_buf, ip_buf_len);
        } else {
            if (ip_buf_len > 0) {
                ip_buf[0] = '\0';
            }
        }
    }
    return fd;
}

int ss_net_set_timeouts(int fd, int recv_timeout_ms, int send_timeout_ms) {
    if (recv_timeout_ms > 0) {
        struct timeval tv = {.tv_sec = recv_timeout_ms / 1000,
                             .tv_usec = (recv_timeout_ms % 1000) * 1000};
        if (setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv)) != 0) {
            return -1;
        }
    }
    if (send_timeout_ms > 0) {
        struct timeval tv = {.tv_sec = send_timeout_ms / 1000,
                             .tv_usec = (send_timeout_ms % 1000) * 1000};
        if (setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv)) != 0) {
            return -1;
        }
    }
    return 0;
}

int ss_net_close(int fd) {
    if (fd >= 0) {
        return close(fd);
    }
    errno = EBADF;
    return -1;
}
