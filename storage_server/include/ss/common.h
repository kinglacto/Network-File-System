#ifndef SS_COMMON_H
#define SS_COMMON_H

#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <pthread.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <stdatomic.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <sys/types.h>
#include <unistd.h>

#define SS_DEFAULT_CLIENT_PORT 7200
#define SS_DEFAULT_CONTROL_PORT 7201
#define SS_DEFAULT_NS_ADDR "127.0.0.1"
#define SS_DEFAULT_NS_PORT 7001
#define SS_DEFAULT_DATA_ROOT "/var/ss/data"
#define SS_MAX_PATH 4096
#define SS_CORRID_LEN 16

#define SS_ARRAY_LEN(x) (sizeof(x) / sizeof((x)[0]))

#define SS_LOG_DIR "logs"
#define SS_FILES_JSON "files.json"
#define SS_SERVER_META "server.meta"

typedef enum {
    SS_OK = 0,
    SS_ERR_BAD_REQUEST = 1001,
    SS_ERR_VERSION_UNSUPPORTED = 1002,
    SS_ERR_UNAUTHORIZED = 1101,
    SS_ERR_SESSION_EXPIRED = 1102,
    SS_ERR_FORBIDDEN = 1103,
    SS_ERR_NOT_FOUND = 1204,
    SS_ERR_NAME_EXISTS = 1205,
    SS_ERR_FILE_LOCKED = 1210,
    SS_ERR_CONFLICT = 1211,
    SS_ERR_SS_UNAVAILABLE = 1301,
    SS_ERR_STREAM_INTERRUPTED = 1302,
    SS_ERR_EXECUTION_FAILED = 1401,
    SS_ERR_INTERNAL = 1500,
    SS_ERR_NOT_IMPLEMENTED = 1900,
} ss_error_t;

static inline int ss_set_nonblocking(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0) {
        return -1;
    }
    if (fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) {
        return -1;
    }
    return 0;
}

static inline int ss_set_cloexec(int fd) {
    int flags = fcntl(fd, F_GETFD, 0);
    if (flags < 0) {
        return -1;
    }
    if (fcntl(fd, F_SETFD, flags | FD_CLOEXEC) < 0) {
        return -1;
    }
    return 0;
}

#endif
