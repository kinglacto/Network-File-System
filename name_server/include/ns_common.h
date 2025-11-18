#ifndef NS_COMMON_H
#define NS_COMMON_H

#include <errno.h>
#include <inttypes.h>
#include <limits.h>
#include <pthread.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#define NS_DEFAULT_CLIENT_PORT 7000
#define NS_DEFAULT_SS_PORT 7001

#define NS_MAX_USERNAME 64
#define NS_MAX_FILENAME 256
#define NS_MAX_ADDR 128

#define NS_ARRAY_LEN(arr) (sizeof(arr) / sizeof((arr)[0]))

static inline uint64_t ns_now_seconds(void) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (uint64_t)ts.tv_sec;
}

#endif /* NS_COMMON_H */
