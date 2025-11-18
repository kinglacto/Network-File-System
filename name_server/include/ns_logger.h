#ifndef NS_LOGGER_H
#define NS_LOGGER_H

#include "ns_common.h"

#ifndef NS_LOG_PERSISTENT
#define NS_LOG_PERSISTENT 0
#endif

typedef struct NsLogger {
    FILE *fp;
    pthread_mutex_t mu;
    bool to_stderr;
    char path[PATH_MAX];
} NsLogger;

int ns_logger_init(NsLogger *logger, const char *path, bool mirror_stderr);
void ns_logger_close(NsLogger *logger);
void ns_logger_log(NsLogger *logger, const char *level, const char *fmt, ...)
    __attribute__((format(printf, 3, 4)));
int ns_logger_clear_file(const char *path);

#define NS_LOG_INFO(logger, fmt, ...) ns_logger_log((logger), "INFO", fmt, ##__VA_ARGS__)
#define NS_LOG_WARN(logger, fmt, ...) ns_logger_log((logger), "WARN", fmt, ##__VA_ARGS__)
#define NS_LOG_ERROR(logger, fmt, ...) ns_logger_log((logger), "ERROR", fmt, ##__VA_ARGS__)

#endif /* NS_LOGGER_H */
