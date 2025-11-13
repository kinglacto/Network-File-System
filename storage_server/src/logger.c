#include "ss/logger.h"

#include <time.h>
#include <stdarg.h>

int ss_logger_init(ss_logger_t *logger, const char *root) {
    if (!logger || !root) {
        return -1;
    }
    memset(logger, 0, sizeof(*logger));
    if (pthread_mutex_init(&logger->lock, NULL) != 0) {
        return -1;
    }

    char dir[SS_MAX_PATH];
    snprintf(dir, sizeof(dir), "%s/%s", root, SS_LOG_DIR);
    if (mkdir(dir, 0755) != 0 && errno != EEXIST) {
        return -1;
    }

    int written = snprintf(logger->path, sizeof(logger->path), "%s/server.log", dir);
    if (written < 0 || (size_t)written >= sizeof(logger->path)) {
        return -1;
    }
    logger->fp = fopen(logger->path, "a");
    if (!logger->fp) {
        return -1;
    }
    setvbuf(logger->fp, NULL, _IOLBF, 0);
    return 0;
}

void ss_logger_close(ss_logger_t *logger) {
    if (!logger) {
        return;
    }
    if (logger->fp) {
        fclose(logger->fp);
        logger->fp = NULL;
    }
    pthread_mutex_destroy(&logger->lock);
}

void ss_logger_log(ss_logger_t *logger, const char *fmt, ...) {
    if (!logger || !logger->fp) {
        return;
    }
    pthread_mutex_lock(&logger->lock);
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    struct tm tm_res;
    localtime_r(&ts.tv_sec, &tm_res);
    char timebuf[64];
    strftime(timebuf, sizeof(timebuf), "%Y-%m-%d %H:%M:%S", &tm_res);
    fprintf(logger->fp, "[%s.%03ld] ", timebuf, ts.tv_nsec / 1000000);

    va_list ap;
    va_start(ap, fmt);
    vfprintf(logger->fp, fmt, ap);
    va_end(ap);
    fputc('\n', logger->fp);
    pthread_mutex_unlock(&logger->lock);
}
