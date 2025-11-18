#include "ns_logger.h"

#include <stdarg.h>

static void ns_logger_copy_path(char *dst, size_t len, const char *src) {
    if (!dst || !src || len == 0) {
        return;
    }
    size_t n = strnlen(src, len - 1);
    memcpy(dst, src, n);
    dst[n] = '\0';
}

static void ns_format_timestamp(char *buf, size_t len) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    struct tm tm;
    gmtime_r(&ts.tv_sec, &tm);
    char date_part[32];
    strftime(date_part, sizeof(date_part), "%Y-%m-%dT%H:%M:%S", &tm);
    long millis = ts.tv_nsec / 1000000L;
    snprintf(buf, len, "%s.%03ldZ", date_part, millis);
}

int ns_logger_init(NsLogger *logger, const char *path, bool mirror_stderr) {
    if (!logger || !path) {
        return -1;
    }
    memset(logger, 0, sizeof(*logger));
    const char *mode = NS_LOG_PERSISTENT ? "a" : "w";
    FILE *fp = fopen(path, mode);
    if (!fp) {
        perror("fopen log");
        return -1;
    }
    logger->fp = fp;
    logger->to_stderr = mirror_stderr;
    ns_logger_copy_path(logger->path, sizeof(logger->path), path);
    if (pthread_mutex_init(&logger->mu, NULL) != 0) {
        fclose(fp);
        logger->fp = NULL;
        return -1;
    }
    return 0;
}

void ns_logger_close(NsLogger *logger) {
    if (!logger) {
        return;
    }
    if (logger->fp) {
        fflush(logger->fp);
        fclose(logger->fp);
        logger->fp = NULL;
    }
    pthread_mutex_destroy(&logger->mu);
}

void ns_logger_log(NsLogger *logger, const char *level, const char *fmt, ...) {
    if (!logger || !level || !fmt) {
        return;
    }
    char timestamp[64];
    ns_format_timestamp(timestamp, sizeof(timestamp));

    va_list args;
    va_start(args, fmt);
    va_list mirror_args;
    va_copy(mirror_args, args);
    pthread_mutex_lock(&logger->mu);
    if (logger->fp) {
        fprintf(logger->fp, "%s [%s] ", timestamp, level);
        vfprintf(logger->fp, fmt, args);
        fputc('\n', logger->fp);
        fflush(logger->fp);
    }
    pthread_mutex_unlock(&logger->mu);

    if (logger->to_stderr) {
        fprintf(stdout, "%s [%s] ", timestamp, level);
        vfprintf(stdout, fmt, mirror_args);
        fputc('\n', stdout);
    }
    va_end(mirror_args);
    va_end(args);
}

int ns_logger_clear_file(const char *path) {
    if (!path) {
        return -1;
    }
    FILE *fp = fopen(path, "w");
    if (!fp) {
        return -1;
    }
    fclose(fp);
    return 0;
}
