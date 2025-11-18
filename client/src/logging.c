#include "logging.h"

#include <pthread.h>
#include <stdarg.h>
#include <stdint.h>
#include <string.h>
#include <time.h>

static void copy_path(char *dst, size_t len, const char *src) {
    if (!dst || !src || len == 0) {
        return;
    }
    size_t n = strnlen(src, len - 1);
    memcpy(dst, src, n);
    dst[n] = '\0';
}

static void format_timestamp(char *buf, size_t len) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    struct tm tm;
    gmtime_r(&ts.tv_sec, &tm);
    char date_part[32];
    strftime(date_part, sizeof(date_part), "%Y-%m-%dT%H:%M:%S", &tm);
    long millis = ts.tv_nsec / 1000000L;
    snprintf(buf, len, "%s.%03ldZ", date_part, millis);
}

int log_init(ClientLogger *logger, const char *path, bool mirror_stderr) {
    if (!logger || !path) {
        return -1;
    }
    memset(logger, 0, sizeof(*logger));
    FILE *fp = fopen(path, "a");
    if (!fp) {
        perror("fopen log");
        return -1;
    }
    logger->fp = fp;
    logger->mirror_stderr = mirror_stderr;
    copy_path(logger->path, sizeof(logger->path), path);
    if (pthread_mutex_init(&logger->mu, NULL) != 0) {
        fclose(fp);
        logger->fp = NULL;
        return -1;
    }
    return 0;
}

void log_close(ClientLogger *logger) {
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

void log_clear(const char *path) {
    if (!path) {
        return;
    }
    FILE *fp = fopen(path, "w");
    if (fp) {
        fclose(fp);
    }
}

void log_format_corr(const uint8_t corr_id[16], char out[37]) {
    static const char hex[] = "0123456789abcdef";
    if (!out) {
        return;
    }
    for (int i = 0; i < 16; ++i) {
        out[i * 2] = hex[(corr_id[i] >> 4) & 0xF];
        out[i * 2 + 1] = hex[corr_id[i] & 0xF];
    }
    out[32] = '\0';
}

void log_msg(ClientLogger *logger, const char *level, const char *fmt, ...) {
    if (!logger || !level || !fmt) {
        return;
    }
    char ts[64];
    format_timestamp(ts, sizeof(ts));
    va_list args;
    va_start(args, fmt);
    va_list copy;
    va_copy(copy, args);
    pthread_mutex_lock(&logger->mu);
    if (logger->fp) {
        fprintf(logger->fp, "%s [%s] ", ts, level);
        vfprintf(logger->fp, fmt, args);
        fputc('\n', logger->fp);
        fflush(logger->fp);
    }
    pthread_mutex_unlock(&logger->mu);
    if (logger->mirror_stderr) {
        fprintf(stderr, "%s [%s] ", ts, level);
        vfprintf(stderr, fmt, copy);
        fputc('\n', stderr);
    }
    va_end(copy);
    va_end(args);
}
