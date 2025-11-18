#ifndef CLIENT_LOGGING_H
#define CLIENT_LOGGING_H

#include <stdbool.h>
#include <stdio.h>
#include <pthread.h>
#include <stdint.h>

typedef struct {
    FILE *fp;
    bool mirror_stderr;
    char path[256];
    pthread_mutex_t mu;
} ClientLogger;

int log_init(ClientLogger *logger, const char *path, bool mirror_stderr);
void log_close(ClientLogger *logger);
void log_clear(const char *path);
void log_msg(ClientLogger *logger, const char *level, const char *fmt, ...);

#define LOG_INFO(logger, ...) log_msg((logger), "INFO", __VA_ARGS__)
#define LOG_WARN(logger, ...) log_msg((logger), "WARN", __VA_ARGS__)
#define LOG_ERROR(logger, ...) log_msg((logger), "ERROR", __VA_ARGS__)
#define LOG_DEBUG(logger, ...) log_msg((logger), "DEBUG", __VA_ARGS__)

void log_format_corr(const uint8_t corr_id[16], char out[37]);

#endif /* CLIENT_LOGGING_H */
