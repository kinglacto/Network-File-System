#ifndef SS_LOGGER_H
#define SS_LOGGER_H

#include "common.h"

typedef struct {
    FILE *fp;
    pthread_mutex_t lock;
    char path[SS_MAX_PATH];
} ss_logger_t;

int ss_logger_init(ss_logger_t *logger, const char *root);
void ss_logger_close(ss_logger_t *logger);
void ss_logger_log(ss_logger_t *logger, const char *fmt, ...) __attribute__((format(printf, 2, 3)));

#endif
