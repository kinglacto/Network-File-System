#include "ss_log.h"

#include <errno.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#ifndef PATH_MAX
#define PATH_MAX 4096
#endif

/* SS_LOG_PERSISTENT: 1 = append logs across restarts; 0 = truncate on startup. */
#ifndef SS_LOG_PERSISTENT
#define SS_LOG_PERSISTENT 0
#endif

static FILE *g_log_file = NULL;
static pthread_mutex_t g_log_lock = PTHREAD_MUTEX_INITIALIZER;
static char g_log_path[PATH_MAX];
static char g_role[16] = "SS";

static void format_timestamp(char *buf, size_t len, const struct timespec *ts) {
    if (!buf || len == 0) {
        return;
    }
    struct tm tm;
    time_t secs = ts->tv_sec;
    gmtime_r(&secs, &tm);
    int written = snprintf(buf, len, "%04d-%02d-%02dT%02d:%02d:%02d.%03ldZ",
                           tm.tm_year + 1900, tm.tm_mon + 1, tm.tm_mday,
                           tm.tm_hour, tm.tm_min, tm.tm_sec, ts->tv_nsec / 1000000);
    if (written < 0 || (size_t)written >= len) {
        if (len > 0) {
            buf[0] = '\0';
        }
    }
}

static void ensure_log_dir(const char *path) {
    (void)path;  // directories created earlier, nothing to do here
}

int ss_log_init(const SsConfig *cfg) {
    if (!cfg) {
        errno = EINVAL;
        return -1;
    }
    ensure_log_dir(cfg->log_dir);
    char log_path[PATH_MAX];
    int ret = snprintf(log_path, sizeof(log_path), "%s/%s", cfg->log_dir, "ss.log");
    if (ret < 0 || ret >= (int)sizeof(log_path)) {
        errno = ENAMETOOLONG;
        return -1;
    }
    const char *mode = SS_LOG_PERSISTENT ? "a" : "w";
    FILE *fp = fopen(log_path, mode);
    if (!fp) {
        return -1;
    }
    setvbuf(fp, NULL, _IOLBF, 0);  // line-buffered
    pthread_mutex_lock(&g_log_lock);
    if (g_log_file) {
        fclose(g_log_file);
    }
    g_log_file = fp;
    snprintf(g_log_path, sizeof(g_log_path), "%s", log_path);
    pthread_mutex_unlock(&g_log_lock);
    return 0;
}

void ss_log_shutdown(void) {
    pthread_mutex_lock(&g_log_lock);
    if (g_log_file) {
        fflush(g_log_file);
        fclose(g_log_file);
        g_log_file = NULL;
    }
    pthread_mutex_unlock(&g_log_lock);
}

void ss_log_write(const SsLogEntry *entry) {
    if (!entry) {
        return;
    }
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    char ts_buf[64];
    format_timestamp(ts_buf, sizeof(ts_buf), &ts);
    const char *role = entry->role ? entry->role : g_role;
    const char *event = entry->event ? entry->event : "";
    const char *corr = entry->corr_id ? entry->corr_id : "";
    const char *opcode_name = entry->opcode_name ? entry->opcode_name : "";
    const char *src = entry->source_addr ? entry->source_addr : "";
    const char *dst = entry->dest_addr ? entry->dest_addr : "";
    const char *result = entry->result ? entry->result : "";
    pthread_mutex_lock(&g_log_lock);
    if (g_log_file) {
        fprintf(g_log_file,
                "%s [INFO] role=%s event=%s corr=%s opcode=0x%04x(%s) user=%llu file=%llu server=%llu src=%s:%u dst=%s:%u latency=%.3fms err=%u result=%s\n",
                ts_buf, role, event, corr, entry->opcode, opcode_name,
                (unsigned long long)entry->user_id,
                (unsigned long long)entry->file_id,
                (unsigned long long)entry->server_id,
                src, (unsigned)entry->source_port,
                dst, (unsigned)entry->dest_port,
                entry->latency_ms, entry->error_code, result);
        fflush(g_log_file);
    }
    pthread_mutex_unlock(&g_log_lock);
}

void ss_log_msg(const char *level, const char *fmt, ...) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    char ts_buf[64];
    format_timestamp(ts_buf, sizeof(ts_buf), &ts);
    pthread_mutex_lock(&g_log_lock);
    if (g_log_file) {
        fprintf(g_log_file, "%s [%s] ", ts_buf, level ? level : "INFO");
        va_list ap;
        va_start(ap, fmt);
        vfprintf(g_log_file, fmt ? fmt : "", ap);
        va_end(ap);
        fputc('\n', g_log_file);
        fflush(g_log_file);
        pthread_mutex_unlock(&g_log_lock);
        return;
    }
    pthread_mutex_unlock(&g_log_lock);

    FILE *fp = stderr;
    va_list ap;
    va_start(ap, fmt);
    fprintf(fp, "%s [%s] ", ts_buf, level ? level : "INFO");
    vfprintf(fp, fmt ? fmt : "", ap);
    fputc('\n', fp);
    va_end(ap);
}
