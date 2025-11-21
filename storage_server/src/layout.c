#include "ss_layout.h"

#include <ctype.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <sys/types.h>
#include <unistd.h>

#ifndef PATH_MAX
#define PATH_MAX 4096
#endif

static int mkdir_p(const char *path, mode_t mode) {
    if (!path || path[0] == '\0') {
        errno = EINVAL;
        return -1;
    }
    char tmp[PATH_MAX];
    snprintf(tmp, sizeof(tmp), "%s", path);
    size_t len = strlen(tmp);
    if (len == 0) {
        errno = EINVAL;
        return -1;
    }
    if (tmp[len - 1] == '/' && len > 1) {
        tmp[len - 1] = '\0';
    }
    for (char *p = tmp + 1; *p; ++p) {
        if (*p == '/') {
            *p = '\0';
            if (mkdir(tmp, mode) != 0 && errno != EEXIST) {
                return -1;
            }
            *p = '/';
        }
    }
    if (mkdir(tmp, mode) != 0 && errno != EEXIST) {
        return -1;
    }
    return 0;
}

static int write_default_files_json(const char *path) {
    FILE *f = fopen(path, "wx");
    if (!f) {
        if (errno == EEXIST) {
            return 0;
        }
        return -1;
    }
    fputs("{\n  \"files\": {}\n}\n", f);
    if (fflush(f) != 0) {
        fclose(f);
        return -1;
    }
    if (fsync(fileno(f)) != 0) {
        fclose(f);
        return -1;
    }
    fclose(f);
    return 0;
}

static int ensure_files_json(const SsConfig *cfg) {
    if (!cfg) {
        errno = EINVAL;
        return -1;
    }
    if (access(cfg->files_json_path, F_OK) == 0) {
        return 0;
    }
    return write_default_files_json(cfg->files_json_path);
}

static int read_entire_file(const char *path, char **out_buf, size_t *out_len) {
    if (!path || !out_buf || !out_len) {
        errno = EINVAL;
        return -1;
    }
    FILE *f = fopen(path, "rb");
    if (!f) {
        return -1;
    }
    if (fseek(f, 0, SEEK_END) != 0) {
        fclose(f);
        return -1;
    }
    long sz = ftell(f);
    if (sz < 0) {
        fclose(f);
        errno = EIO;
        return -1;
    }
    if (fseek(f, 0, SEEK_SET) != 0) {
        fclose(f);
        return -1;
    }
    char *buf = malloc((size_t)sz + 1);
    if (!buf) {
        fclose(f);
        return -1;
    }
    size_t read_sz = fread(buf, 1, (size_t)sz, f);
    fclose(f);
    if (read_sz != (size_t)sz) {
        free(buf);
        errno = EIO;
        return -1;
    }
    buf[sz] = '\0';
    *out_buf = buf;
    *out_len = (size_t)sz;
    return 0;
}

static int json_extract_u64(const char *json, const char *key, uint64_t *out) {
    if (!json || !key || !out) {
        return -1;
    }
    char pattern[128];
    snprintf(pattern, sizeof(pattern), "\"%s\"", key);
    const char *pos = strstr(json, pattern);
    if (!pos) {
        return -1;
    }
    pos += strlen(pattern);
    pos = strchr(pos, ':');
    if (!pos) {
        return -1;
    }
    pos++;
    while (*pos && isspace((unsigned char)*pos)) {
        pos++;
    }
    errno = 0;
    char *endptr = NULL;
    unsigned long long value = strtoull(pos, &endptr, 10);
    if (errno != 0 || endptr == pos) {
        return -1;
    }
    *out = (uint64_t)value;
    return 0;
}

static int parse_server_meta_json(const char *json, SsServerMeta *meta) {
    if (!json || !meta) {
        return -1;
    }
    SsServerMeta tmp = {0, 0, 0, 0};
    /* We intentionally ignore any persisted server_id; SS always registers
       with server_id=0 and accepts a fresh assignment each run. */
    (void)json_extract_u64(json, "server_id", &tmp.server_id);
    (void)json_extract_u64(json, "free_bytes", &tmp.free_bytes);
    (void)json_extract_u64(json, "used_bytes", &tmp.used_bytes);
    (void)json_extract_u64(json, "busy", &tmp.busy);
    *meta = tmp;
    return 0;
}

static int write_server_meta_file(const char *path, const SsServerMeta *meta) {
    if (!path || !meta) {
        errno = EINVAL;
        return -1;
    }
    char tmp_path[PATH_MAX];
    snprintf(tmp_path, sizeof(tmp_path), "%s.tmp", path);
    FILE *f = fopen(tmp_path, "w");
    if (!f) {
        return -1;
    }
    fprintf(f,
            "{\n"
            "  \"server_id\": %llu,\n"
            "  \"free_bytes\": %llu,\n"
            "  \"used_bytes\": %llu,\n"
            "  \"busy\": %llu\n"
            "}\n",
            (unsigned long long)meta->server_id,
            (unsigned long long)meta->free_bytes,
            (unsigned long long)meta->used_bytes,
            (unsigned long long)meta->busy);
    if (fflush(f) != 0) {
        fclose(f);
        unlink(tmp_path);
        return -1;
    }
    if (fsync(fileno(f)) != 0) {
        fclose(f);
        unlink(tmp_path);
        return -1;
    }
    fclose(f);
    if (rename(tmp_path, path) != 0) {
        unlink(tmp_path);
        return -1;
    }
    return 0;
}

int ss_layout_prepare_root(const SsConfig *cfg) {
    if (!cfg) {
        errno = EINVAL;
        return -1;
    }
    if (mkdir_p(cfg->data_root, 0755) != 0) {
        perror("mkdir data_root");
        return -1;
    }
    if (mkdir_p(cfg->log_dir, 0755) != 0) {
        perror("mkdir log_dir");
        return -1;
    }
    if (ensure_files_json(cfg) != 0) {
        perror("ensure files.json");
        return -1;
    }
    return 0;
}

int ss_layout_refresh_free_bytes(const SsConfig *cfg, SsServerMeta *meta) {
    if (!cfg || !meta) {
        errno = EINVAL;
        return -1;
    }
    struct statvfs statbuf;
    if (statvfs(cfg->data_root, &statbuf) != 0) {
        return -1;
    }
    unsigned long long free_bytes = (unsigned long long)statbuf.f_bsize * (unsigned long long)statbuf.f_bavail;
    meta->free_bytes = (uint64_t)free_bytes;
    return 0;
}

int ss_layout_load_server_meta(const SsConfig *cfg, SsServerMeta *meta) {
    if (!cfg || !meta) {
        errno = EINVAL;
        return -1;
    }
    SsServerMeta local = {0, 0, 0, 0};
    char *buffer = NULL;
    size_t len = 0;
    if (access(cfg->server_meta_path, F_OK) == 0) {
        if (read_entire_file(cfg->server_meta_path, &buffer, &len) == 0) {
            if (parse_server_meta_json(buffer, &local) != 0) {
                fprintf(stderr, "Warning: server.meta corrupt, reinitializing.\n");
                memset(&local, 0, sizeof(local));
            }
        } else {
            fprintf(stderr, "Warning: failed to read server.meta (%s), reinitializing.\n", strerror(errno));
        }
    }
    free(buffer);
    if (ss_layout_refresh_free_bytes(cfg, &local) != 0) {
        local.free_bytes = 0;
    }
    *meta = local;
    if (ss_layout_save_server_meta(cfg, meta) != 0) {
        perror("persist server.meta");
        return -1;
    }
    return 0;
}

int ss_layout_save_server_meta(const SsConfig *cfg, const SsServerMeta *meta) {
    if (!cfg || !meta) {
        errno = EINVAL;
        return -1;
    }
    return write_server_meta_file(cfg->server_meta_path, meta);
}
