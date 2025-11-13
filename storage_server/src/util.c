#include "ss/util.h"

#include <libgen.h>

int ss_mkdir_p(const char *path, mode_t mode) {
    if (!path) {
        errno = EINVAL;
        return -1;
    }
    char tmp[SS_MAX_PATH];
    int n = snprintf(tmp, sizeof(tmp), "%s", path);
    if (n < 0 || (size_t)n >= sizeof(tmp)) {
        errno = ENAMETOOLONG;
        return -1;
    }

    size_t len = strlen(tmp);
    if (tmp[len - 1] == '/') {
        tmp[len - 1] = '\0';
        len = strlen(tmp);
    }

    if (len == 0) {
        return -1;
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

int ss_read_file(const char *path, char **out_buf, size_t *out_len) {
    if (!path) {
        errno = EINVAL;
        return -1;
    }

    if (!path || !out_buf || !out_len) {
        return -1;
    }
    *out_buf = NULL;
    *out_len = 0;
    int fd = open(path, O_RDONLY);
    if (fd < 0) {
        return -1;
    }
    struct stat st;
    if (fstat(fd, &st) != 0) {
        close(fd);
        return -1;
    }
    size_t len = st.st_size;
    char *buf = malloc(len + 1);
    if (!buf) {
        close(fd);
        return -1;
    }
    ssize_t read_total = 0;
    while (read_total < (ssize_t)len) {
        ssize_t n = read(fd, buf + read_total, len - read_total);
        if (n < 0) {
            if (errno == EINTR) continue;
            free(buf);
            close(fd);
            return -1;
        }
        if (n == 0) break;
        read_total += n;
    }
    buf[read_total] = '\0';
    close(fd);
    *out_buf = buf;
    *out_len = (size_t)read_total;
    return 0;
}

int ss_fsync_fd(int fd) {
    if (fd < 0) {
        return -1;
    }
    if (fsync(fd) != 0) {
        return -1;
    }
    return 0;
}

int ss_write_file_atomic(const char *path, const void *data, size_t len, mode_t mode) {
    if (!path || !data) {
        return -1;
    }
    char tmp_path[SS_MAX_PATH];
    snprintf(tmp_path, sizeof(tmp_path), "%s.tmp.%d", path, getpid());
    int fd = open(tmp_path, O_WRONLY | O_CREAT | O_TRUNC, mode);
    if (fd < 0) {
        return -1;
    }
    size_t written = 0;
    const uint8_t *ptr = data;
    while (written < len) {
        ssize_t n = write(fd, ptr + written, len - written);
        if (n < 0) {
            if (errno == EINTR) continue;
            close(fd);
            unlink(tmp_path);
            return -1;
        }

        if (n == 0) {
            // Unexpected short write
            errno = EIO;
            close(fd);
            unlink(tmp_path);
            return -1;
        }
        written += (size_t)n;
    }
    if (ss_fsync_fd(fd) != 0) {
        close(fd);
        unlink(tmp_path);
        return -1;
    }
    close(fd);
    if (rename(tmp_path, path) != 0) {
        unlink(tmp_path);
        return -1;
    }
    char path_copy[SS_MAX_PATH];
    snprintf(path_copy, sizeof(path_copy), "%s", path);
    char *dir = dirname(path_copy);
    if (dir) {
        ss_fsync_dir(dir);
    }
    return 0;
}

int ss_fsync_dir(const char *path) {
    int fd = open(path, O_RDONLY | O_DIRECTORY);
    if (fd < 0) {
        return -1;
    }
    int rc = ss_fsync_fd(fd);
    close(fd);
    return rc;
}

uint64_t ss_now_sec(void) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (uint64_t)ts.tv_sec;
}


uint64_t ss_now_millis(void) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (uint64_t)ts.tv_sec * 1000ULL + (uint64_t)(ts.tv_nsec / 1000000ULL);
}
