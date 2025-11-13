#ifndef SS_UTIL_H
#define SS_UTIL_H

#include "common.h"

int ss_mkdir_p(const char *path, mode_t mode);
int ss_read_file(const char *path, char **out_buf, size_t *out_len);
int ss_write_file_atomic(const char *path, const void *data, size_t len, mode_t mode);
int ss_fsync_fd(int fd);
int ss_fsync_dir(const char *path);
uint64_t ss_now_sec(void);
uint64_t ss_now_millis(void);

#endif
