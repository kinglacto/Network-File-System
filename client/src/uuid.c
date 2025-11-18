#include "uuid.h"

#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>

static void uuid_set_version(uint8_t out[16]) {
    out[6] = (out[6] & 0x0F) | 0x40;  // version 4
    out[8] = (out[8] & 0x3F) | 0x80;  // variant 1
}

int uuid_v4(uint8_t out[16]) {
    if (!out) {
        errno = EINVAL;
        return -1;
    }
    int fd = open("/dev/urandom", O_RDONLY);
    if (fd < 0) {
        return -1;
    }
    ssize_t got = read(fd, out, 16);
    close(fd);
    if (got != 16) {
        errno = EIO;
        return -1;
    }
    uuid_set_version(out);
    return 0;
}

