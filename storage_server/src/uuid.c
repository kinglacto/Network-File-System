#include "ss_uuid.h"

#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static void uuid_set_version(uint8_t out[16]) {
    out[6] = (out[6] & 0x0F) | 0x40;  // version 4
    out[8] = (out[8] & 0x3F) | 0x80;  // variant 1
}

int ss_uuid_v4(uint8_t out[16]) {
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

static int hex_to_int(char c) {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    if (c >= 'A' && c <= 'F') return c - 'A' + 10;
    return -1;
}

int ss_uuid_from_string(const char *str, uint8_t out[16]) {
    if (!str || !out) {
        errno = EINVAL;
        return -1;
    }
    if (strlen(str) != 36) {
        errno = EINVAL;
        return -1;
    }
    int positions[] = {8, 13, 18, 23};
    for (size_t i = 0; i < sizeof(positions) / sizeof(positions[0]); ++i) {
        if (str[positions[i]] != '-') {
            errno = EINVAL;
            return -1;
        }
    }
    char hexstr[33];
    int idx = 0;
    for (int i = 0; i < 36; ++i) {
        if (str[i] == '-') {
            continue;
        }
        if (idx >= 32) {
            errno = EINVAL;
            return -1;
        }
        hexstr[idx++] = str[i];
    }
    if (idx != 32) {
        errno = EINVAL;
        return -1;
    }
    for (int i = 0; i < 16; ++i) {
        int hi = hex_to_int(hexstr[i * 2]);
        int lo = hex_to_int(hexstr[i * 2 + 1]);
        if (hi < 0 || lo < 0) {
            errno = EINVAL;
            return -1;
        }
        out[i] = (uint8_t)((hi << 4) | lo);
    }
    return 0;
}

void ss_uuid_to_string(const uint8_t in[16], char out[37]) {
    static const char *hex = "0123456789abcdef";
    if (!in || !out) {
        return;
    }
    int pos = 0;
    for (int i = 0; i < 16; ++i) {
        out[pos++] = hex[in[i] >> 4];
        out[pos++] = hex[in[i] & 0x0F];
        if (i == 3 || i == 5 || i == 7 || i == 9) {
            out[pos++] = '-';
        }
    }
    out[36] = '\0';
}
