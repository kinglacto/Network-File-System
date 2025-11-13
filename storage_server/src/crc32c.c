#include "ss/crc32c.h"

#include <pthread.h>

static uint32_t crc32c_table[256];
static pthread_once_t crc32c_once = PTHREAD_ONCE_INIT;

static void crc32c_init_table(void) {
    uint32_t poly = 0x1EDC6F41;
    for (uint32_t i = 0; i < 256; ++i) {
        uint32_t crc = i;
        for (int j = 0; j < 8; ++j) {
            if (crc & 1) {
                crc = (crc >> 1) ^ poly;
            } else {
                crc >>= 1;
            }
        }
        crc32c_table[i] = crc;
    }
}

void ss_crc32c_global_init(void) {
    pthread_once(&crc32c_once, crc32c_init_table);
}

uint32_t ss_crc32c(uint32_t crc, const void *data, size_t len) {
    crc = ~crc;
    const uint8_t *buf = data;
    for (size_t i = 0; i < len; ++i) {
        crc = crc32c_table[(crc ^ buf[i]) & 0xFF] ^ (crc >> 8);
    }
    return ~crc;
}
