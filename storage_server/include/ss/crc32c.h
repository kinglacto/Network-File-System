#ifndef SS_CRC32C_H
#define SS_CRC32C_H

#include "common.h"

void ss_crc32c_global_init(void);
uint32_t ss_crc32c(uint32_t crc, const void *data, size_t len);

#endif
