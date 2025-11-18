#ifndef SS_UUID_H
#define SS_UUID_H

#include <stdint.h>

int ss_uuid_v4(uint8_t out[16]);
void ss_uuid_to_string(const uint8_t in[16], char out[37]);
int ss_uuid_from_string(const char *str, uint8_t out[16]);

#endif
