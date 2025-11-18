#ifndef SS_LOG_H
#define SS_LOG_H

#include <stdint.h>

#include "ss_config.h"

typedef struct {
    const char *role;          // e.g., "SS"
    const char *event;         // e.g., "request", "heartbeat"
    const char *corr_id;       // printable CorrId (UUID)
    uint16_t opcode;
    const char *opcode_name;
    uint64_t user_id;
    uint64_t file_id;
    uint64_t server_id;
    const char *source_addr;
    uint16_t source_port;
    const char *dest_addr;
    uint16_t dest_port;
    double latency_ms;
    uint32_t error_code;
    const char *result;        // e.g., "OK" or "ERROR"
} SsLogEntry;

int ss_log_init(const SsConfig *cfg);
void ss_log_shutdown(void);
void ss_log_write(const SsLogEntry *entry);
void ss_log_msg(const char *level, const char *fmt, ...);

#endif
