#ifndef SS_LAYOUT_H
#define SS_LAYOUT_H

#include <stdint.h>

#include "ss_config.h"

typedef struct {
    uint64_t server_id;
    uint64_t free_bytes;
    uint64_t files_count;
    uint64_t busy;
} SsServerMeta;

int ss_layout_prepare_root(const SsConfig *cfg);
int ss_layout_load_server_meta(const SsConfig *cfg, SsServerMeta *meta);
int ss_layout_save_server_meta(const SsConfig *cfg, const SsServerMeta *meta);
int ss_layout_refresh_free_bytes(const SsConfig *cfg, SsServerMeta *meta);

#endif
