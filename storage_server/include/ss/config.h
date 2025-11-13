#ifndef SS_CONFIG_H
#define SS_CONFIG_H

#include "common.h"

typedef struct {
    char data_root[SS_MAX_PATH];
    char ns_addr[256];
    char ns_public_key[SS_MAX_PATH];
    uint16_t client_port;
    uint16_t control_port;
    uint16_t ns_port;
    uint64_t configured_server_id;
} ss_config_t;

int ss_config_init(ss_config_t *cfg);
int ss_config_parse(ss_config_t *cfg, int argc, char **argv);

#endif
