#ifndef CLIENT_CONFIG_H
#define CLIENT_CONFIG_H

#include <stdint.h>

typedef struct {
    char ns_host[128];
    uint16_t ns_port;
    char log_path[256];
} ClientConfig;

int config_init_defaults(ClientConfig *cfg);
int config_parse_args(ClientConfig *cfg, int argc, char **argv);

#endif /* CLIENT_CONFIG_H */
