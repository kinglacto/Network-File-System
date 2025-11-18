#ifndef SS_CONFIG_H
#define SS_CONFIG_H

#include <stdint.h>
#include <limits.h>

#ifndef PATH_MAX
#define PATH_MAX 4096
#endif

typedef struct {
    char ns_host[256];
    uint16_t ns_port;
    char client_bind_addr[64];
    uint16_t client_bind_port;
    char control_bind_addr[64];
    uint16_t control_bind_port;
    char data_root[PATH_MAX];
    char log_dir[PATH_MAX];
    char files_json_path[PATH_MAX];
    char server_meta_path[PATH_MAX];
} SsConfig;

int ss_config_init(SsConfig *cfg);
int ss_config_parse_args(SsConfig *cfg, int argc, char **argv);
int ss_config_prepare_paths(SsConfig *cfg);
void ss_config_dump(const SsConfig *cfg);

#endif
