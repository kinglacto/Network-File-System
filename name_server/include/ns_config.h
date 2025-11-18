#ifndef NS_CONFIG_H
#define NS_CONFIG_H

#include "ns_common.h"

typedef struct NsConfig {
    uint16_t client_port;
    uint16_t ss_port;
    char root_dir[PATH_MAX];
    char data_dir[PATH_MAX];
    char log_dir[PATH_MAX];
    char run_dir[PATH_MAX];
    char tmp_dir[PATH_MAX];
    char log_path[PATH_MAX];
    char snapshot_path[PATH_MAX];
    char journal_path[PATH_MAX];
} NsConfig;

void ns_config_init_defaults(NsConfig *cfg);
int ns_config_parse_args(NsConfig *cfg, int argc, char **argv);
int ns_config_prepare_dirs(const NsConfig *cfg);

#endif /* NS_CONFIG_H */
