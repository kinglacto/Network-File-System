#include "ss_config.h"
#include "ss_layout.h"
#include "ss_log.h"
#include "ss_runtime.h"

#include <errno.h>
#include <stdio.h>
#include <string.h>

int main(int argc, char **argv) {
    SsConfig config;
    int ret = ss_config_init(&config);
    if (ret != 0) {
        fprintf(stderr, "Failed to initialize configuration\n");
        return 1;
    }
    ret = ss_config_parse_args(&config, argc, argv);
    if (ret > 0) {  // help printed
        return 0;
    }
    if (ret != 0) {
        fprintf(stderr, "Failed to parse command line\n");
        return 1;
    }
    if (ss_layout_prepare_root(&config) != 0) {
        fprintf(stderr, "Failed to prepare data root (%s)\n", strerror(errno));
        return 1;
    }
    SsServerMeta meta;
    if (ss_layout_load_server_meta(&config, &meta) != 0) {
        fprintf(stderr, "Failed to load server metadata (%s)\n", strerror(errno));
        return 1;
    }
    if (ss_log_init(&config) != 0) {
        fprintf(stderr, "Failed to initialize logging (%s)\n", strerror(errno));
        return 1;
    }
    ss_config_dump(&config);
    ret = ss_runtime_run(&config, &meta);
    if (ret != 0) {
        fprintf(stderr, "Storage server exited with status %d\n", ret);
    }
    ss_log_shutdown();
    return ret == 0 ? 0 : 1;
}
