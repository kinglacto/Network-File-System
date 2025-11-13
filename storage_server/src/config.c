#include "ss/config.h"

#include <getopt.h>

int ss_config_init(ss_config_t *cfg) {
    if (!cfg) {
        return -1;
    }
    memset(cfg, 0, sizeof(*cfg));
    snprintf(cfg->data_root, sizeof(cfg->data_root), "%s", SS_DEFAULT_DATA_ROOT);
    snprintf(cfg->ns_addr, sizeof(cfg->ns_addr), "%s", SS_DEFAULT_NS_ADDR);
    cfg->client_port = SS_DEFAULT_CLIENT_PORT;
    cfg->control_port = SS_DEFAULT_CONTROL_PORT;
    cfg->ns_port = SS_DEFAULT_NS_PORT;
    cfg->configured_server_id = 0;
    cfg->ns_public_key[0] = '\0';
    return 0;
}

static void print_usage(const char *prog) {
    fprintf(stderr,
            "Usage: %s [options]\n"
            "  --data-root=<path>\n"
            "  --client-port=<port>\n"
            "  --control-port=<port>\n"
            "  --ns-addr=<addr>\n"
            "  --ns-port=<port>\n"
            "  --ns-key=<path to NS RSA public key>\n"
            "  --server-id=<id>\n",
            prog);
}

int ss_config_parse(ss_config_t *cfg, int argc, char **argv) {
    if (!cfg) {
        return -1;
    }

    static struct option long_opts[] = {
        {"data-root", required_argument, NULL, 1},
        {"client-port", required_argument, NULL, 2},
        {"control-port", required_argument, NULL, 3},
        {"ns-addr", required_argument, NULL, 4},
        {"ns-port", required_argument, NULL, 5},
        {"ns-key", required_argument, NULL, 6},
        {"server-id", required_argument, NULL, 7},
        {"help", no_argument, NULL, 'h'},
        {0, 0, 0, 0},
    };

    int opt;
    int idx = 0;
    while ((opt = getopt_long(argc, argv, "h", long_opts, &idx)) != -1) {
        switch (opt) {
            case 1:
                snprintf(cfg->data_root, sizeof(cfg->data_root), "%s", optarg);
                break;
            case 2:
                cfg->client_port = (uint16_t)strtoul(optarg, NULL, 10);
                break;
            case 3:
                cfg->control_port = (uint16_t)strtoul(optarg, NULL, 10);
                break;
            case 4:
                snprintf(cfg->ns_addr, sizeof(cfg->ns_addr), "%s", optarg);
                break;
            case 5:
                cfg->ns_port = (uint16_t)strtoul(optarg, NULL, 10);
                break;
            case 6:
                snprintf(cfg->ns_public_key, sizeof(cfg->ns_public_key), "%s", optarg);
                break;
            case 7:
                cfg->configured_server_id = strtoull(optarg, NULL, 10);
                break;
            case 'h':
            default:
                print_usage(argv[0]);
                return -1;
        }
    }

    if (cfg->ns_public_key[0] == '\0') {
        fprintf(stderr, "NS public key path is required (--ns-key)\n");
        return -1;
    }

    return 0;
}
