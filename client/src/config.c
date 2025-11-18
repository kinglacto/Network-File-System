#include "config.h"

#include <getopt.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

int config_init_defaults(ClientConfig *cfg) {
    if (!cfg) {
        return -1;
    }
    memset(cfg, 0, sizeof(*cfg));
    snprintf(cfg->ns_host, sizeof(cfg->ns_host), "127.0.0.1");
    cfg->ns_port = 7000;
    snprintf(cfg->log_path, sizeof(cfg->log_path), "client.log");
    return 0;
}

static void print_help(const char *prog) {
    fprintf(stdout, "Usage: %s [options]\n", prog ? prog : "client");
    fprintf(stdout, "  -H, --ns-host <host>    Name server host (default 127.0.0.1)\n");
    fprintf(stdout, "  -P, --ns-port <port>    Name server port (default 7000)\n");
    fprintf(stdout, "  -L, --log-file <path>   Log file path (default client.log)\n");
    fprintf(stdout, "  -h, --help              Show this help\n");
}

int config_parse_args(ClientConfig *cfg, int argc, char **argv) {
    if (!cfg) {
        return -1;
    }
    static struct option opts[] = {
        {"ns-host", required_argument, 0, 'H'},
        {"ns-port", required_argument, 0, 'P'},
        {"log-file", required_argument, 0, 'L'},
        {"help", no_argument, 0, 'h'},
        {0, 0, 0, 0},
    };
    int c;
    while ((c = getopt_long(argc, argv, "H:P:L:h", opts, NULL)) != -1) {
        switch (c) {
        case 'H':
            snprintf(cfg->ns_host, sizeof(cfg->ns_host), "%s", optarg);
            break;
        case 'P': {
            int port = atoi(optarg);
            if (port <= 0 || port > 65535) {
                fprintf(stderr, "Invalid port: %s\n", optarg);
                return -1;
            }
            cfg->ns_port = (uint16_t)port;
            break;
        }
        case 'L':
            snprintf(cfg->log_path, sizeof(cfg->log_path), "%s", optarg);
            break;
        case 'h':
            print_help(argv[0]);
            return 1;
        default:
            print_help(argv[0]);
            return -1;
        }
    }
    return 0;
}

