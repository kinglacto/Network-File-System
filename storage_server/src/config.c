#include "ss_config.h"

#include <ctype.h>
#include <errno.h>
#include <getopt.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define DEFAULT_NS_HOST "127.0.0.1"
/* By default, store all SS data relative to the current working directory. */
#define DEFAULT_DATA_ROOT "."

enum {
    OPT_NS_HOST = 1000,
    OPT_NS_PORT,
    OPT_CLIENT_ADDR,
    OPT_CLIENT_PORT,
    OPT_CONTROL_ADDR,
    OPT_CONTROL_PORT,
    OPT_DATA_ROOT,
    OPT_LOG_DIR,
    OPT_HELP
};

static void copy_into(char *dst, size_t dst_len, const char *value) {
    if (!dst || !dst_len) {
        return;
    }
    if (!value) {
        dst[0] = '\0';
        return;
    }
    snprintf(dst, dst_len, "%s", value);
}

static void sanitize_token(char *buf) {
    if (!buf) {
        return;
    }
    size_t len = strlen(buf);
    size_t start = 0;
    while (start < len && (unsigned char)buf[start] <= 0x20) {
        start++;
    }
    if (start > 0) {
        memmove(buf, buf + start, len - start + 1);
        len -= start;
    }
    size_t i = 0;
    while (buf[i] && (unsigned char)buf[i] > 0x20) {
        i++;
    }
    buf[i] = '\0';
}

static void sanitize_host(char *buf) {
    if (!buf) {
        return;
    }
    size_t w = 0;
    for (size_t r = 0; buf[r]; ++r) {
        unsigned char c = (unsigned char)buf[r];
        if (c <= 0x20) {
            break;
        }
        if (isalnum(c) || c == '.' || c == ':' || c == '-' || c == '[' || c == ']') {
            buf[w++] = buf[r];
        } else {
            break;
        }
    }
    buf[w] = '\0';
}

static int join_path(char *dst, size_t dst_len, const char *prefix, const char *suffix) {
    if (!dst || dst_len == 0 || !prefix || !suffix) {
        errno = EINVAL;
        return -1;
    }
    size_t pre_len = strlen(prefix);
    size_t suf_len = strlen(suffix);
    size_t needed = pre_len + 1 + suf_len + 1;  // include '/' and NUL
    if (needed > dst_len) {
        errno = ENAMETOOLONG;
        return -1;
    }
    memcpy(dst, prefix, pre_len);
    dst[pre_len] = '/';
    memcpy(dst + pre_len + 1, suffix, suf_len);
    dst[pre_len + 1 + suf_len] = '\0';
    return 0;
}

static int parse_port(const char *text, uint16_t *port_out) {
    if (!text || !port_out) {
        return -1;
    }
    char *end = NULL;
    long port = strtol(text, &end, 10);
    if (end == text || *end != '\0') {
        return -1;
    }
    if (port <= 0 || port > 65535) {
        return -1;
    }
    *port_out = (uint16_t)port;
    return 0;
}

static void apply_env_overrides(SsConfig *cfg) {
    const char *env;
    if ((env = getenv("SS_NS_HOST")) != NULL) {
        copy_into(cfg->ns_host, sizeof(cfg->ns_host), env);
        sanitize_token(cfg->ns_host);
        sanitize_host(cfg->ns_host);
    }
    if ((env = getenv("SS_NS_PORT")) != NULL) {
        (void)parse_port(env, &cfg->ns_port);
    }
    if ((env = getenv("SS_CLIENT_ADDR")) != NULL) {
        copy_into(cfg->client_bind_addr, sizeof(cfg->client_bind_addr), env);
        sanitize_token(cfg->client_bind_addr);
    }
    if ((env = getenv("SS_CLIENT_PORT")) != NULL) {
        (void)parse_port(env, &cfg->client_bind_port);
    }
    if ((env = getenv("SS_CONTROL_ADDR")) != NULL) {
        copy_into(cfg->control_bind_addr, sizeof(cfg->control_bind_addr), env);
        sanitize_token(cfg->control_bind_addr);
    }
    if ((env = getenv("SS_CONTROL_PORT")) != NULL) {
        (void)parse_port(env, &cfg->control_bind_port);
    }
    if ((env = getenv("SS_DATA_ROOT")) != NULL) {
        copy_into(cfg->data_root, sizeof(cfg->data_root), env);
    }
    if ((env = getenv("SS_LOG_DIR")) != NULL) {
        copy_into(cfg->log_dir, sizeof(cfg->log_dir), env);
    }
}

static void print_usage(const char *prog) {
    fprintf(stderr,
            "Usage: %s [options]\n"
            "Options:\n"
            "  --ns-host <host>         NS control host (default %s)\n"
            "  --ns-port <port>         NS control port (default 7001)\n"
            "  --client-addr <addr>     SS-Client bind address (default 0.0.0.0)\n"
            "  --client-port <port>     SS-Client bind port (default 7200)\n"
            "  --control-addr <addr>    SS-Control bind address (default 0.0.0.0)\n"
            "  --control-port <port>    SS-Control bind port (default 7201)\n"
            "  --data-root <path>       Data root (default %s)\n"
            "  --log-dir <path>         Logs directory (default <data-root>/logs)\n"
            "  --help                   Show this message\n",
            prog ? prog : "ss_main", DEFAULT_NS_HOST, DEFAULT_DATA_ROOT);
}

int ss_config_init(SsConfig *cfg) {
    if (!cfg) {
        return -1;
    }
    memset(cfg, 0, sizeof(*cfg));
    copy_into(cfg->ns_host, sizeof(cfg->ns_host), DEFAULT_NS_HOST);
    cfg->ns_port = 7001;
    copy_into(cfg->client_bind_addr, sizeof(cfg->client_bind_addr), "0.0.0.0");
    cfg->client_bind_port = 7200;
    copy_into(cfg->control_bind_addr, sizeof(cfg->control_bind_addr), "0.0.0.0");
    cfg->control_bind_port = 7201;
    copy_into(cfg->data_root, sizeof(cfg->data_root), DEFAULT_DATA_ROOT);
    cfg->log_dir[0] = '\0';
    cfg->files_json_path[0] = '\0';
    cfg->server_meta_path[0] = '\0';
    apply_env_overrides(cfg);
    return ss_config_prepare_paths(cfg);
}

int ss_config_parse_args(SsConfig *cfg, int argc, char **argv) {
    if (!cfg) {
        return -1;
    }

    static const struct option long_opts[] = {
        {"ns-host", required_argument, NULL, OPT_NS_HOST},
        {"ns-port", required_argument, NULL, OPT_NS_PORT},
        {"client-addr", required_argument, NULL, OPT_CLIENT_ADDR},
        {"client-port", required_argument, NULL, OPT_CLIENT_PORT},
        {"control-addr", required_argument, NULL, OPT_CONTROL_ADDR},
        {"control-port", required_argument, NULL, OPT_CONTROL_PORT},
        {"data-root", required_argument, NULL, OPT_DATA_ROOT},
        {"log-dir", required_argument, NULL, OPT_LOG_DIR},
        {"help", no_argument, NULL, OPT_HELP},
        {0, 0, 0, 0}};

    int opt;
    int opt_index = 0;
    opterr = 0;

    while ((opt = getopt_long(argc, argv, "", long_opts, &opt_index)) != -1) {
        switch (opt) {
            case OPT_NS_HOST:
                copy_into(cfg->ns_host, sizeof(cfg->ns_host), optarg);
                sanitize_token(cfg->ns_host);
                sanitize_host(cfg->ns_host);
                break;
            case OPT_NS_PORT:
                if (parse_port(optarg, &cfg->ns_port) != 0) {
                    fprintf(stderr, "Invalid NS port: %s\n", optarg);
                    return -1;
                }
                break;
            case OPT_CLIENT_ADDR:
                copy_into(cfg->client_bind_addr, sizeof(cfg->client_bind_addr), optarg);
                sanitize_token(cfg->client_bind_addr);
                break;
            case OPT_CLIENT_PORT:
                if (parse_port(optarg, &cfg->client_bind_port) != 0) {
                    fprintf(stderr, "Invalid client port: %s\n", optarg);
                    return -1;
                }
                break;
            case OPT_CONTROL_ADDR:
                copy_into(cfg->control_bind_addr, sizeof(cfg->control_bind_addr), optarg);
                sanitize_token(cfg->control_bind_addr);
                break;
            case OPT_CONTROL_PORT:
                if (parse_port(optarg, &cfg->control_bind_port) != 0) {
                    fprintf(stderr, "Invalid control port: %s\n", optarg);
                    return -1;
                }
                break;
            case OPT_DATA_ROOT:
                copy_into(cfg->data_root, sizeof(cfg->data_root), optarg);
                break;
            case OPT_LOG_DIR:
                copy_into(cfg->log_dir, sizeof(cfg->log_dir), optarg);
                break;
            case OPT_HELP:
                print_usage(argv[0]);
                return 1;
            default:
                print_usage(argv[0]);
                return -1;
        }
    }

    return ss_config_prepare_paths(cfg);
}

int ss_config_prepare_paths(SsConfig *cfg) {
    if (!cfg) {
        return -1;
    }
    if (cfg->data_root[0] == '\0') {
        copy_into(cfg->data_root, sizeof(cfg->data_root), DEFAULT_DATA_ROOT);
    }
    if (cfg->log_dir[0] == '\0') {
        if (join_path(cfg->log_dir, sizeof(cfg->log_dir), cfg->data_root, "logs") != 0) {
            return -1;
        }
    }
    if (join_path(cfg->files_json_path, sizeof(cfg->files_json_path), cfg->data_root, "files.json") != 0) {
        return -1;
    }
    if (join_path(cfg->server_meta_path, sizeof(cfg->server_meta_path), cfg->data_root, "server.meta") != 0) {
        return -1;
    }
    return 0;
}

void ss_config_dump(const SsConfig *cfg) {
    if (!cfg) {
        return;
    }
    printf("Storage Server configuration:\n");
    printf("  NS control: %s:%u\n", cfg->ns_host, cfg->ns_port);
    printf("  SS-Client bind: %s:%u\n", cfg->client_bind_addr, cfg->client_bind_port);
    printf("  SS-Control bind: %s:%u\n", cfg->control_bind_addr, cfg->control_bind_port);
    printf("  Data root: %s\n", cfg->data_root);
    printf("  Logs dir: %s\n", cfg->log_dir);
    printf("  files.json: %s\n", cfg->files_json_path);
    printf("  server.meta: %s\n", cfg->server_meta_path);
}
