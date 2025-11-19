#include "ns_config.h"

#include <getopt.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

static int ns_copy_path(char *dst, size_t len, const char *src) {
    if (!dst || !src) {
        return -1;
    }
    size_t needed = strnlen(src, len + 1);
    if (needed >= len) {
        return -1;
    }
    memcpy(dst, src, needed);
    dst[needed] = '\0';
    return 0;
}

static int ns_copy_path(char *dst, size_t len, const char *src);

static int ns_join_path(char *dst, size_t len, const char *base, const char *suffix) {
    if (!dst || !base || !suffix) {
        return -1;
    }
    size_t base_len = strnlen(base, len);
    size_t suffix_len = strlen(suffix);
    if (base_len + suffix_len + 1 > len) {
        return -1;
    }
    memcpy(dst, base, base_len);
    memcpy(dst + base_len, suffix, suffix_len + 1);
    return 0;
}

static int ns_mkdir_p(const char *path) {
    if (!path || !*path) {
        return -1;
    }
    char tmp[PATH_MAX];
    if (ns_copy_path(tmp, sizeof(tmp), path) != 0) {
        return -1;
    }
    size_t len = strlen(tmp);
    if (len == 0) {
        return -1;
    }
    if (tmp[len - 1] == '/') {
        tmp[len - 1] = '\0';
    }
    for (char *p = tmp + 1; *p; ++p) {
        if (*p == '/') {
            *p = '\0';
            if (mkdir(tmp, 0755) != 0 && errno != EEXIST) {
                return -1;
            }
            *p = '/';
        }
    }
    if (mkdir(tmp, 0755) != 0 && errno != EEXIST) {
        return -1;
    }
    return 0;
}

void ns_config_init_defaults(NsConfig *cfg) {
    if (!cfg) {
        return;
    }
    memset(cfg, 0, sizeof(*cfg));
    cfg->client_port = NS_DEFAULT_CLIENT_PORT;
    cfg->ss_port = NS_DEFAULT_SS_PORT;
    ns_copy_path(cfg->root_dir, sizeof(cfg->root_dir), "name_server");
    ns_join_path(cfg->data_dir, sizeof(cfg->data_dir), cfg->root_dir, "/data");
    ns_join_path(cfg->log_dir, sizeof(cfg->log_dir), cfg->root_dir, "/logs");
    ns_join_path(cfg->run_dir, sizeof(cfg->run_dir), cfg->root_dir, "/run");
    ns_join_path(cfg->tmp_dir, sizeof(cfg->tmp_dir), cfg->root_dir, "/tmp");
    ns_join_path(cfg->log_path, sizeof(cfg->log_path), cfg->log_dir, "/ns.log");
    ns_join_path(cfg->snapshot_path, sizeof(cfg->snapshot_path), cfg->data_dir, "/ns_state.bin");
    ns_join_path(cfg->journal_path, sizeof(cfg->journal_path), cfg->data_dir, "/ns_journal.log");
}

static void ns_print_usage(const char *prog) {
    fprintf(stderr,
            "Usage: %s [options]\n"
            "  --root-dir <dir>        Base directory for NS files (default: name_server)\n"
            "  --data-dir <dir>        Data directory for snapshots/journals\n"
            "  --log-file <path>       Log file path\n"
            "  --snapshot <path>       Snapshot file path\n"
            "  --journal <path>        Journal file path\n"
            "  --client-port <port>    Client listener port (default 7000)\n"
            "  --ss-port <port>        Storage server control port (default 7001)\n"
            "  -h, --help              Show this help\n",
            prog);
}

int ns_config_parse_args(NsConfig *cfg, int argc, char **argv) {
    if (!cfg) {
        return -1;
    }
    bool data_dir_override = false;
    bool log_dir_override = false;
    bool log_override = false;
    bool snapshot_override = false;
    bool journal_override = false;

    static struct option opts[] = {
        {"root-dir", required_argument, NULL, 'r'},
        {"data-dir", required_argument, NULL, 'd'},
        {"log-file", required_argument, NULL, 'l'},
        {"snapshot", required_argument, NULL, 's'},
        {"journal", required_argument, NULL, 'j'},
        {"client-port", required_argument, NULL, 'c'},
        {"ss-port", required_argument, NULL, 'p'},
        {"help", no_argument, NULL, 'h'},
        {0, 0, 0, 0},
    };

    int opt;
    optind = 1;
    while ((opt = getopt_long(argc, argv, "", opts, NULL)) != -1) {
        switch (opt) {
        case 'r':
            if (ns_copy_path(cfg->root_dir, sizeof(cfg->root_dir), optarg) != 0) {
                fprintf(stderr, "Invalid root dir: %s\n", optarg);
                return -1;
            }
            if (ns_join_path(cfg->run_dir, sizeof(cfg->run_dir), cfg->root_dir, "/run") != 0) {
                return -1;
            }
            if (ns_join_path(cfg->tmp_dir, sizeof(cfg->tmp_dir), cfg->root_dir, "/tmp") != 0) {
                return -1;
            }
            if (!data_dir_override) {
                if (ns_join_path(cfg->data_dir, sizeof(cfg->data_dir), cfg->root_dir, "/data") != 0) {
                    return -1;
                }
            }
            if (!log_dir_override) {
                if (ns_join_path(cfg->log_dir, sizeof(cfg->log_dir), cfg->root_dir, "/logs") != 0) {
                    return -1;
                }
            }
            if (!log_override) {
                if (ns_join_path(cfg->log_path, sizeof(cfg->log_path), cfg->log_dir, "/ns.log") != 0) {
                    return -1;
                }
            }
            if (!snapshot_override) {
                if (ns_join_path(cfg->snapshot_path, sizeof(cfg->snapshot_path), cfg->data_dir, "/ns_state.bin") != 0) {
                    return -1;
                }
            }
            if (!journal_override) {
                if (ns_join_path(cfg->journal_path, sizeof(cfg->journal_path), cfg->data_dir, "/ns_journal.log") != 0) {
                    return -1;
                }
            }
            break;
        case 'd':
            if (ns_copy_path(cfg->data_dir, sizeof(cfg->data_dir), optarg) != 0) {
                fprintf(stderr, "Invalid data dir: %s\n", optarg);
                return -1;
            }
            data_dir_override = true;
            if (!snapshot_override) {
                if (ns_join_path(cfg->snapshot_path, sizeof(cfg->snapshot_path), cfg->data_dir, "/ns_state.bin") != 0) {
                    return -1;
                }
            }
            if (!journal_override) {
                if (ns_join_path(cfg->journal_path, sizeof(cfg->journal_path), cfg->data_dir, "/ns_journal.log") != 0) {
                    return -1;
                }
            }
            break;
        case 'l':
            if (ns_copy_path(cfg->log_path, sizeof(cfg->log_path), optarg) != 0) {
                fprintf(stderr, "Invalid log path: %s\n", optarg);
                return -1;
            }
            log_override = true;
            break;
        case 's':
            if (ns_copy_path(cfg->snapshot_path, sizeof(cfg->snapshot_path), optarg) != 0) {
                fprintf(stderr, "Invalid snapshot path: %s\n", optarg);
                return -1;
            }
            snapshot_override = true;
            break;
        case 'j':
            if (ns_copy_path(cfg->journal_path, sizeof(cfg->journal_path), optarg) != 0) {
                fprintf(stderr, "Invalid journal path: %s\n", optarg);
                return -1;
            }
            journal_override = true;
            break;
        case 'c': {
            long val = strtol(optarg, NULL, 10);
            if (val <= 0 || val > 65535) {
                fprintf(stderr, "Invalid client port: %s\n", optarg);
                return -1;
            }
            cfg->client_port = (uint16_t)val;
            break;
        }
        case 'p': {
            long val = strtol(optarg, NULL, 10);
            if (val <= 0 || val > 65535) {
                fprintf(stderr, "Invalid storage server port: %s\n", optarg);
                return -1;
            }
            cfg->ss_port = (uint16_t)val;
            break;
        }
        case 'h':
            ns_print_usage(argv[0]);
            return 1;
        default:
            ns_print_usage(argv[0]);
            return -1;
        }
    }

    return 0;
}

int ns_config_prepare_dirs(const NsConfig *cfg) {
    if (!cfg) {
        return -1;
    }
    if (ns_mkdir_p(cfg->root_dir) != 0) {
        perror("mkdir root");
        return -1;
    }
    if (ns_mkdir_p(cfg->data_dir) != 0) {
        perror("mkdir data");
        return -1;
    }
    if (ns_mkdir_p(cfg->log_dir) != 0) {
        perror("mkdir logs");
        return -1;
    }
    if (ns_mkdir_p(cfg->run_dir) != 0) {
        perror("mkdir run");
        return -1;
    }
    if (ns_mkdir_p(cfg->tmp_dir) != 0) {
        perror("mkdir tmp");
        return -1;
    }
    return 0;
}
