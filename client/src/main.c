#include "cli.h"
#include "config.h"
#include "logging.h"
#include "session.h"

#include <ctype.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <unistd.h>

static bool env_truthy(const char *val) {
    if (!val) {
        return false;
    }
    while (*val && isspace((unsigned char)*val)) {
        ++val;
    }
    if (*val == '\0') {
        return false;
    }
    if (strcasecmp(val, "0") == 0 ||
        strcasecmp(val, "false") == 0 ||
        strcasecmp(val, "no") == 0 ||
        strcasecmp(val, "off") == 0) {
        return false;
    }
    return true;
}

int main(int argc, char **argv) {
    ClientConfig cfg;
    if (config_init_defaults(&cfg) != 0) {
        fprintf(stderr, "Failed to init defaults\n");
        return 1;
    }
    int rc = config_parse_args(&cfg, argc, argv);
    if (rc > 0) {
        return 0; /* help printed */
    }
    if (rc != 0) {
        return 1;
    }

    bool log_persistent = env_truthy(getenv("CLI_LOG_PERSISTENT"));
    if (!log_persistent) {
        log_clear(cfg.log_path);
    }

    ClientLogger logger;
    bool logger_ready = false;
    if (log_init(&logger, cfg.log_path, false) != 0) {
        fprintf(stderr, "Failed to init logger\n");
        return 1;
    }
    logger_ready = true;
    LOG_INFO(&logger, "Starting client (ns=%s:%u, log_persistent=%s)", cfg.ns_host,
             cfg.ns_port, log_persistent ? "true" : "false");

    ClientSession session;
    session_init(&session, &logger, &cfg);
    int exit_code = 0;
    if (session_connect_ns(&session) != 0) {
        LOG_ERROR(&logger, "Unable to connect to name server (%s)", strerror(errno));
        exit_code = 1;
        goto cleanup;
    }

    run_cli(&session);

    LOG_INFO(&logger, "Client shutdown");
cleanup:
    session_close(&session);
    if (logger_ready) {
        log_close(&logger);
    }
    return exit_code;
}
