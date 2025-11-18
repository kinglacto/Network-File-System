#include "cli.h"
#include "config.h"
#include "logging.h"
#include "session.h"

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <unistd.h>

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

    ClientLogger logger;
    bool logger_ready = false;
    if (log_init(&logger, cfg.log_path, false) != 0) {
        fprintf(stderr, "Failed to init logger\n");
        return 1;
    }
    logger_ready = true;
    LOG_INFO(&logger, "Starting client (ns=%s:%u)", cfg.ns_host, cfg.ns_port);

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
        log_clear(cfg.log_path);
    }
    return exit_code;
}
