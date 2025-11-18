#include "ns_common.h"
#include "ns_config.h"
#include "ns_logger.h"
#include "ns_persistence.h"
#include "ns_runtime.h"
#include "ns_state.h"

#include <signal.h>
#include <unistd.h>

static volatile sig_atomic_t g_stop = 0;

static void ns_handle_signal(int signo) {
    (void)signo;
    g_stop = 1;
}

int main(int argc, char **argv) {
    NsConfig config;
    ns_config_init_defaults(&config);
    int rc = ns_config_parse_args(&config, argc, argv);
    if (rc > 0) {
        return 0;
    } else if (rc < 0) {
        return 1;
    }
    if (ns_config_prepare_dirs(&config) != 0) {
        fprintf(stderr, "Failed to prepare directories\n");
        return 1;
    }

    NsLogger logger;
    if (ns_logger_init(&logger, config.log_path, true) != 0) {
        fprintf(stderr, "Failed to initialize logger\n");
        return 1;
    }

    NS_LOG_INFO(&logger, "Starting name server (client_port=%u, ss_port=%u)",
                config.client_port, config.ss_port);

    NsState state;
    ns_state_init(&state);

    NsPersistCtx persist;
    if (ns_persist_ctx_init(&persist, &state, &config, &logger) != 0) {
        NS_LOG_ERROR(&logger, "Persistence init failed");
        ns_state_free(&state);
        ns_logger_close(&logger);
        return 1;
    }

    NsRuntime *runtime = NULL;
    if (ns_runtime_start(&runtime, &config, &logger, &state, &persist) != 0) {
        NS_LOG_ERROR(&logger, "Runtime init failed");
        ns_persist_ctx_shutdown(&persist);
        ns_state_free(&state);
        ns_logger_close(&logger);
        return 1;
    }

    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = ns_handle_signal;
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    NS_LOG_INFO(&logger, "State loaded: users=%zu files=%zu", state.users.len, state.files.len);

    while (!g_stop) {
        pause();
    }

    NS_LOG_INFO(&logger, "Shutdown requested, stopping runtime");
    ns_runtime_stop(runtime);
    NS_LOG_INFO(&logger, "Flushing state snapshot");
    ns_persist_request_flush(&persist, true);
    ns_persist_ctx_shutdown(&persist);
    ns_state_free(&state);
    ns_logger_close(&logger);
    ns_logger_clear_file(config.log_path);
    return 0;
}
