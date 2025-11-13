#include "ss/config.h"
#include "ss/logger.h"
#include "ss/server.h"

#include <signal.h>
#include <stdio.h>
#include <unistd.h>

static volatile sig_atomic_t g_stop = 0;

static void handle_signal(int signo) {
    (void)signo;
    g_stop = 1;
}

int main(int argc, char **argv) {
    ss_config_t config;
    if (ss_config_init(&config) != 0) {
        fprintf(stderr, "Failed to init config\n");
        return 1;
    }
    if (ss_config_parse(&config, argc, argv) != 0) {
        return 1;
    }

    signal(SIGINT, handle_signal);
    signal(SIGTERM, handle_signal);

    ss_server_t server;
    if (ss_server_init(&server, &config) != 0) {
        fprintf(stderr, "Failed to initialize server\n");
        return 1;
    }

    if (ss_server_run(&server) != 0) {
        fprintf(stderr, "Failed to start server threads\n");
        ss_server_shutdown(&server);
        return 1;
    }

    printf("Storage server listening on client port %u\n", config.client_port);
    while (!g_stop) {
        sleep(1);
    }
    ss_server_shutdown(&server);
    return 0;
}
