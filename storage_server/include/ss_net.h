#ifndef SS_NET_H
#define SS_NET_H

#include <stddef.h>
#include <stdint.h>

int ss_net_listen(const char *addr, uint16_t port, int backlog);
int ss_net_connect(const char *addr, uint16_t port, int timeout_ms);
int ss_net_accept(int listen_fd, char *ip_buf, size_t ip_buf_len, uint16_t *port_out);
int ss_net_set_timeouts(int fd, int recv_timeout_ms, int send_timeout_ms);
int ss_net_close(int fd);

#endif
