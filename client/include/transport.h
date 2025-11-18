#ifndef CLIENT_TRANSPORT_H
#define CLIENT_TRANSPORT_H

#include "logging.h"
#include "protocol.h"

#include <protobuf-c/protobuf-c.h>
#include <stdint.h>

int transport_recv(int fd, NfsFrameHeader *hdr, uint8_t **payload_out, ClientLogger *logger);
int transport_send(int fd, uint16_t opcode, uint16_t flags, const uint8_t corr_id[16],
                   const void *payload, uint32_t payload_len, ClientLogger *logger,
                   const char *peer_desc);
int transport_send_proto(int fd, uint16_t opcode, uint16_t flags, const uint8_t corr_id[16],
                         const ProtobufCMessage *msg, ClientLogger *logger, const char *peer_desc);

#endif /* CLIENT_TRANSPORT_H */
