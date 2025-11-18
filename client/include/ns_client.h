#ifndef CLIENT_NS_CLIENT_H
#define CLIENT_NS_CLIENT_H

#include "logging.h"
#include "protocol.h"
#include "session.h"

#include <protobuf-c/protobuf-c.h>

int ns_request(ClientSession *session, uint16_t opcode, const ProtobufCMessage *req,
               NfsFrameHeader *resp_hdr, uint8_t **resp_payload);

#endif /* CLIENT_NS_CLIENT_H */
