#ifndef SS_TRANSPORT_H
#define SS_TRANSPORT_H

#include <stdint.h>
#include <stddef.h>

#include <protobuf-c/protobuf-c.h>

#define SS_FRAME_MAGIC "NFS1"
#define SS_FRAME_VERSION 0x01
#define SS_FRAME_HEADER_LEN 30
#define SS_FRAME_MAX_PAYLOAD (64 * 1024 * 1024)  // 64 MiB ceiling

#define SS_FLAG_REQ 0x0001
#define SS_FLAG_RESP 0x0002
#define SS_FLAG_ERROR 0x0004
#define SS_FLAG_MORE 0x0008
#define SS_FLAG_STOP 0x0010
#define SS_FLAG_HEARTBEAT 0x0020

typedef struct {
    uint16_t opcode;
    uint16_t flags;
    uint8_t corr_id[16];
    uint32_t payload_len;
} SsFrameHeader;

int ss_transport_recv(int fd, SsFrameHeader *hdr, uint8_t **payload_out);
int ss_transport_send(int fd, uint16_t opcode, uint16_t flags, const uint8_t corr_id[16],
                      const void *payload, uint32_t payload_len);
int ss_transport_send_proto(int fd, uint16_t opcode, uint16_t flags, const uint8_t corr_id[16],
                            const ProtobufCMessage *msg);
const char *ss_opcode_name(uint16_t opcode);

#endif
