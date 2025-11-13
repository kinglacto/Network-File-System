#ifndef SS_PROTO_H
#define SS_PROTO_H

#include "common.h"

#define SS_FRAME_MAGIC "NFS1"
#define SS_PROTO_VERSION 0x01
#define SS_HEADER_LEN 34

typedef enum {
    SS_FLAG_REQ = 0x0001,
    SS_FLAG_RESP = 0x0002,
    SS_FLAG_ERROR = 0x0004,
    SS_FLAG_MORE = 0x0008,
    SS_FLAG_STOP = 0x0010,
    SS_FLAG_HEARTBEAT = 0x0020,
} ss_proto_flags_t;

enum ss_opcode {
    OP_SS_REGISTER = 0x0101,
    OP_SS_HEARTBEAT = 0x0102,
    OP_SS_CREATE = 0x0110,
    OP_SS_DELETE = 0x0111,
    OP_SS_LIST_FILES = 0x0112,
    OP_SS_FETCH_FILE = 0x0113,
    OP_SS_FILE_UPDATE_NOTIFY = 0x0114,
    OP_SS_FILE_METADATA_REQUEST = 0x0115,
    OP_SS_FILE_METADATA_RESP = 0x0116,
    OP_SS_SYNC_REQUEST = 0x0120,
    OP_SS_SYNC_RESULT = 0x0121,

    OP_CLIENT_READ = 0x0201,
    OP_CLIENT_WRITE_BEGIN = 0x0202,
    OP_CLIENT_WRITE_APPLY = 0x0203,
    OP_CLIENT_WRITE_COMMIT = 0x0204,
    OP_CLIENT_STREAM = 0x0205,
    OP_CLIENT_UNDO = 0x0206,
    OP_CLIENT_CHECKPOINT_CREATE = 0x0240,
    OP_CLIENT_CHECKPOINT_VIEW = 0x0241,
    OP_CLIENT_CHECKPOINT_REVERT = 0x0242,
    OP_CLIENT_CHECKPOINT_LIST = 0x0243,

    OP_SS_SYNC_PULL = 0x0301,
};

typedef struct {
    char magic[4];
    uint8_t version;
    uint8_t header_len;
    uint16_t opcode;
    uint16_t flags;
    uint8_t corr_id[SS_CORRID_LEN];
    uint32_t payload_len;
    uint32_t crc32c;
} ss_frame_header_t;

int ss_proto_read_header(int fd, ss_frame_header_t *hdr);
int ss_proto_read_payload(int fd, void *buf, uint32_t len);
int ss_proto_send(int fd, uint16_t opcode, uint16_t flags, const uint8_t corr_id[SS_CORRID_LEN],
                  const void *payload, uint32_t payload_len);
int ss_proto_send_no_payload(int fd, uint16_t opcode, uint16_t flags, const uint8_t corr_id[SS_CORRID_LEN]);

#endif
