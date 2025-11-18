#include "ss_transport.h"

#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "ss_log.h"
#include "ss_opcodes.h"
#include "ss_uuid.h"

#if __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
#define TO_LE16(v) (v)
#define TO_LE32(v) (v)
#define FROM_LE16(v) (v)
#define FROM_LE32(v) (v)
#else
#define TO_LE16(v) __builtin_bswap16(v)
#define TO_LE32(v) __builtin_bswap32(v)
#define FROM_LE16(v) __builtin_bswap16(v)
#define FROM_LE32(v) __builtin_bswap32(v)
#endif

static int read_full(int fd, void *buf, size_t len) {
    uint8_t *ptr = buf;
    size_t total = 0;
    while (total < len) {
        ssize_t got = read(fd, ptr + total, len - total);
        if (got < 0) {
            if (errno == EINTR) {
                continue;
            }
            return -1;
        }
        if (got == 0) {
            errno = ECONNRESET;
            return -1;
        }
        total += (size_t)got;
    }
    return 0;
}

static int write_full(int fd, const void *buf, size_t len) {
    const uint8_t *ptr = buf;
    size_t total = 0;
    while (total < len) {
        ssize_t wrote = write(fd, ptr + total, len - total);
        if (wrote < 0) {
            if (errno == EINTR) {
                continue;
            }
            return -1;
        }
        total += (size_t)wrote;
    }
    return 0;
}

int ss_transport_recv(int fd, SsFrameHeader *hdr, uint8_t **payload_out) {
    if (!hdr || !payload_out) {
        errno = EINVAL;
        return -1;
    }
    uint8_t header_buf[SS_FRAME_HEADER_LEN];
    if (read_full(fd, header_buf, sizeof(header_buf)) != 0) {
        return -1;
    }
    if (memcmp(header_buf, SS_FRAME_MAGIC, 4) != 0) {
        errno = EPROTO;
        return -1;
    }
    if (header_buf[4] != SS_FRAME_VERSION || header_buf[5] != SS_FRAME_HEADER_LEN) {
        errno = EPROTO;
        return -1;
    }
    uint16_t opcode_le = 0;
    uint16_t flags_le = 0;
    memcpy(&opcode_le, header_buf + 6, sizeof(opcode_le));
    memcpy(&flags_le, header_buf + 8, sizeof(flags_le));
    uint16_t opcode = FROM_LE16(opcode_le);
    uint16_t flags = FROM_LE16(flags_le);
    uint8_t corr_id[16];
    memcpy(corr_id, header_buf + 10, 16);
    uint32_t payload_len_le = 0;
    memcpy(&payload_len_le, header_buf + 26, sizeof(payload_len_le));
    uint32_t payload_len = FROM_LE32(payload_len_le);
    if (payload_len > SS_FRAME_MAX_PAYLOAD) {
        errno = EFBIG;
        return -1;
    }
    uint8_t *payload = NULL;
    if (payload_len > 0) {
        payload = malloc(payload_len);
        if (!payload) {
            return -1;
        }
        if (read_full(fd, payload, payload_len) != 0) {
            free(payload);
            return -1;
        }
    }
    hdr->opcode = opcode;
    hdr->flags = flags;
    memcpy(hdr->corr_id, corr_id, 16);
    hdr->payload_len = payload_len;
    char corr_buf[37];
    ss_uuid_to_string(hdr->corr_id, corr_buf);
    ss_log_msg("INFO", "RX fd=%d opcode=0x%04x(%s) flags=0x%04x len=%u corr=%s",
               fd, hdr->opcode, ss_opcode_name(hdr->opcode), hdr->flags, hdr->payload_len, corr_buf);
    *payload_out = payload;
    return 0;
}

int ss_transport_send(int fd, uint16_t opcode, uint16_t flags, const uint8_t corr_id[16],
                      const void *payload, uint32_t payload_len) {
    if (payload_len > SS_FRAME_MAX_PAYLOAD) {
        errno = EFBIG;
        return -1;
    }
    if (payload_len > 0 && payload == NULL) {
        errno = EINVAL;
        return -1;
    }
    uint8_t header_buf[SS_FRAME_HEADER_LEN];
    memcpy(header_buf, SS_FRAME_MAGIC, 4);
    header_buf[4] = SS_FRAME_VERSION;
    header_buf[5] = SS_FRAME_HEADER_LEN;
    uint16_t opcode_le = TO_LE16(opcode);
    uint16_t flags_le = TO_LE16(flags);
    memcpy(header_buf + 6, &opcode_le, sizeof(opcode_le));
    memcpy(header_buf + 8, &flags_le, sizeof(flags_le));
    if (corr_id) {
        memcpy(header_buf + 10, corr_id, 16);
    } else {
        memset(header_buf + 10, 0, 16);
    }
    uint32_t payload_le = TO_LE32(payload_len);
    memcpy(header_buf + 26, &payload_le, sizeof(payload_le));
    if (write_full(fd, header_buf, sizeof(header_buf)) != 0) {
        return -1;
    }
    if (payload_len > 0 && payload) {
        if (write_full(fd, payload, payload_len) != 0) {
            return -1;
        }
    }
    char corr_buf[37];
    ss_uuid_to_string(corr_id ? corr_id : (uint8_t[16]){0}, corr_buf);
    ss_log_msg("INFO", "TX fd=%d opcode=0x%04x(%s) flags=0x%04x len=%u corr=%s",
               fd, opcode, ss_opcode_name(opcode), flags, payload_len, corr_buf);
    return 0;
}

int ss_transport_send_proto(int fd, uint16_t opcode, uint16_t flags, const uint8_t corr_id[16],
                            const ProtobufCMessage *msg) {
    if (!msg) {
        return ss_transport_send(fd, opcode, flags, corr_id, NULL, 0);
    }
    size_t size = protobuf_c_message_get_packed_size(msg);
    if (size > SS_FRAME_MAX_PAYLOAD) {
        errno = EFBIG;
        return -1;
    }
    if (size == 0) {
        return ss_transport_send(fd, opcode, flags, corr_id, NULL, 0);
    }
    uint8_t *buffer = malloc(size);
    if (!buffer) {
        return -1;
    }
    protobuf_c_message_pack(msg, buffer);
    int rc = ss_transport_send(fd, opcode, flags, corr_id, buffer, (uint32_t)size);
    free(buffer);
    return rc;
}

typedef struct {
    uint16_t opcode;
    const char *name;
} OpcodeEntry;

static const OpcodeEntry kOpcodeTable[] = {
    {OP_REGISTER, "OP_REGISTER"},
    {OP_LOGIN, "OP_LOGIN"},
    {OP_DISCONNECT, "OP_DISCONNECT"},
    {OP_VIEW, "OP_VIEW"},
    {OP_INFO, "OP_INFO"},
    {OP_LIST_USERS, "OP_LIST_USERS"},
    {OP_ADD_ACCESS, "OP_ADD_ACCESS"},
    {OP_REM_ACCESS, "OP_REM_ACCESS"},
    {OP_CREATE, "OP_CREATE"},
    {OP_DELETE, "OP_DELETE"},
    {OP_EXECUTE, "OP_EXECUTE"},
    {OP_READ_TICKET, "OP_READ_TICKET"},
    {OP_WRITE_TICKET, "OP_WRITE_TICKET"},
    {OP_STREAM_TICKET, "OP_STREAM_TICKET"},
    {OP_UNDO_TICKET, "OP_UNDO_TICKET"},
    {OP_CHECKPOINT_TICKET, "OP_CHECKPOINT_TICKET"},
    {OP_VIEWCHECKPOINT_TICKET, "OP_VIEWCHECKPOINT_TICKET"},
    {OP_REVERT_TICKET, "OP_REVERT_TICKET"},
    {OP_LISTCHECKPOINTS_TICKET, "OP_LISTCHECKPOINTS_TICKET"},
    {OP_SS_REGISTER, "OP_SS_REGISTER"},
    {OP_SS_HEARTBEAT, "OP_SS_HEARTBEAT"},
    {OP_SS_CREATE, "OP_SS_CREATE"},
    {OP_SS_DELETE, "OP_SS_DELETE"},
    {OP_SS_LIST_FILES, "OP_SS_LIST_FILES"},
    {OP_SS_FETCH_FILE, "OP_SS_FETCH_FILE"},
    {OP_SS_FILE_UPDATE_NOTIFY, "OP_SS_FILE_UPDATE_NOTIFY"},
    {OP_SS_FILE_METADATA_REQUEST, "OP_SS_FILE_METADATA_REQUEST"},
    {OP_SS_FILE_METADATA_RESP, "OP_SS_FILE_METADATA_RESP"},
    {OP_SS_SYNC_REQUEST, "OP_SS_SYNC_REQUEST"},
    {OP_SS_SYNC_RESULT, "OP_SS_SYNC_RESULT"},
    {OP_CLIENT_READ, "OP_CLIENT_READ"},
    {OP_CLIENT_WRITE_BEGIN, "OP_CLIENT_WRITE_BEGIN"},
    {OP_CLIENT_WRITE_APPLY, "OP_CLIENT_WRITE_APPLY"},
    {OP_CLIENT_WRITE_COMMIT, "OP_CLIENT_WRITE_COMMIT"},
    {OP_CLIENT_STREAM, "OP_CLIENT_STREAM"},
    {OP_CLIENT_UNDO, "OP_CLIENT_UNDO"},
    {OP_CLIENT_CHECKPOINT_CREATE, "OP_CLIENT_CHECKPOINT_CREATE"},
    {OP_CLIENT_CHECKPOINT_VIEW, "OP_CLIENT_CHECKPOINT_VIEW"},
    {OP_CLIENT_CHECKPOINT_REVERT, "OP_CLIENT_CHECKPOINT_REVERT"},
    {OP_CLIENT_CHECKPOINT_LIST, "OP_CLIENT_CHECKPOINT_LIST"},
    {OP_SS_SYNC_PULL, "OP_SS_SYNC_PULL"},
};

const char *ss_opcode_name(uint16_t opcode) {
    for (size_t i = 0; i < sizeof(kOpcodeTable) / sizeof(kOpcodeTable[0]); ++i) {
        if (kOpcodeTable[i].opcode == opcode) {
            return kOpcodeTable[i].name;
        }
    }
    return "OP_UNKNOWN";
}
