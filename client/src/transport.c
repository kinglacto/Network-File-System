#include "transport.h"

#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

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
    uint8_t *p = buf;
    size_t got = 0;
    while (got < len) {
        ssize_t n = read(fd, p + got, len - got);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            return -1;
        }
        if (n == 0) {
            errno = ECONNRESET;
            return -1;
        }
        got += (size_t)n;
    }
    return 0;
}

static int write_full(int fd, const void *buf, size_t len) {
    const uint8_t *p = buf;
    size_t sent = 0;
    while (sent < len) {
        ssize_t n = write(fd, p + sent, len - sent);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            return -1;
        }
        sent += (size_t)n;
    }
    return 0;
}

int transport_recv(int fd, NfsFrameHeader *hdr, uint8_t **payload_out, ClientLogger *logger) {
    if (!hdr || !payload_out) {
        errno = EINVAL;
        return -1;
    }
    uint8_t header_buf[NFS_FRAME_HEADER_LEN];
    if (read_full(fd, header_buf, sizeof(header_buf)) != 0) {
        return -1;
    }
    if (memcmp(header_buf, NFS_FRAME_MAGIC, 4) != 0) {
        errno = EPROTO;
        return -1;
    }
    if (header_buf[4] != NFS_FRAME_VERSION || header_buf[5] != NFS_FRAME_HEADER_LEN) {
        errno = EPROTO;
        return -1;
    }
    uint16_t opcode_le = 0, flags_le = 0;
    memcpy(&opcode_le, header_buf + 6, sizeof(opcode_le));
    memcpy(&flags_le, header_buf + 8, sizeof(flags_le));
    uint32_t payload_len_le = 0;
    memcpy(&payload_len_le, header_buf + 26, sizeof(payload_len_le));
    hdr->opcode = FROM_LE16(opcode_le);
    hdr->flags = FROM_LE16(flags_le);
    memcpy(hdr->corr_id, header_buf + 10, 16);
    hdr->payload_len = FROM_LE32(payload_len_le);
    if (hdr->payload_len > NFS_FRAME_MAX_PAYLOAD) {
        errno = EFBIG;
        return -1;
    }
    uint8_t *payload = NULL;
    if (hdr->payload_len > 0) {
        payload = malloc(hdr->payload_len);
        if (!payload) {
            return -1;
        }
        if (read_full(fd, payload, hdr->payload_len) != 0) {
            free(payload);
            return -1;
        }
    }
    char corr_buf[37];
    log_format_corr(hdr->corr_id, corr_buf);
    if (logger) {
        LOG_INFO(logger, "RX fd=%d opcode=0x%04x flags=0x%04x len=%u corr=%s",
                 fd, hdr->opcode, hdr->flags, hdr->payload_len, corr_buf);
    }
    *payload_out = payload;
    return 0;
}

int transport_send(int fd, uint16_t opcode, uint16_t flags, const uint8_t corr_id[16],
                   const void *payload, uint32_t payload_len, ClientLogger *logger,
                   const char *peer_desc) {
    if (payload_len > NFS_FRAME_MAX_PAYLOAD) {
        errno = EFBIG;
        return -1;
    }
    if (payload_len > 0 && !payload) {
        errno = EINVAL;
        return -1;
    }
    uint8_t header[NFS_FRAME_HEADER_LEN];
    memcpy(header, NFS_FRAME_MAGIC, 4);
    header[4] = NFS_FRAME_VERSION;
    header[5] = NFS_FRAME_HEADER_LEN;
    uint16_t opcode_le = TO_LE16(opcode);
    uint16_t flags_le = TO_LE16(flags);
    memcpy(header + 6, &opcode_le, sizeof(opcode_le));
    memcpy(header + 8, &flags_le, sizeof(flags_le));
    if (corr_id) {
        memcpy(header + 10, corr_id, 16);
    } else {
        memset(header + 10, 0, 16);
    }
    uint32_t payload_le = TO_LE32(payload_len);
    memcpy(header + 26, &payload_le, sizeof(payload_le));
    if (write_full(fd, header, sizeof(header)) != 0) {
        return -1;
    }
    if (payload_len > 0 && payload) {
        if (write_full(fd, payload, payload_len) != 0) {
            return -1;
        }
    }
    char corr_buf[37];
    log_format_corr(corr_id ? corr_id : (uint8_t[16]){0}, corr_buf);
    if (logger) {
        LOG_INFO(logger, "TX fd=%d peer=%s opcode=0x%04x flags=0x%04x len=%u corr=%s",
                 fd, peer_desc ? peer_desc : "-", opcode, flags, payload_len, corr_buf);
    }
    return 0;
}

int transport_send_proto(int fd, uint16_t opcode, uint16_t flags, const uint8_t corr_id[16],
                         const ProtobufCMessage *msg, ClientLogger *logger, const char *peer_desc) {
    if (!msg) {
        return transport_send(fd, opcode, flags, corr_id, NULL, 0, logger, peer_desc);
    }
    size_t size = protobuf_c_message_get_packed_size(msg);
    if (size > NFS_FRAME_MAX_PAYLOAD) {
        errno = EFBIG;
        return -1;
    }
    uint8_t *buf = NULL;
    if (size > 0) {
        buf = malloc(size);
        if (!buf) {
            return -1;
        }
        protobuf_c_message_pack(msg, buf);
    }
    int rc = transport_send(fd, opcode, flags, corr_id, buf, (uint32_t)size, logger, peer_desc);
    free(buf);
    return rc;
}

