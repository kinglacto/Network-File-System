#include "ss/proto.h"

#include "ss/crc32c.h"

static int read_full(int fd, void *buf, size_t len) {
    uint8_t *ptr = buf;
    size_t read_total = 0;
    while (read_total < len) {
        ssize_t n = read(fd, ptr + read_total, len - read_total);
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (n == 0) {
            return -1;
        }
        read_total += (size_t)n;
    }
    return 0;
}

int ss_proto_read_header(int fd, ss_frame_header_t *hdr) {
    if (read_full(fd, hdr, SS_HEADER_LEN) != 0) {
        return -1;
    }
    if (memcmp(hdr->magic, SS_FRAME_MAGIC, 4) != 0) {
        return -1;
    }
    if (hdr->version != SS_PROTO_VERSION || hdr->header_len != SS_HEADER_LEN) {
        return -1;
    }
    return 0;
}

int ss_proto_read_payload(int fd, void *buf, uint32_t len) {
    return read_full(fd, buf, len);
}

int ss_proto_send(int fd, uint16_t opcode, uint16_t flags, const uint8_t corr_id[SS_CORRID_LEN],
                  const void *payload, uint32_t payload_len) {
    ss_frame_header_t hdr = {0};
    memcpy(hdr.magic, SS_FRAME_MAGIC, 4);
    hdr.version = SS_PROTO_VERSION;
    hdr.header_len = SS_HEADER_LEN;
    hdr.opcode = opcode;
    hdr.flags = flags;
    memcpy(hdr.corr_id, corr_id, SS_CORRID_LEN);
    hdr.payload_len = payload_len;
    if (payload_len > 0 && payload) {
        hdr.crc32c = ss_crc32c(0, payload, payload_len);
    } else {
        hdr.crc32c = ss_crc32c(0, "", 0);
    }
    if (write(fd, &hdr, sizeof(hdr)) != sizeof(hdr)) {
        return -1;
    }
    if (payload_len > 0 && write(fd, payload, payload_len) != (ssize_t)payload_len) {
        return -1;
    }
    return 0;
}

int ss_proto_send_no_payload(int fd, uint16_t opcode, uint16_t flags, const uint8_t corr_id[SS_CORRID_LEN]) {
    return ss_proto_send(fd, opcode, flags, corr_id, NULL, 0);
}
