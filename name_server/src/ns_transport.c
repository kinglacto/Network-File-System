#include "ns_transport.h"

#include <stdlib.h>
#include <string.h>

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

static void ns_corr_to_string(const uint8_t corr_id[16], char out[37]) {
    static const char hex[] = "0123456789abcdef";
    int pos = 0;
    for (int i = 0; i < 16; ++i) {
        if (i == 4 || i == 6 || i == 8 || i == 10) {
            out[pos++] = '-';
        }
        out[pos++] = hex[(corr_id[i] >> 4) & 0xF];
        out[pos++] = hex[corr_id[i] & 0xF];
    }
    out[pos] = '\0';
}

void ns_frame_reader_init(NsFrameReader *reader) {
    if (!reader) {
        return;
    }
    memset(reader, 0, sizeof(*reader));
    reader->stage = NS_FRAME_STAGE_HEADER;
}

void ns_frame_reader_reset(NsFrameReader *reader) {
    if (!reader) {
        return;
    }
    free(reader->payload);
    reader->payload = NULL;
    reader->have = 0;
    reader->stage = NS_FRAME_STAGE_HEADER;
}

static int ns_parse_header(NsFrameReader *reader, NsLogger *logger) {
    const uint8_t *buf = reader->header_buf;
    if (memcmp(buf, NS_FRAME_MAGIC_BYTES, 4) != 0) {
        NS_LOG_ERROR(logger, "Invalid frame magic");
        return -1;
    }
    uint8_t version = buf[4];
    uint8_t header_len = buf[5];
    if (version != 1 || header_len != NS_FRAME_HEADER_LEN) {
        NS_LOG_ERROR(logger, "Unexpected header version/len: ver=%u len=%u", version, header_len);
        return -1;
    }
    uint16_t opcode_le = 0;
    uint16_t flags_le = 0;
    memcpy(&opcode_le, buf + 6, sizeof(opcode_le));
    memcpy(&flags_le, buf + 8, sizeof(flags_le));
    reader->header.opcode = FROM_LE16(opcode_le);
    reader->header.flags = FROM_LE16(flags_le);
    memcpy(reader->header.corr_id, buf + 10, 16);
    uint32_t payload_le = 0;
    memcpy(&payload_le, buf + 26, sizeof(payload_le));
    reader->header.payload_len = FROM_LE32(payload_le);
    reader->header.magic = 0;
    reader->header.version = version;
    reader->header.header_len = header_len;
    if (reader->header.payload_len > NS_MAX_FRAME_PAYLOAD) {
        NS_LOG_ERROR(logger, "Payload too large: %u", reader->header.payload_len);
        return -1;
    }
    char corr_buf[37];
    ns_corr_to_string(reader->header.corr_id, corr_buf);
    ns_logger_log(logger, "DEBUG", "RX hdr opcode=0x%04x flags=0x%04x len=%u corr=%s",
                  reader->header.opcode, reader->header.flags, reader->header.payload_len, corr_buf);
    reader->stage = NS_FRAME_STAGE_PAYLOAD;
    reader->have = 0;
    if (reader->header.payload_len == 0) {
        return 0;
    }
    reader->payload = malloc(reader->header.payload_len);
    if (!reader->payload) {
        NS_LOG_ERROR(logger, "Failed to allocate payload (%u bytes)", reader->header.payload_len);
        return -1;
    }
    return 0;
}

int ns_frame_reader_feed(NsFrameReader *reader, const uint8_t *data, size_t len,
                         NsFrameCallback cb, void *user, NsLogger *logger) {
    if (!reader || !data) {
        return -1;
    }
    size_t offset = 0;
    while (offset < len) {
        if (reader->stage == NS_FRAME_STAGE_HEADER) {
            size_t remaining = NS_FRAME_HEADER_LEN - reader->have;
            size_t to_copy = remaining < (len - offset) ? remaining : (len - offset);
            memcpy(reader->header_buf + reader->have, data + offset, to_copy);
            reader->have += to_copy;
            offset += to_copy;
            if (reader->have == NS_FRAME_HEADER_LEN) {
                if (ns_parse_header(reader, logger) != 0) {
                    return -1;
                }
                if (reader->header.payload_len == 0) {
                    if (cb && cb(user, &reader->header, NULL) != 0) {
                        return -1;
                    }
                    ns_frame_reader_reset(reader);
                }
            }
        } else {
            size_t remaining = reader->header.payload_len - reader->have;
            size_t to_copy = remaining < (len - offset) ? remaining : (len - offset);
            memcpy(reader->payload + reader->have, data + offset, to_copy);
            reader->have += to_copy;
            offset += to_copy;
            if (reader->have == reader->header.payload_len) {
                if (cb && cb(user, &reader->header, reader->payload) != 0) {
                    return -1;
                }
                ns_frame_reader_reset(reader);
            }
        }
    }
    return 0;
}
