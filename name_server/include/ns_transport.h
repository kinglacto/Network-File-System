#ifndef NS_TRANSPORT_H
#define NS_TRANSPORT_H

#include "ns_common.h"
#include "ns_logger.h"

#define NS_FRAME_MAGIC_BYTES "NFS1"
#define NS_FRAME_HEADER_LEN 30
#define NS_MAX_FRAME_PAYLOAD (16 * 1024 * 1024)

#define NS_FLAG_REQ 0x0001
#define NS_FLAG_RESP 0x0002
#define NS_FLAG_ERROR 0x0004
#define NS_FLAG_MORE 0x0008
#define NS_FLAG_STOP 0x0010
#define NS_FLAG_HEARTBEAT 0x0020

typedef struct NsFrameHeader {
    uint32_t magic;
    uint8_t version;
    uint8_t header_len;
    uint16_t opcode;
    uint16_t flags;
    uint8_t corr_id[16];
    uint32_t payload_len;
} NsFrameHeader;

typedef enum {
    NS_FRAME_STAGE_HEADER = 0,
    NS_FRAME_STAGE_PAYLOAD = 1,
} NsFrameStage;

typedef struct NsFrameReader NsFrameReader;
typedef int (*NsFrameCallback)(void *user, const NsFrameHeader *hdr, const uint8_t *payload);

struct NsFrameReader {
    NsFrameStage stage;
    size_t have;
    NsFrameHeader header;
    uint8_t header_buf[NS_FRAME_HEADER_LEN];
    uint8_t *payload;
};

void ns_frame_reader_init(NsFrameReader *reader);
void ns_frame_reader_reset(NsFrameReader *reader);
int ns_frame_reader_feed(NsFrameReader *reader, const uint8_t *data, size_t len,
                         NsFrameCallback cb, void *user, NsLogger *logger);

#endif /* NS_TRANSPORT_H */
