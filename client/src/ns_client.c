#include "ns_client.h"

#include "transport.h"
#include "uuid.h"

#include <errno.h>
#include <stdlib.h>
#include <string.h>

int ns_request(ClientSession *session, uint16_t opcode, const ProtobufCMessage *req,
               NfsFrameHeader *resp_hdr, uint8_t **resp_payload) {
    if (!session || !resp_hdr || !resp_payload) {
        errno = EINVAL;
        return -1;
    }
    if (session_connect_ns(session) != 0) {
        return -1;
    }
    uint8_t corr_id[16];
    if (uuid_v4(corr_id) != 0) {
        return -1;
    }
    char peer[160];
    snprintf(peer, sizeof(peer), "%s:%u", session->config.ns_host, session->config.ns_port);
    if (transport_send_proto(session->ns_fd, opcode, NFS_FLAG_REQ, corr_id, req,
                             session->logger, peer) != 0) {
        return -1;
    }
    while (1) {
        NfsFrameHeader hdr;
        uint8_t *payload = NULL;
        if (transport_recv(session->ns_fd, &hdr, &payload, session->logger) != 0) {
            return -1;
        }
        if (memcmp(hdr.corr_id, corr_id, 16) != 0) {
            /* unexpected corrid, drop and continue */
            free(payload);
            continue;
        }
        if (!(hdr.flags & NFS_FLAG_RESP)) {
            free(payload);
            continue;
        }
        *resp_hdr = hdr;
        *resp_payload = payload;
        return 0;
    }
}
