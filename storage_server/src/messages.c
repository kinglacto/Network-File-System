#include "ss/messages.h"

#include <stdlib.h>
#include <string.h>

int ss_decode_status(ss_pb_reader_t *r, uint32_t field, uint32_t wire_type, ss_status_t *status) {
    if (!status) return -1;
    switch (field) {
        case 1: {
            uint64_t code;
            if (wire_type != 0 || ss_pb_read_varint(r, &code) != 0) return -1;
            status->error_code = (uint32_t)code;
            return 0;
        }
        case 2: {
            if (wire_type != 2) return -1;
            uint8_t *str = NULL;
            uint32_t len = 0;
            if (ss_pb_read_length_prefixed(r, &str, &len) != 0) return -1;
            status->error_message = (char *)str;
            return 0;
        }
        default:
            return ss_pb_skip_field(r, wire_type);
    }
}

void ss_status_free(ss_status_t *status) {
    if (!status) return;
    free(status->error_message);
    status->error_message = NULL;
}

int ss_decode_client_read_req(const uint8_t *payload, uint32_t len, ss_client_read_req_t *req) {
    memset(req, 0, sizeof(*req));
    ss_pb_reader_t r;
    ss_pb_reader_init(&r, payload, len);
    while (r.pos < r.len) {
        uint64_t key;
        if (ss_pb_read_varint(&r, &key) != 0) return -1;
        uint32_t field = key >> 3;
        uint32_t wire = key & 7;
        if (field == 1 && wire == 2) {
            uint8_t *str = NULL;
            if (ss_pb_read_length_prefixed(&r, &str, NULL) != 0) return -1;
            req->jwt = (char *)str;
        } else if (field == 2 && wire == 0) {
            uint64_t val;
            if (ss_pb_read_varint(&r, &val) != 0) return -1;
            req->file_id = val;
        } else {
            if (ss_pb_skip_field(&r, wire) != 0) return -1;
        }
    }
    if (!req->jwt || req->file_id == 0) {
        ss_client_read_req_free(req);
        return -1;
    }
    return 0;
}

void ss_client_read_req_free(ss_client_read_req_t *req) {
    if (!req) return;
    free(req->jwt);
    req->jwt = NULL;
}

int ss_decode_client_stream_req(const uint8_t *payload, uint32_t len, ss_client_stream_req_t *req) {
    memset(req, 0, sizeof(*req));
    ss_pb_reader_t r;
    ss_pb_reader_init(&r, payload, len);
    while (r.pos < r.len) {
        uint64_t key;
        if (ss_pb_read_varint(&r, &key) != 0) return -1;
        uint32_t field = key >> 3;
        uint32_t wire = key & 7;
        if (field == 1 && wire == 2) {
            uint8_t *str = NULL;
            if (ss_pb_read_length_prefixed(&r, &str, NULL) != 0) return -1;
            req->jwt = (char *)str;
        } else if (field == 2 && wire == 0) {
            uint64_t val;
            if (ss_pb_read_varint(&r, &val) != 0) return -1;
            req->file_id = val;
        } else {
            if (ss_pb_skip_field(&r, wire) != 0) return -1;
        }
    }
    if (!req->jwt || req->file_id == 0) {
        ss_client_stream_req_free(req);
        return -1;
    }
    return 0;
}

void ss_client_stream_req_free(ss_client_stream_req_t *req) {
    if (!req) return;
    free(req->jwt);
    req->jwt = NULL;
}

int ss_decode_client_write_begin_req(const uint8_t *payload, uint32_t len, ss_client_write_begin_req_t *req) {
    memset(req, 0, sizeof(*req));
    ss_pb_reader_t r;
    ss_pb_reader_init(&r, payload, len);
    while (r.pos < r.len) {
        uint64_t key;
        if (ss_pb_read_varint(&r, &key) != 0) return -1;
        uint32_t field = key >> 3;
        uint32_t wire = key & 7;
        if (field == 1 && wire == 2) {
            uint8_t *str = NULL;
            if (ss_pb_read_length_prefixed(&r, &str, NULL) != 0) return -1;
            req->jwt = (char *)str;
        } else if (field == 2 && wire == 0) {
            uint64_t val;
            if (ss_pb_read_varint(&r, &val) != 0) return -1;
            req->file_id = val;
        } else if (field == 3 && wire == 0) {
            uint64_t val;
            if (ss_pb_read_varint(&r, &val) != 0) return -1;
            req->sentence_number = (uint32_t)val;
        } else if (field == 4 && wire == 0) {
            uint64_t val;
            if (ss_pb_read_varint(&r, &val) != 0) return -1;
            req->expected_version = val;
        } else {
            if (ss_pb_skip_field(&r, wire) != 0) return -1;
        }
    }
    if (!req->jwt || req->file_id == 0 || req->sentence_number == 0) {
        ss_client_write_begin_free(req);
        return -1;
    }
    return 0;
}

void ss_client_write_begin_free(ss_client_write_begin_req_t *req) {
    if (!req) return;
    free(req->jwt);
    req->jwt = NULL;
}

int ss_decode_client_write_apply_req(const uint8_t *payload, uint32_t len, ss_client_write_apply_req_t *req) {
    memset(req, 0, sizeof(*req));
    ss_pb_reader_t r;
    ss_pb_reader_init(&r, payload, len);
    while (r.pos < r.len) {
        uint64_t key;
        if (ss_pb_read_varint(&r, &key) != 0) return -1;
        uint32_t field = key >> 3;
        uint32_t wire = key & 7;
        if (field == 1 && wire == 0) {
            uint64_t val;
            if (ss_pb_read_varint(&r, &val) != 0) return -1;
            req->word_index = (uint32_t)val;
        } else if (field == 2 && wire == 2) {
            uint8_t *str = NULL;
            if (ss_pb_read_length_prefixed(&r, &str, NULL) != 0) return -1;
            req->content = (char *)str;
        } else {
            if (ss_pb_skip_field(&r, wire) != 0) return -1;
        }
    }
    if (req->word_index == 0 || !req->content) {
        ss_client_write_apply_free(req);
        return -1;
    }
    return 0;
}

void ss_client_write_apply_free(ss_client_write_apply_req_t *req) {
    if (!req) return;
    free(req->content);
    req->content = NULL;
}

int ss_decode_client_undo_req(const uint8_t *payload, uint32_t len, ss_client_undo_req_t *req) {
    memset(req, 0, sizeof(*req));
    ss_pb_reader_t r;
    ss_pb_reader_init(&r, payload, len);
    while (r.pos < r.len) {
        uint64_t key;
        if (ss_pb_read_varint(&r, &key) != 0) return -1;
        uint32_t field = key >> 3;
        uint32_t wire = key & 7;
        if (field == 1 && wire == 2) {
            uint8_t *str = NULL;
            if (ss_pb_read_length_prefixed(&r, &str, NULL) != 0) return -1;
            req->jwt = (char *)str;
        } else if (field == 2 && wire == 0) {
            uint64_t val;
            if (ss_pb_read_varint(&r, &val) != 0) return -1;
            req->file_id = val;
        } else {
            if (ss_pb_skip_field(&r, wire) != 0) return -1;
        }
    }
    if (!req->jwt || req->file_id == 0) {
        ss_client_undo_req_free(req);
        return -1;
    }
    return 0;
}

void ss_client_undo_req_free(ss_client_undo_req_t *req) {
    if (!req) return;
    free(req->jwt);
    req->jwt = NULL;
}

static int decode_checkpoint_common(const uint8_t *payload, uint32_t len, char **jwt_out, uint64_t *file_id_out,
                                    char **tag_out, bool expect_tag) {
    ss_pb_reader_t r;
    ss_pb_reader_init(&r, payload, len);
    char *jwt = NULL;
    char *tag = NULL;
    uint64_t file_id = 0;
    while (r.pos < r.len) {
        uint64_t key;
        if (ss_pb_read_varint(&r, &key) != 0) goto fail;
        uint32_t field = key >> 3;
        uint32_t wire = key & 7;
        if (field == 1 && wire == 2) {
            if (ss_pb_read_length_prefixed(&r, (uint8_t **)&jwt, NULL) != 0) goto fail;
        } else if (field == 2 && wire == 0) {
            if (ss_pb_read_varint(&r, &file_id) != 0) goto fail;
        } else if (field == 3 && wire == 2) {
            if (ss_pb_read_length_prefixed(&r, (uint8_t **)&tag, NULL) != 0) goto fail;
        } else {
            if (ss_pb_skip_field(&r, wire) != 0) goto fail;
        }
    }
    if (!jwt || file_id == 0) goto fail;
    if (expect_tag && !tag) goto fail;
    *jwt_out = jwt;
    *file_id_out = file_id;
    if (tag_out) *tag_out = tag;
    else free(tag);
    return 0;
fail:
    free(jwt);
    free(tag);
    return -1;
}

int ss_decode_client_checkpoint_create_req(const uint8_t *payload, uint32_t len,
                                           ss_client_checkpoint_create_req_t *req) {
    memset(req, 0, sizeof(*req));
    if (decode_checkpoint_common(payload, len, &req->jwt, &req->file_id, &req->tag, true) != 0) {
        ss_client_checkpoint_create_req_free(req);
        return -1;
    }
    return 0;
}

void ss_client_checkpoint_create_req_free(ss_client_checkpoint_create_req_t *req) {
    if (!req) return;
    free(req->jwt);
    free(req->tag);
    req->jwt = NULL;
    req->tag = NULL;
}

int ss_decode_client_checkpoint_view_req(const uint8_t *payload, uint32_t len,
                                         ss_client_checkpoint_view_req_t *req) {
    memset(req, 0, sizeof(*req));
    if (decode_checkpoint_common(payload, len, &req->jwt, &req->file_id, &req->tag, true) != 0) {
        ss_client_checkpoint_view_req_free(req);
        return -1;
    }
    return 0;
}

void ss_client_checkpoint_view_req_free(ss_client_checkpoint_view_req_t *req) {
    if (!req) return;
    free(req->jwt);
    free(req->tag);
    req->jwt = NULL;
    req->tag = NULL;
}

int ss_decode_client_checkpoint_revert_req(const uint8_t *payload, uint32_t len,
                                           ss_client_checkpoint_revert_req_t *req) {
    memset(req, 0, sizeof(*req));
    if (decode_checkpoint_common(payload, len, &req->jwt, &req->file_id, &req->tag, true) != 0) {
        ss_client_checkpoint_revert_req_free(req);
        return -1;
    }
    return 0;
}

void ss_client_checkpoint_revert_req_free(ss_client_checkpoint_revert_req_t *req) {
    if (!req) return;
    free(req->jwt);
    free(req->tag);
    req->jwt = NULL;
    req->tag = NULL;
}

int ss_decode_client_checkpoint_list_req(const uint8_t *payload, uint32_t len,
                                         ss_client_checkpoint_list_req_t *req) {
    memset(req, 0, sizeof(*req));
    if (decode_checkpoint_common(payload, len, &req->jwt, &req->file_id, NULL, false) != 0) {
        ss_client_checkpoint_list_req_free(req);
        return -1;
    }
    return 0;
}

void ss_client_checkpoint_list_req_free(ss_client_checkpoint_list_req_t *req) {
    if (!req) return;
    free(req->jwt);
    req->jwt = NULL;
}

int ss_encode_status(ss_pb_writer_t *w, const ss_status_t *status) {
    if (!w || !status) return -1;
    uint64_t field1 = (1 << 3) | 0;
    uint64_t field2 = (2 << 3) | 2;
    if (ss_pb_write_varint(w, field1) != 0) return -1;
    if (ss_pb_write_varint(w, status->error_code) != 0) return -1;
    if (status->error_message && status->error_message[0]) {
        if (ss_pb_write_varint(w, field2) != 0) return -1;
        uint32_t len = (uint32_t)strlen(status->error_message);
        if (ss_pb_write_length_prefixed(w, status->error_message, len) != 0) return -1;
    }
    return 0;
}

static int decode_string_field(ss_pb_reader_t *r, char **out) {
    uint8_t *buf = NULL;
    if (ss_pb_read_length_prefixed(r, &buf, NULL) != 0) {
        return -1;
    }
    *out = (char *)buf;
    return 0;
}

static int decode_file_summary_message(const uint8_t *payload, uint32_t len, ss_file_summary_msg_t *summary) {
    if (!payload || !summary) return -1;
    memset(summary, 0, sizeof(*summary));
    ss_pb_reader_t r;
    ss_pb_reader_init(&r, payload, len);
    while (r.pos < r.len) {
        uint64_t key;
        if (ss_pb_read_varint(&r, &key) != 0) return -1;
        uint32_t field = key >> 3;
        uint32_t wire = key & 7;
        uint64_t val = 0;
        switch (field) {
            case 1:
                if (ss_pb_read_varint(&r, &val) != 0) return -1;
                summary->file_id = val;
                break;
            case 2: {
                uint8_t *buf = NULL;
                uint32_t blen = 0;
                if (ss_pb_read_length_prefixed(&r, &buf, &blen) != 0) return -1;
                size_t copy = blen < sizeof(summary->filename) - 1 ? blen : sizeof(summary->filename) - 1;
                memcpy(summary->filename, buf, copy);
                summary->filename[copy] = '\0';
                free(buf);
                break;
            }
            case 3: {
                uint8_t *buf = NULL;
                uint32_t blen = 0;
                if (ss_pb_read_length_prefixed(&r, &buf, &blen) != 0) return -1;
                size_t copy = blen < sizeof(summary->owner) - 1 ? blen : sizeof(summary->owner) - 1;
                memcpy(summary->owner, buf, copy);
                summary->owner[copy] = '\0';
                free(buf);
                break;
            }
            case 4:
                if (ss_pb_read_varint(&r, &val) != 0) return -1;
                summary->size_bytes = val;
                break;
            case 5:
                if (ss_pb_read_varint(&r, &val) != 0) return -1;
                summary->word_count = val;
                break;
            case 6:
                if (ss_pb_read_varint(&r, &val) != 0) return -1;
                summary->char_count = val;
                break;
            case 7:
                if (ss_pb_read_varint(&r, &val) != 0) return -1;
                summary->created_unix = (int64_t)val;
                break;
            case 8:
                if (ss_pb_read_varint(&r, &val) != 0) return -1;
                summary->updated_unix = (int64_t)val;
                break;
            case 9:
                if (ss_pb_read_varint(&r, &val) != 0) return -1;
                summary->last_access_unix = (int64_t)val;
                break;
            case 11:
                if (ss_pb_read_varint(&r, &val) != 0) return -1;
                summary->version = val;
                break;
            default:
                if (ss_pb_skip_field(&r, wire) != 0) return -1;
                break;
        }
    }
    return 0;
}

static void ss_ticket_free(ss_ticket_t *ticket) {
    if (!ticket) return;
    free(ticket->jwt);
    free(ticket->server_addr);
    ticket->jwt = NULL;
    ticket->server_addr = NULL;
}

static int decode_ticket_payload(const uint8_t *payload, uint32_t len, ss_ticket_t *ticket) {
    memset(ticket, 0, sizeof(*ticket));
    ss_pb_reader_t r;
    ss_pb_reader_init(&r, payload, len);
    while (r.pos < r.len) {
        uint64_t key;
        if (ss_pb_read_varint(&r, &key) != 0) goto fail;
        uint32_t field = key >> 3;
        uint32_t wire = key & 7;
        if (field == 1 && wire == 2) {
            if (decode_string_field(&r, &ticket->jwt) != 0) goto fail;
        } else if (field == 2 && wire == 2) {
            if (decode_string_field(&r, &ticket->server_addr) != 0) goto fail;
        } else if (field == 3 && wire == 0) {
            if (ss_pb_read_varint(&r, (uint64_t *)&ticket->server_port) != 0) goto fail;
        } else if (field == 4 && wire == 0) {
            if (ss_pb_read_varint(&r, &ticket->file_id) != 0) goto fail;
        } else if (field == 5 && wire == 0) {
            if (ss_pb_read_varint(&r, &ticket->version) != 0) goto fail;
        } else {
            if (ss_pb_skip_field(&r, wire) != 0) goto fail;
        }
    }
    if (!ticket->jwt || !ticket->server_addr) goto fail;
    return 0;
fail:
    ss_ticket_free(ticket);
    return -1;
}

int ss_decode_ss_create_req(const uint8_t *payload, uint32_t len, ss_ns_create_req_t *req) {
    memset(req, 0, sizeof(*req));
    ss_pb_reader_t r;
    ss_pb_reader_init(&r, payload, len);
    while (r.pos < r.len) {
        uint64_t key;
        if (ss_pb_read_varint(&r, &key) != 0) goto fail;
        uint32_t field = key >> 3;
        uint32_t wire = key & 7;
        if (field == 1 && wire == 0) {
            if (ss_pb_read_varint(&r, &req->server_id) != 0) goto fail;
        } else if (field == 2 && wire == 0) {
            if (ss_pb_read_varint(&r, &req->file_id) != 0) goto fail;
        } else if (field == 3 && wire == 2) {
            if (decode_string_field(&r, &req->filename) != 0) goto fail;
        } else if (field == 4 && wire == 2) {
            if (decode_string_field(&r, &req->owner) != 0) goto fail;
        } else {
            if (ss_pb_skip_field(&r, wire) != 0) goto fail;
        }
    }
    if (!req->server_id || !req->file_id || !req->filename || !req->owner) goto fail;
    return 0;
fail:
    ss_ns_create_req_free(req);
    return -1;
}

void ss_ns_create_req_free(ss_ns_create_req_t *req) {
    if (!req) return;
    free(req->filename);
    free(req->owner);
    req->filename = NULL;
    req->owner = NULL;
}

int ss_decode_ss_delete_req(const uint8_t *payload, uint32_t len, ss_ns_delete_req_t *req) {
    memset(req, 0, sizeof(*req));
    ss_pb_reader_t r;
    ss_pb_reader_init(&r, payload, len);
    while (r.pos < r.len) {
        uint64_t key;
        if (ss_pb_read_varint(&r, &key) != 0) goto fail;
        uint32_t field = key >> 3;
        uint32_t wire = key & 7;
        if (field == 1 && wire == 0) {
            if (ss_pb_read_varint(&r, &req->server_id) != 0) goto fail;
        } else if (field == 2 && wire == 0) {
            if (ss_pb_read_varint(&r, &req->file_id) != 0) goto fail;
        } else if (field == 3 && wire == 2) {
            if (decode_string_field(&r, &req->filename) != 0) goto fail;
        } else {
            if (ss_pb_skip_field(&r, wire) != 0) goto fail;
        }
    }
    if (!req->server_id || !req->file_id || !req->filename) goto fail;
    return 0;
fail:
    ss_ns_delete_req_free(req);
    return -1;
}

void ss_ns_delete_req_free(ss_ns_delete_req_t *req) {
    if (!req) return;
    free(req->filename);
    req->filename = NULL;
}

int ss_decode_ss_list_req(const uint8_t *payload, uint32_t len, ss_ns_list_req_t *req) {
    memset(req, 0, sizeof(*req));
    ss_pb_reader_t r;
    ss_pb_reader_init(&r, payload, len);
    while (r.pos < r.len) {
        uint64_t key;
        if (ss_pb_read_varint(&r, &key) != 0) return -1;
        uint32_t field = key >> 3;
        uint32_t wire = key & 7;
        if (field == 1 && wire == 0) {
            if (ss_pb_read_varint(&r, &req->server_id) != 0) return -1;
        } else {
            if (ss_pb_skip_field(&r, wire) != 0) return -1;
        }
    }
    return req->server_id ? 0 : -1;
}

int ss_decode_ss_fetch_req(const uint8_t *payload, uint32_t len, ss_ns_fetch_req_t *req) {
    memset(req, 0, sizeof(*req));
    ss_pb_reader_t r;
    ss_pb_reader_init(&r, payload, len);
    while (r.pos < r.len) {
        uint64_t key;
        if (ss_pb_read_varint(&r, &key) != 0) return -1;
        uint32_t field = key >> 3;
        uint32_t wire = key & 7;
        if (field == 1 && wire == 0) {
            if (ss_pb_read_varint(&r, &req->server_id) != 0) return -1;
        } else if (field == 2 && wire == 0) {
            if (ss_pb_read_varint(&r, &req->file_id) != 0) return -1;
        } else {
            if (ss_pb_skip_field(&r, wire) != 0) return -1;
        }
    }
    return (req->server_id && req->file_id) ? 0 : -1;
}

int ss_decode_ss_metadata_req(const uint8_t *payload, uint32_t len, ss_ns_metadata_req_t *req) {
    memset(req, 0, sizeof(*req));
    ss_pb_reader_t r;
    ss_pb_reader_init(&r, payload, len);
    while (r.pos < r.len) {
        uint64_t key;
        if (ss_pb_read_varint(&r, &key) != 0) return -1;
        uint32_t field = key >> 3;
        uint32_t wire = key & 7;
        if (field == 1 && wire == 0) {
            if (ss_pb_read_varint(&r, &req->server_id) != 0) return -1;
        } else if (field == 2 && wire == 0) {
            if (ss_pb_read_varint(&r, &req->file_id) != 0) return -1;
        } else {
            if (ss_pb_skip_field(&r, wire) != 0) return -1;
        }
    }
    return (req->server_id && req->file_id) ? 0 : -1;
}

int ss_decode_ss_sync_request(const uint8_t *payload, uint32_t len, ss_ns_sync_request_t *req) {
    memset(req, 0, sizeof(*req));
    ss_pb_reader_t r;
    ss_pb_reader_init(&r, payload, len);
    while (r.pos < r.len) {
        uint64_t key;
        if (ss_pb_read_varint(&r, &key) != 0) goto fail;
        uint32_t field = key >> 3;
        uint32_t wire = key & 7;
        if (field == 1 && wire == 0) {
            if (ss_pb_read_varint(&r, &req->file_id) != 0) goto fail;
        } else if (field == 2 && wire == 0) {
            if (ss_pb_read_varint(&r, &req->primary_server_id) != 0) goto fail;
        } else if (field == 3 && wire == 2) {
            uint8_t *buf = NULL;
            uint32_t blen = 0;
            if (ss_pb_read_length_prefixed(&r, &buf, &blen) != 0) goto fail;
            if (decode_ticket_payload(buf, blen, &req->ticket) != 0) {
                free(buf);
                goto fail;
            }
            free(buf);
        } else {
            if (ss_pb_skip_field(&r, wire) != 0) goto fail;
        }
    }
    if (!req->file_id || !req->ticket.jwt) goto fail;
    return 0;
fail:
    ss_ns_sync_request_free(req);
    return -1;
}

void ss_ns_sync_request_free(ss_ns_sync_request_t *req) {
    if (!req) return;
    ss_ticket_free(&req->ticket);
}

int ss_decode_ss_sync_pull_req(const uint8_t *payload, uint32_t len, ss_ss_sync_pull_req_t *req) {
    memset(req, 0, sizeof(*req));
    ss_pb_reader_t r;
    ss_pb_reader_init(&r, payload, len);
    while (r.pos < r.len) {
        uint64_t key;
        if (ss_pb_read_varint(&r, &key) != 0) goto fail;
        uint32_t field = key >> 3;
        uint32_t wire = key & 7;
        if (field == 1 && wire == 2) {
            if (decode_string_field(&r, &req->jwt) != 0) goto fail;
        } else if (field == 2 && wire == 0) {
            if (ss_pb_read_varint(&r, &req->file_id) != 0) goto fail;
        } else {
            if (ss_pb_skip_field(&r, wire) != 0) goto fail;
        }
    }
    if (!req->jwt || !req->file_id) goto fail;
    return 0;
fail:
    ss_ss_sync_pull_req_free(req);
    return -1;
}

void ss_ss_sync_pull_req_free(ss_ss_sync_pull_req_t *req) {
    if (!req) return;
    free(req->jwt);
    req->jwt = NULL;
}

int ss_encode_status_only(ss_pb_writer_t *w, ss_error_t code, const char *message) {
    ss_status_t status = {
        .error_code = code,
        .error_message = (char *)message,
    };
    return ss_encode_status(w, &status);
}

int ss_encode_file_summary_field(ss_pb_writer_t *w, uint32_t field_no, const ss_file_summary_msg_t *summary) {
    if (!w || !summary) return -1;
    ss_pb_writer_t inner;
    if (ss_pb_writer_init(&inner, 128) != 0) return -1;
    ss_pb_write_varint(&inner, (1 << 3) | 0);
    ss_pb_write_varint(&inner, summary->file_id);
    ss_pb_write_varint(&inner, (2 << 3) | 2);
    ss_pb_write_length_prefixed(&inner, summary->filename, (uint32_t)strlen(summary->filename));
    ss_pb_write_varint(&inner, (3 << 3) | 2);
    ss_pb_write_length_prefixed(&inner, summary->owner, (uint32_t)strlen(summary->owner));
    ss_pb_write_varint(&inner, (4 << 3) | 0);
    ss_pb_write_varint(&inner, summary->size_bytes);
    ss_pb_write_varint(&inner, (5 << 3) | 0);
    ss_pb_write_varint(&inner, summary->word_count);
    ss_pb_write_varint(&inner, (6 << 3) | 0);
    ss_pb_write_varint(&inner, summary->char_count);
    ss_pb_write_varint(&inner, (7 << 3) | 0);
    ss_pb_write_varint(&inner, (uint64_t)summary->created_unix);
    ss_pb_write_varint(&inner, (8 << 3) | 0);
    ss_pb_write_varint(&inner, (uint64_t)summary->updated_unix);
    ss_pb_write_varint(&inner, (9 << 3) | 0);
    ss_pb_write_varint(&inner, (uint64_t)summary->last_access_unix);
    ss_pb_write_varint(&inner, (11 << 3) | 0);
    ss_pb_write_varint(&inner, summary->version);
    ss_pb_write_varint(w, (field_no << 3) | 2);
    ss_pb_write_length_prefixed(w, inner.data, inner.len);
    ss_pb_writer_free(&inner);
    return 0;
}

int ss_encode_list_files_resp(ss_pb_writer_t *w, const ss_file_summary_msg_t *summaries, size_t count,
                              ss_error_t code, const char *message) {
    if (ss_encode_status_only(w, code, message) != 0) return -1;
    if (code != SS_OK) return 0;
    for (size_t i = 0; i < count; ++i) {
        if (ss_encode_file_summary_field(w, 2, &summaries[i]) != 0) return -1;
    }
    return 0;
}

int ss_encode_metadata_resp(ss_pb_writer_t *w, const ss_file_summary_msg_t *summary,
                            ss_error_t code, const char *message) {
    if (ss_encode_status_only(w, code, message) != 0) return -1;
    if (code != SS_OK) return 0;
    return ss_encode_file_summary_field(w, 2, summary);
}

int ss_encode_fetch_chunk_payload(ss_pb_writer_t *w, const uint8_t *data, size_t len) {
    if (!w || !data) return -1;
    if (ss_pb_write_varint(w, (1 << 3) | 2) != 0) return -1;
    return ss_pb_write_length_prefixed(w, data, (uint32_t)len);
}

int ss_encode_fetch_done_payload(ss_pb_writer_t *w, ss_error_t code, const char *message, uint64_t version) {
    if (ss_encode_status_only(w, code, message) != 0) return -1;
    if (ss_pb_write_varint(w, (2 << 3) | 0) != 0) return -1;
    if (ss_pb_write_varint(w, version) != 0) return -1;
    return 0;
}

int ss_encode_sync_result_payload(ss_pb_writer_t *w, uint64_t file_id, bool success, const char *note,
                                  uint64_t new_version, ss_error_t code, const char *message) {
    if (!w) return -1;
    if (ss_pb_write_varint(w, (1 << 3) | 0) != 0) return -1;
    if (ss_pb_write_varint(w, file_id) != 0) return -1;
    if (ss_pb_write_varint(w, (2 << 3) | 0) != 0) return -1;
    if (ss_pb_write_varint(w, success ? 1 : 0) != 0) return -1;
    if (note && note[0]) {
        if (ss_pb_write_varint(w, (3 << 3) | 2) != 0) return -1;
        if (ss_pb_write_length_prefixed(w, note, (uint32_t)strlen(note)) != 0) return -1;
    }
    if (ss_pb_write_varint(w, (4 << 3) | 0) != 0) return -1;
    if (ss_pb_write_varint(w, new_version) != 0) return -1;
    ss_status_t status = {.error_code = code, .error_message = (char *)message};
    if (ss_pb_write_varint(w, (5 << 3) | 2) != 0) return -1;
    ss_pb_writer_t status_writer;
    if (ss_pb_writer_init(&status_writer, 32) != 0) return -1;
    if (ss_encode_status(&status_writer, &status) != 0) {
        ss_pb_writer_free(&status_writer);
        return -1;
    }
    int rc = ss_pb_write_length_prefixed(w, status_writer.data, status_writer.len);
    ss_pb_writer_free(&status_writer);
    return rc;
}

int ss_encode_ss_sync_pull_req(ss_pb_writer_t *w, const ss_ss_sync_pull_req_t *req) {
    if (!w || !req || !req->jwt) return -1;
    if (ss_pb_write_varint(w, (1 << 3) | 2) != 0) return -1;
    if (ss_pb_write_length_prefixed(w, req->jwt, (uint32_t)strlen(req->jwt)) != 0) return -1;
    if (ss_pb_write_varint(w, (2 << 3) | 0) != 0) return -1;
    if (ss_pb_write_varint(w, req->file_id) != 0) return -1;
    return 0;
}

int ss_decode_ss_sync_pull_meta(const uint8_t *payload, uint32_t len, ss_file_summary_msg_t *summary) {
    if (!payload || !summary) return -1;
    ss_pb_reader_t r;
    ss_pb_reader_init(&r, payload, len);
    while (r.pos < r.len) {
        uint64_t key;
        if (ss_pb_read_varint(&r, &key) != 0) return -1;
        uint32_t field = key >> 3;
        uint32_t wire = key & 7;
        if (field == 1 && wire == 2) {
            uint8_t *buf = NULL;
            uint32_t blen = 0;
            if (ss_pb_read_length_prefixed(&r, &buf, &blen) != 0) {
                free(buf);
                return -1;
            }
            int rc = decode_file_summary_message(buf, blen, summary);
            free(buf);
            return rc;
        } else {
            if (ss_pb_skip_field(&r, wire) != 0) return -1;
        }
    }
    return -1;
}

int ss_decode_ss_sync_pull_done(const uint8_t *payload, uint32_t len, ss_status_t *status, uint64_t *version) {
    if (!payload || !status || !version) return -1;
    ss_pb_reader_t r;
    ss_pb_reader_init(&r, payload, len);
    status->error_code = SS_OK;
    status->error_message = NULL;
    *version = 0;
    while (r.pos < r.len) {
        uint64_t key;
        if (ss_pb_read_varint(&r, &key) != 0) goto fail;
        uint32_t field = key >> 3;
        uint32_t wire = key & 7;
        if (field == 1 && wire == 2) {
            uint8_t *buf = NULL;
            uint32_t blen = 0;
            if (ss_pb_read_length_prefixed(&r, &buf, &blen) != 0) goto fail;
            ss_pb_reader_t sr;
            ss_pb_reader_init(&sr, buf, blen);
            while (sr.pos < sr.len) {
                uint64_t skey;
                if (ss_pb_read_varint(&sr, &skey) != 0) break;
                uint32_t sfield = skey >> 3;
                uint32_t swire = skey & 7;
                ss_decode_status(&sr, sfield, swire, status);
            }
            free(buf);
        } else if (field == 2 && wire == 0) {
            if (ss_pb_read_varint(&r, version) != 0) goto fail;
        } else {
            if (ss_pb_skip_field(&r, wire) != 0) goto fail;
        }
    }
    return 0;
fail:
    ss_status_free(status);
    return -1;
}
