#include "ss/pb.h"

#include <stdlib.h>
#include <string.h>

static int ensure_capacity(ss_pb_writer_t *w, size_t extra) {
    if (w->len + extra <= w->capacity) return 0;
    size_t new_cap = w->capacity == 0 ? 64 : w->capacity * 2;
    while (new_cap < w->len + extra) new_cap *= 2;
    uint8_t *tmp = realloc(w->data, new_cap);
    if (!tmp) return -1;
    w->data = tmp;
    w->capacity = new_cap;
    return 0;
}

void ss_pb_reader_init(ss_pb_reader_t *r, const uint8_t *data, size_t len) {
    r->data = data;
    r->len = len;
    r->pos = 0;
}

int ss_pb_read_varint(ss_pb_reader_t *r, uint64_t *out) {
    if (!r || !out) return -1;
    uint64_t result = 0;
    int shift = 0;
    while (r->pos < r->len && shift <= 63) {
        uint8_t byte = r->data[r->pos++];
        result |= ((uint64_t)(byte & 0x7F)) << shift;
        if ((byte & 0x80) == 0) {
            *out = result;
            return 0;
        }
        shift += 7;
    }
    return -1;
}

int ss_pb_skip_field(ss_pb_reader_t *r, uint32_t wire_type) {
    uint64_t tmp;
    switch (wire_type) {
        case 0: // varint
            return ss_pb_read_varint(r, &tmp);
        case 1: // 64-bit
            if (r->pos + 8 > r->len) return -1;
            r->pos += 8;
            return 0;
        case 2: // length-delimited
            if (ss_pb_read_varint(r, &tmp) != 0) return -1;
            if (r->pos + tmp > r->len) return -1;
            r->pos += tmp;
            return 0;
        case 5: // 32-bit
            if (r->pos + 4 > r->len) return -1;
            r->pos += 4;
            return 0;
        default:
            return -1;
    }
}

int ss_pb_read_bytes(ss_pb_reader_t *r, uint32_t len, uint8_t **out) {
    if (r->pos + len > r->len) return -1;
    uint8_t *buf = malloc(len);
    if (!buf) return -1;
    memcpy(buf, r->data + r->pos, len);
    r->pos += len;
    *out = buf;
    return 0;
}

int ss_pb_read_length_prefixed(ss_pb_reader_t *r, uint8_t **out, uint32_t *len) {
    uint64_t l = 0;
    if (ss_pb_read_varint(r, &l) != 0) return -1;
    if (r->pos + l > r->len) return -1;
    uint8_t *buf = malloc(l + 1);
    if (!buf) return -1;
    memcpy(buf, r->data + r->pos, l);
    buf[l] = '\0';
    r->pos += l;
    if (out) *out = buf;
    if (len) *len = (uint32_t)l;
    return 0;
}

int ss_pb_writer_init(ss_pb_writer_t *w, size_t initial_capacity) {
    memset(w, 0, sizeof(*w));
    w->capacity = initial_capacity ? initial_capacity : 64;
    w->data = malloc(w->capacity);
    if (!w->data) return -1;
    return 0;
}

void ss_pb_writer_free(ss_pb_writer_t *w) {
    if (!w) return;
    free(w->data);
    w->data = NULL;
    w->capacity = 0;
    w->len = 0;
}

int ss_pb_write_bytes(ss_pb_writer_t *w, const void *data, size_t len) {
    if (ensure_capacity(w, len) != 0) return -1;
    memcpy(w->data + w->len, data, len);
    w->len += len;
    return 0;
}

int ss_pb_write_varint(ss_pb_writer_t *w, uint64_t value) {
    uint8_t buf[10];
    size_t idx = 0;
    while (value >= 0x80) {
        buf[idx++] = (uint8_t)(value | 0x80);
        value >>= 7;
    }
    buf[idx++] = (uint8_t)value;
    return ss_pb_write_bytes(w, buf, idx);
}

int ss_pb_write_length_prefixed(ss_pb_writer_t *w, const void *data, uint32_t len) {
    if (ss_pb_write_varint(w, len) != 0) return -1;
    return ss_pb_write_bytes(w, data, len);
}
