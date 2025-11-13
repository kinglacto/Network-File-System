#ifndef SS_PB_H
#define SS_PB_H

#include "common.h"

typedef struct {
    const uint8_t *data;
    size_t len;
    size_t pos;
} ss_pb_reader_t;

typedef struct {
    uint8_t *data;
    size_t len;
    size_t capacity;
} ss_pb_writer_t;

void ss_pb_reader_init(ss_pb_reader_t *r, const uint8_t *data, size_t len);
int ss_pb_read_varint(ss_pb_reader_t *r, uint64_t *out);
int ss_pb_read_bytes(ss_pb_reader_t *r, uint32_t len, uint8_t **out);
int ss_pb_skip_field(ss_pb_reader_t *r, uint32_t wire_type);
int ss_pb_read_length_prefixed(ss_pb_reader_t *r, uint8_t **out, uint32_t *len);

int ss_pb_writer_init(ss_pb_writer_t *w, size_t initial_capacity);
void ss_pb_writer_free(ss_pb_writer_t *w);
int ss_pb_write_varint(ss_pb_writer_t *w, uint64_t value);
int ss_pb_write_length_prefixed(ss_pb_writer_t *w, const void *data, uint32_t len);
int ss_pb_write_bytes(ss_pb_writer_t *w, const void *data, size_t len);

#endif
