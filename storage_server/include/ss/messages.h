#ifndef SS_MESSAGES_H
#define SS_MESSAGES_H

#include "common.h"
#include "pb.h"

typedef struct {
    uint32_t error_code;
    char *error_message;
} ss_status_t;

typedef struct {
    char *jwt;
    uint64_t file_id;
} ss_client_read_req_t;

typedef struct {
    char *jwt;
    uint64_t file_id;
} ss_client_stream_req_t;

typedef struct {
    char *jwt;
    uint64_t file_id;
    uint32_t sentence_number;
    uint64_t expected_version;
} ss_client_write_begin_req_t;

typedef struct {
    uint32_t word_index;
    char *content;
} ss_client_write_apply_req_t;

typedef struct {
    char *jwt;
    uint64_t file_id;
} ss_client_undo_req_t;

typedef struct {
    char *jwt;
    uint64_t file_id;
    char *tag;
} ss_client_checkpoint_create_req_t;

typedef struct {
    char *jwt;
    uint64_t file_id;
    char *tag;
} ss_client_checkpoint_view_req_t;

typedef struct {
    char *jwt;
    uint64_t file_id;
    char *tag;
} ss_client_checkpoint_revert_req_t;

typedef struct {
    char *jwt;
    uint64_t file_id;
} ss_client_checkpoint_list_req_t;

typedef struct {
    char *jwt;
    char *server_addr;
    uint32_t server_port;
    uint64_t file_id;
    uint64_t version;
} ss_ticket_t;

typedef struct {
    uint64_t file_id;
    char filename[256];
    char owner[128];
    uint64_t size_bytes;
    uint64_t word_count;
    uint64_t char_count;
    int64_t created_unix;
    int64_t updated_unix;
    int64_t last_access_unix;
    uint64_t version;
} ss_file_summary_msg_t;

typedef struct {
    uint64_t server_id;
    uint64_t file_id;
    char *filename;
    char *owner;
} ss_ns_create_req_t;

typedef struct {
    uint64_t server_id;
    uint64_t file_id;
    char *filename;
} ss_ns_delete_req_t;

typedef struct {
    uint64_t server_id;
} ss_ns_list_req_t;

typedef struct {
    uint64_t server_id;
    uint64_t file_id;
} ss_ns_fetch_req_t;

typedef struct {
    uint64_t server_id;
    uint64_t file_id;
} ss_ns_metadata_req_t;

typedef struct {
    uint64_t file_id;
    uint64_t primary_server_id;
    ss_ticket_t ticket;
} ss_ns_sync_request_t;

typedef struct {
    char *jwt;
    uint64_t file_id;
} ss_ss_sync_pull_req_t;

int ss_decode_status(ss_pb_reader_t *r, uint32_t field, uint32_t wire_type, ss_status_t *status);
void ss_status_free(ss_status_t *status);

int ss_decode_client_read_req(const uint8_t *payload, uint32_t len, ss_client_read_req_t *req);
void ss_client_read_req_free(ss_client_read_req_t *req);

int ss_decode_client_stream_req(const uint8_t *payload, uint32_t len, ss_client_stream_req_t *req);
void ss_client_stream_req_free(ss_client_stream_req_t *req);

int ss_decode_client_write_begin_req(const uint8_t *payload, uint32_t len, ss_client_write_begin_req_t *req);
void ss_client_write_begin_free(ss_client_write_begin_req_t *req);

int ss_decode_client_write_apply_req(const uint8_t *payload, uint32_t len, ss_client_write_apply_req_t *req);
void ss_client_write_apply_free(ss_client_write_apply_req_t *req);

int ss_decode_client_undo_req(const uint8_t *payload, uint32_t len, ss_client_undo_req_t *req);
void ss_client_undo_req_free(ss_client_undo_req_t *req);

int ss_decode_client_checkpoint_create_req(const uint8_t *payload, uint32_t len,
                                           ss_client_checkpoint_create_req_t *req);
void ss_client_checkpoint_create_req_free(ss_client_checkpoint_create_req_t *req);

int ss_decode_client_checkpoint_view_req(const uint8_t *payload, uint32_t len,
                                         ss_client_checkpoint_view_req_t *req);
void ss_client_checkpoint_view_req_free(ss_client_checkpoint_view_req_t *req);

int ss_decode_client_checkpoint_revert_req(const uint8_t *payload, uint32_t len,
                                           ss_client_checkpoint_revert_req_t *req);
void ss_client_checkpoint_revert_req_free(ss_client_checkpoint_revert_req_t *req);

int ss_decode_client_checkpoint_list_req(const uint8_t *payload, uint32_t len,
                                         ss_client_checkpoint_list_req_t *req);
void ss_client_checkpoint_list_req_free(ss_client_checkpoint_list_req_t *req);

int ss_decode_ss_create_req(const uint8_t *payload, uint32_t len, ss_ns_create_req_t *req);
void ss_ns_create_req_free(ss_ns_create_req_t *req);

int ss_decode_ss_delete_req(const uint8_t *payload, uint32_t len, ss_ns_delete_req_t *req);
void ss_ns_delete_req_free(ss_ns_delete_req_t *req);

int ss_decode_ss_list_req(const uint8_t *payload, uint32_t len, ss_ns_list_req_t *req);

int ss_decode_ss_fetch_req(const uint8_t *payload, uint32_t len, ss_ns_fetch_req_t *req);

int ss_decode_ss_metadata_req(const uint8_t *payload, uint32_t len, ss_ns_metadata_req_t *req);

int ss_decode_ss_sync_request(const uint8_t *payload, uint32_t len, ss_ns_sync_request_t *req);
void ss_ns_sync_request_free(ss_ns_sync_request_t *req);

int ss_decode_ss_sync_pull_req(const uint8_t *payload, uint32_t len, ss_ss_sync_pull_req_t *req);
void ss_ss_sync_pull_req_free(ss_ss_sync_pull_req_t *req);

int ss_encode_status(ss_pb_writer_t *w, const ss_status_t *status);
int ss_encode_status_only(ss_pb_writer_t *w, ss_error_t code, const char *message);
int ss_encode_file_summary_field(ss_pb_writer_t *w, uint32_t field_no, const ss_file_summary_msg_t *summary);
int ss_encode_list_files_resp(ss_pb_writer_t *w, const ss_file_summary_msg_t *summaries, size_t count,
                              ss_error_t code, const char *message);
int ss_encode_metadata_resp(ss_pb_writer_t *w, const ss_file_summary_msg_t *summary,
                            ss_error_t code, const char *message);
int ss_encode_fetch_chunk_payload(ss_pb_writer_t *w, const uint8_t *data, size_t len);
int ss_encode_fetch_done_payload(ss_pb_writer_t *w, ss_error_t code, const char *message, uint64_t version);
int ss_encode_sync_result_payload(ss_pb_writer_t *w, uint64_t file_id, bool success, const char *note,
                                  uint64_t new_version, ss_error_t code, const char *message);
int ss_encode_ss_sync_pull_req(ss_pb_writer_t *w, const ss_ss_sync_pull_req_t *req);
int ss_decode_ss_sync_pull_meta(const uint8_t *payload, uint32_t len, ss_file_summary_msg_t *summary);
int ss_decode_ss_sync_pull_done(const uint8_t *payload, uint32_t len, ss_status_t *status, uint64_t *version);

#endif
