#ifndef SS_STORAGE_H
#define SS_STORAGE_H

#include "common.h"
#include "config.h"
#include "logger.h"
#include "session.h"

typedef struct ss_piece_tree ss_piece_tree_t;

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
} ss_file_metadata_t;

typedef struct ss_file {
    uint64_t file_id;
    char path[SS_MAX_PATH];
    ss_file_metadata_t meta;
    pthread_rwlock_t guard;
    ss_piece_tree_t *tree;
    uint64_t next_node_id;
    bool tree_loaded;
} ss_file_t;

#define SS_FILE_BUCKETS 256

typedef struct ss_file_entry {
    uint64_t file_id;
    ss_file_t *file;
    struct ss_file_entry *next;
} ss_file_entry_t;

typedef struct {
    ss_config_t config;
    ss_logger_t *logger;
    uint64_t server_id;
    pthread_rwlock_t files_lock;
    pthread_mutex_t manifest_lock;
    ss_file_entry_t *files[SS_FILE_BUCKETS];
    char files_json_path[SS_MAX_PATH];
    char server_meta_path[SS_MAX_PATH];
} ss_storage_t;

typedef int (*ss_chunk_cb_t)(const uint8_t *data, size_t len, void *ctx);

int ss_storage_init(ss_storage_t *store, const ss_config_t *cfg, ss_logger_t *logger);
void ss_storage_destroy(ss_storage_t *store);
ss_file_t *ss_storage_get_file(ss_storage_t *store, uint64_t file_id);
int ss_storage_load_metadata(ss_storage_t *store, ss_file_t *file);
int ss_storage_save_metadata(ss_storage_t *store, ss_file_t *file);
int ss_storage_load_ptree(ss_storage_t *store, ss_file_t *file);
int ss_storage_save_ptree(ss_storage_t *store, ss_file_t *file);
int ss_storage_materialize(ss_storage_t *store, ss_file_t *file, char **out_buf, size_t *out_len);
int ss_storage_read_sentence(ss_storage_t *store, ss_file_t *file, ss_ptree_node_t *node, char **out_buf,
                             size_t *out_len);
int ss_storage_write_commit(ss_storage_t *store, ss_file_t *file, ss_write_session_t *session, const char *text,
                            size_t text_len, uint64_t user_id, uint64_t *new_version_out);
int ss_storage_undo(ss_storage_t *store, ss_file_t *file, uint64_t user_id, uint64_t *new_version_out);
int ss_storage_checkpoint_create(ss_storage_t *store, ss_file_t *file, const char *tag, uint64_t *version_out);
int ss_storage_checkpoint_list(ss_storage_t *store, ss_file_t *file, char ***tags_out, size_t *tag_count);
int ss_storage_checkpoint_view(ss_storage_t *store, ss_file_t *file, const char *tag, char **data_out,
                               size_t *len_out, uint64_t *version_out);
int ss_storage_checkpoint_revert(ss_storage_t *store, ss_file_t *file, const char *tag, uint64_t user_id,
                                 uint64_t *new_version_out);
int ss_storage_create_file(ss_storage_t *store, uint64_t file_id, const char *filename, const char *owner);
int ss_storage_delete_file(ss_storage_t *store, uint64_t file_id);
int ss_storage_list_all(ss_storage_t *store, ss_file_metadata_t **out_array, size_t *out_count);
int ss_storage_get_metadata_copy(ss_storage_t *store, uint64_t file_id, ss_file_metadata_t *out);
int ss_storage_stream_file(ss_storage_t *store, ss_file_t *file, ss_chunk_cb_t cb, void *ctx);
int ss_storage_rebuild_ptree(ss_storage_t *store, ss_file_t *file);

#endif
