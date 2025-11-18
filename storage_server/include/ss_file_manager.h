#ifndef SS_FILE_MANAGER_H
#define SS_FILE_MANAGER_H

#include <pthread.h>
#include <stddef.h>
#include <stdint.h>

#include "ss_config.h"
#include "ss_types.h"

struct SsContext;

typedef struct FileStateEntry FileStateEntry;

typedef struct FileManager {
    SsConfig config;
    pthread_mutex_t lock;
    FileStateEntry *head;
} FileManager;

int ss_file_manager_init(FileManager *mgr, const SsConfig *cfg);
void ss_file_manager_destroy(FileManager *mgr);
FileState *ss_file_manager_get(FileManager *mgr, uint64_t file_id);

int ss_file_state_ensure_loaded(FileState *state);
void ss_file_state_free(FileState *state);

SentenceNode *ss_file_select_kth(FileState *state, uint64_t k);
SentenceNode *ss_file_find_sentence(FileState *state, uint64_t sentence_id);
int ss_file_replace_node(FileState *state, SentenceNode *victim, SentenceNode **new_nodes, size_t new_count);
int ss_file_insert_after(FileState *state, SentenceNode *prev, SentenceNode **new_nodes, size_t new_count);

int ss_file_snapshot_idx(FileState *state);
int ss_file_rebuild_from_original(FileState *state);

int ss_file_materialize(FileState *state, char **out, size_t *out_len);
int ss_file_read_slice(FileState *state, const SentenceNode *node, char **out, size_t *out_len);

int ss_file_load_metadata(FileState *state);
int ss_file_save_metadata(FileState *state);

int ss_file_load_journal(FileState *state, SsJournalRecord *rec);
int ss_file_write_journal(FileState *state, const SsJournalRecord *rec);
int ss_file_mark_journal_committed(FileState *state);
int ss_file_clear_journal(FileState *state);
void ss_file_free_journal_record(SsJournalRecord *rec);

uint64_t ss_count_words(const char *text, size_t len);
int ss_file_recompute_counts(FileState *state, uint64_t *out_words, uint64_t *out_chars, uint64_t *out_bytes);
int ss_file_create(FileManager *mgr, uint64_t file_id, const char *filename, const char *owner);
int ss_file_delete(FileManager *mgr, uint64_t file_id);
int ss_file_list_metadata(FileManager *mgr, SsFileMetadata **metas_out, size_t *count_out);
int ss_file_compact(struct SsContext *ctx, FileManager *mgr, uint64_t file_id);
int ss_file_touch_last_access(FileState *state);

#endif
