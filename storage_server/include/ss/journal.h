#ifndef SS_JOURNAL_H
#define SS_JOURNAL_H

#include "common.h"
#include "piece_tree.h"

typedef enum {
    SS_JNL_EMPTY = 0,
    SS_JNL_PREPARED = 1,
    SS_JNL_COMMITTED = 2,
} ss_journal_state_t;

typedef struct {
    uint8_t buf;
    uint64_t start;
    uint64_t end;
} ss_disk_piece_t;

typedef struct {
    ss_journal_state_t state;
    uint64_t file_id;
    uint64_t prior_version;
    int64_t ts_unix;
    uint64_t uid;
    uint64_t k;
    ss_piece_t before_piece;
    ss_disk_piece_t *after_pieces;
    uint32_t after_count;
    uint64_t append_size_at_commit;
} ss_journal_record_t;

int ss_journal_write(const char *path, const ss_journal_record_t *record);
int ss_journal_mark_committed(const char *path);
int ss_journal_load(const char *path, ss_journal_record_t *record);
void ss_journal_record_free(ss_journal_record_t *record);

#endif
