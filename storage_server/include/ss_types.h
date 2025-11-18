#ifndef SS_TYPES_H
#define SS_TYPES_H

#include <pthread.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "ss_config.h"

#ifndef PATH_MAX
#define PATH_MAX 4096
#endif

typedef enum {
    SS_BUFFER_ORIGINAL = 0,
    SS_BUFFER_APPEND = 1
} SsBufferKind;

typedef struct SentenceNode SentenceNode;
struct SentenceNode {
    SsBufferKind buf;
    uint64_t start;  // inclusive offset within the buffer file
    uint64_t end;    // exclusive offset
    uint64_t sentence_id;
    SentenceNode *prev;
    SentenceNode *next;
};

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
} SsFileMetadata;

typedef enum {
    SS_JOURNAL_EMPTY = 0,
    SS_JOURNAL_PREPARED = 1,
    SS_JOURNAL_COMMITTED = 2
} SsJournalState;

typedef struct {
    SsJournalState state;
    uint64_t file_id;
    uint64_t prior_version;
    int64_t ts_unix;
    uint64_t user_id;
    uint64_t before_size;
    uint8_t *before_bytes;  // malloc-owned
} SsJournalRecord;

#define SS_SENTENCE_APPEND_SENTINEL UINT64_C(0xFFFFFFFFFFFFFFFF)

typedef struct {
    uint64_t file_id;
    const SsConfig *config;
    char dir_path[PATH_MAX];
    char original_path[PATH_MAX];
    char append_path[PATH_MAX];
    char metadata_path[PATH_MAX];
    char idx_path[PATH_MAX];
    char journal_path[PATH_MAX];
    char checkpoints_path[PATH_MAX];
    SentenceNode *head;
    SentenceNode *tail;
    uint64_t sentence_count;
    uint64_t next_sentence_id;
    uint64_t append_size;
    uint8_t loaded;
    uint64_t active_readers;
    uint8_t deleting;
    SsFileMetadata metadata;
    pthread_rwlock_t guard;   // shared/exclusive file_guard
    pthread_mutex_t state_lock;  // protects sentence list & load transitions
} FileState;

#endif
