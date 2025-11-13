#ifndef SS_SESSION_H
#define SS_SESSION_H

#include "common.h"
#include "piece_tree.h"

typedef struct {
    uint8_t bytes[SS_CORRID_LEN];
} ss_corr_id_t;

typedef struct {
    uint64_t file_id;
    uint64_t sentence_id;
    int fd;
    ss_corr_id_t corr;
} ss_sentence_lock_t;

typedef struct {
    uint64_t file_id;
    uint64_t sentence_id;
    uint64_t user_id;       
    uint64_t expected_version;
    int fd;
    ss_corr_id_t corr;
    ss_ptree_node_t *anchor_node;
    uint64_t anchor_node_id;
    char **words;
    size_t word_count;
    size_t word_capacity;
} ss_write_session_t;

typedef struct ss_lock_node {
    ss_sentence_lock_t lock;
    struct ss_lock_node *next;
} ss_lock_node_t;

typedef struct ss_session_node {
    ss_write_session_t session;
    struct ss_session_node *next;
} ss_session_node_t;

typedef struct {
    pthread_mutex_t lock;
    ss_lock_node_t *locks;
    ss_session_node_t *sessions;
} ss_session_manager_t;

int ss_session_manager_init(ss_session_manager_t *mgr);
void ss_session_manager_destroy(ss_session_manager_t *mgr);

int ss_session_lock_sentence(ss_session_manager_t *mgr, uint64_t file_id, uint64_t sentence_id,
                             int fd, const uint8_t corr_id[SS_CORRID_LEN]);
void ss_session_unlock_sentence(ss_session_manager_t *mgr, uint64_t file_id, uint64_t sentence_id, int fd);

ss_write_session_t *ss_session_begin(ss_session_manager_t *mgr, uint64_t file_id, uint64_t sentence_id,
                                     uint64_t user_id, uint64_t expected_version, int fd,
                                     const uint8_t corr_id[SS_CORRID_LEN], ss_ptree_node_t *anchor,
                                     const char *sentence_text);
ss_write_session_t *ss_session_get(ss_session_manager_t *mgr, int fd, const uint8_t corr_id[SS_CORRID_LEN]);
int ss_session_apply(ss_write_session_t *session, uint32_t word_index, const char *content);
int ss_session_materialize(ss_write_session_t *session, char **out_sentence);
void ss_session_end(ss_session_manager_t *mgr, int fd, const uint8_t corr_id[SS_CORRID_LEN]);
bool ss_session_has_locks(ss_session_manager_t *mgr, uint64_t file_id);
bool ss_session_has_sessions(ss_session_manager_t *mgr, uint64_t file_id);

#endif
