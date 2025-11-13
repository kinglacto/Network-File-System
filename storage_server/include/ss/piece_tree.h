#ifndef SS_PIECE_TREE_H
#define SS_PIECE_TREE_H

#include "common.h"

typedef enum {
    SS_BUF_ORIGINAL = 0,
    SS_BUF_APPEND = 1,
} ss_buffer_id_t;

typedef struct {
    ss_buffer_id_t buf;
    uint64_t start;
    uint64_t end;
} ss_piece_t;

typedef struct ss_ptree_node {
    ss_piece_t piece;
    struct ss_ptree_node *left;
    struct ss_ptree_node *right;
    struct ss_ptree_node *parent;
    bool red;
    uint32_t size;
    uint64_t node_id;
} ss_ptree_node_t;

typedef struct ss_piece_tree {
    ss_ptree_node_t *root;
    ss_ptree_node_t sentinel;
    uint64_t next_node_id;
} ss_piece_tree_t;

ss_piece_tree_t *ss_piece_tree_create(void);
void ss_piece_tree_destroy(ss_piece_tree_t *tree);
void ss_piece_tree_reset(ss_piece_tree_t *tree);
void ss_piece_tree_set_next_id(ss_piece_tree_t *tree, uint64_t next_id);
uint32_t ss_piece_tree_size(const ss_piece_tree_t *tree);
ss_ptree_node_t *ss_piece_tree_select(ss_piece_tree_t *tree, uint64_t k);
ss_ptree_node_t *ss_piece_tree_find(ss_piece_tree_t *tree, uint64_t node_id);
int ss_piece_tree_rank(ss_piece_tree_t *tree, ss_ptree_node_t *node, uint64_t *rank_out);
int ss_piece_tree_insert_at(ss_piece_tree_t *tree, uint64_t index, const ss_piece_t *pieces, size_t piece_count);
int ss_piece_tree_delete_node(ss_piece_tree_t *tree, ss_ptree_node_t *node);
int ss_piece_tree_replace(ss_piece_tree_t *tree, uint64_t node_id, const ss_piece_t *pieces, size_t piece_count, uint64_t *rank_out);
typedef int (*ss_ptree_visit_fn)(ss_ptree_node_t *node, void *arg);
int ss_piece_tree_inorder(ss_piece_tree_t *tree, ss_ptree_visit_fn fn, void *arg);

#endif
