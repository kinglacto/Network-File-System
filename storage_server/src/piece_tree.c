#include "ss/piece_tree.h"

#include <stdlib.h>

static ss_ptree_node_t *ss_nil(ss_piece_tree_t *tree) {
    return &tree->sentinel;
}

static void ss_ptree_update_size(ss_ptree_node_t *node) {
    if (!node) return;
    node->size = 1 + node->left->size + node->right->size;
}

static ss_ptree_node_t *ss_ptree_create_node(ss_piece_tree_t *tree, const ss_piece_t *piece) {
    ss_ptree_node_t *node = calloc(1, sizeof(ss_ptree_node_t));
    if (!node) return NULL;
    node->piece = *piece;
    node->red = true;
    node->size = 1;
    node->left = node->right = node->parent = ss_nil(tree);
    node->node_id = tree->next_node_id++;
    return node;
}

ss_piece_tree_t *ss_piece_tree_create(void) {
    ss_piece_tree_t *tree = calloc(1, sizeof(ss_piece_tree_t));
    if (!tree) return NULL;
    tree->sentinel.left = tree->sentinel.right = tree->sentinel.parent = &tree->sentinel;
    tree->sentinel.red = false;
    tree->sentinel.size = 0;
    tree->sentinel.node_id = 0;
    tree->root = ss_nil(tree);
    tree->next_node_id = 1;
    return tree;
}

static void ss_ptree_free_nodes(ss_piece_tree_t *tree, ss_ptree_node_t *node) {
    if (node == ss_nil(tree)) {
        return;
    }
    ss_ptree_free_nodes(tree, node->left);
    ss_ptree_free_nodes(tree, node->right);
    free(node);
}

void ss_piece_tree_destroy(ss_piece_tree_t *tree) {
    if (!tree) return;
    ss_ptree_free_nodes(tree, tree->root);
    free(tree);
}

void ss_piece_tree_reset(ss_piece_tree_t *tree) {
    if (!tree) return;
    ss_ptree_free_nodes(tree, tree->root);
    tree->root = ss_nil(tree);
    tree->sentinel.left = tree->sentinel.right = tree->sentinel.parent = &tree->sentinel;
    tree->sentinel.red  = false;
    tree->sentinel.size = 0;
    tree->sentinel.node_id = 0;
    tree->next_node_id = 1;
}

void ss_piece_tree_set_next_id(ss_piece_tree_t *tree, uint64_t next_id) {
    if (tree) {
        tree->next_node_id = next_id;
    }
}

uint32_t ss_piece_tree_size(const ss_piece_tree_t *tree) {
    if (!tree || tree->root == &tree->sentinel) return 0;
    return tree->root->size;
}

static void left_rotate(ss_piece_tree_t *tree, ss_ptree_node_t *x) {
    ss_ptree_node_t *nil = ss_nil(tree);
    ss_ptree_node_t *y = x->right;
    x->right = y->left;
    if (y->left != nil) {
        y->left->parent = x;
    }
    y->parent = x->parent;
    if (x->parent == nil) {
        tree->root = y;
    } else if (x == x->parent->left) {
        x->parent->left = y;
    } else {
        x->parent->right = y;
    }
    y->left = x;
    x->parent = y;
    ss_ptree_update_size(x);
    ss_ptree_update_size(y);
}

static void right_rotate(ss_piece_tree_t *tree, ss_ptree_node_t *y) {
    ss_ptree_node_t *nil = ss_nil(tree);
    ss_ptree_node_t *x = y->left;
    y->left = x->right;
    if (x->right != nil) {
        x->right->parent = y;
    }
    x->parent = y->parent;
    if (y->parent == nil) {
        tree->root = x;
    } else if (y == y->parent->left) {
        y->parent->left = x;
    } else {
        y->parent->right = x;
    }
    x->right = y;
    y->parent = x;
    ss_ptree_update_size(y);
    ss_ptree_update_size(x);
}

static void insert_fixup(ss_piece_tree_t *tree, ss_ptree_node_t *z) {
    while (z->parent->red) {
        if (z->parent == z->parent->parent->left) {
            ss_ptree_node_t *y = z->parent->parent->right;
            if (y->red) {
                z->parent->red = false;
                y->red = false;
                z->parent->parent->red = true;
                z = z->parent->parent;
            } else {
                if (z == z->parent->right) {
                    z = z->parent;
                    left_rotate(tree, z);
                }
                z->parent->red = false;
                z->parent->parent->red = true;
                right_rotate(tree, z->parent->parent);
            }
        } else {
            ss_ptree_node_t *y = z->parent->parent->left;
            if (y->red) {
                z->parent->red = false;
                y->red = false;
                z->parent->parent->red = true;
                z = z->parent->parent;
            } else {
                if (z == z->parent->left) {
                    z = z->parent;
                    right_rotate(tree, z);
                }
                z->parent->red = false;
                z->parent->parent->red = true;
                left_rotate(tree, z->parent->parent);
            }
        }
    }
    tree->root->red = false;
}

static void transplant(ss_piece_tree_t *tree, ss_ptree_node_t *u, ss_ptree_node_t *v) {
    ss_ptree_node_t *nil = ss_nil(tree);
    if (u->parent == nil) {
        tree->root = v;
    } else if (u == u->parent->left) {
        u->parent->left = v;
    } else {
        u->parent->right = v;
    }
    v->parent = u->parent;
}

static void delete_fixup(ss_piece_tree_t *tree, ss_ptree_node_t *x) {
    while (x != tree->root && !x->red) {
        if (x == x->parent->left) {
            ss_ptree_node_t *w = x->parent->right;
            if (w->red) {
                w->red = false;
                x->parent->red = true;
                left_rotate(tree, x->parent);
                w = x->parent->right;
            }
            if (!w->left->red && !w->right->red) {
                w->red = true;
                x = x->parent;
            } else {
                if (!w->right->red) {
                    w->left->red = false;
                    w->red = true;
                    right_rotate(tree, w);
                    w = x->parent->right;
                }
                w->red = x->parent->red;
                x->parent->red = false;
                w->right->red = false;
                left_rotate(tree, x->parent);
                x = tree->root;
            }
        } else {
            ss_ptree_node_t *w = x->parent->left;
            if (w->red) {
                w->red = false;
                x->parent->red = true;
                right_rotate(tree, x->parent);
                w = x->parent->left;
            }
            if (!w->right->red && !w->left->red) {
                w->red = true;
                x = x->parent;
            } else {
                if (!w->left->red) {
                    w->right->red = false;
                    w->red = true;
                    left_rotate(tree, w);
                    w = x->parent->left;
                }
                w->red = x->parent->red;
                x->parent->red = false;
                w->left->red = false;
                right_rotate(tree, x->parent);
                x = tree->root;
            }
        }
    }
    x->red = false;
}

static void update_sizes_upward(ss_piece_tree_t *tree, ss_ptree_node_t *node) {
    ss_ptree_node_t *nil = ss_nil(tree);
    while (node != nil) {
        ss_ptree_update_size(node);
        node = node->parent;
    }
}

static ss_ptree_node_t *tree_min(ss_piece_tree_t *tree, ss_ptree_node_t *node) {
    ss_ptree_node_t *nil = ss_nil(tree);
    while (node->left != nil) {
        node = node->left;
    }
    return node;
}

static ss_ptree_node_t *tree_max(ss_piece_tree_t *tree, ss_ptree_node_t *node) {
    ss_ptree_node_t *nil = ss_nil(tree);
    while (node->right != nil) {
        node = node->right;
    }
    return node;
}

ss_ptree_node_t *ss_piece_tree_select(ss_piece_tree_t *tree, uint64_t k) {
    if (!tree || tree->root == ss_nil(tree) || k == 0 || k > tree->root->size) {
        return NULL;
    }
    ss_ptree_node_t *x = tree->root;
    ss_ptree_node_t *nil = ss_nil(tree);
    while (x != nil) {
        uint64_t left_size = x->left->size;
        if (k == left_size + 1) {
            return x;
        } else if (k <= left_size) {
            x = x->left;
        } else {
            k -= left_size + 1;
            x = x->right;
        }
    }
    return NULL;
}

ss_ptree_node_t *ss_piece_tree_find(ss_piece_tree_t *tree, uint64_t node_id) {
    if (!tree || tree->root == ss_nil(tree) || node_id == 0) {
        return NULL;
    }
    // In-order search (O(n)); acceptable per LLD due to defensive fallback.
    size_t capacity = 1024;
    size_t top = 0;
    ss_ptree_node_t **stack = malloc(capacity * sizeof(ss_ptree_node_t *));
    if (!stack) {
        return NULL;
    }
    ss_ptree_node_t *cur = tree->root;
    ss_ptree_node_t *nil = ss_nil(tree);
    while ((cur != nil || top > 0)) {
        while (cur != nil) {
            if (top >= capacity) {
                capacity *= 2;
                ss_ptree_node_t **new_stack = realloc(stack, capacity * sizeof(*new_stack));
                if (!new_stack) {
                    free(stack);
                    return NULL;
                }
                stack = new_stack;
            }
            stack[top++] = cur;
            cur = cur->left;
        }
        if (top == 0) break;
        cur = stack[--top];
        if (cur->node_id == node_id) {
            ss_ptree_node_t *result = cur;
            free(stack);
            return result;
        }
        cur = cur->right;
    }
    free(stack);
    return NULL;
}

int ss_piece_tree_rank(ss_piece_tree_t *tree, ss_ptree_node_t *node, uint64_t *rank_out) {
    if (!tree || !node || node == ss_nil(tree) || !rank_out) {
        return -1;
    }
    uint64_t rank = node->left->size + 1;
    ss_ptree_node_t *y = node;
    while (y != tree->root) {
        if (y == y->parent->right) {
            rank += y->parent->left->size + 1;
        }
        y = y->parent;
    }
    *rank_out = rank;
    return 0;
}

static void link_new_node(ss_piece_tree_t *tree, ss_ptree_node_t *parent, ss_ptree_node_t *node, bool as_left) {
    ss_ptree_node_t *nil = ss_nil(tree);
    node->left = node->right = nil;
    node->parent = parent;
    if (parent == nil) {
        tree->root = node;
    } else if (as_left) {
        parent->left = node;
    } else {
        parent->right = node;
    }
    update_sizes_upward(tree, parent);
    insert_fixup(tree, node);
}

static void insert_before_node(ss_piece_tree_t *tree, ss_ptree_node_t *target, ss_ptree_node_t *node) {
    ss_ptree_node_t *nil = ss_nil(tree);
    if (target == nil) {
        // tree empty
        link_new_node(tree, nil, node, false);
        node->red = false;
        return;
    }
    if (target->left == nil) {
        link_new_node(tree, target, node, true);
    } else {
        ss_ptree_node_t *pred = tree_max(tree, target->left);
        link_new_node(tree, pred, node, false);
    }
}

static void insert_after_node(ss_piece_tree_t *tree, ss_ptree_node_t *target, ss_ptree_node_t *node) {
    ss_ptree_node_t *nil = ss_nil(tree);
    if (target == nil) {
        link_new_node(tree, nil, node, false);
        node->red = false;
        return;
    }
    if (target->right == nil) {
        link_new_node(tree, target, node, false);
    } else {
        ss_ptree_node_t *succ = tree_min(tree, target->right);
        link_new_node(tree, succ, node, true);
    }
}

int ss_piece_tree_insert_at(ss_piece_tree_t *tree, uint64_t index,
                            const ss_piece_t *pieces, size_t piece_count) {
    if (!tree || !pieces || piece_count == 0) return -1;

    uint64_t size = ss_piece_tree_size(tree);
    if (index == 0 || index > size + 1) return -1;

    // pre-allocate
    ss_ptree_node_t **buf = calloc(piece_count, sizeof(*buf));
    if (!buf) return -1;

    for (size_t i = 0; i < piece_count; ++i) {
        buf[i] = ss_ptree_create_node(tree, &pieces[i]);
        if (!buf[i]) {
            for (size_t j = 0; j < i; ++j) free(buf[j]);
            free(buf);
            return -1;
        }
    }

    // All good—perform the actual inserts
    for (size_t i = 0; i < piece_count; ++i) {
        ss_ptree_node_t *node = buf[i];
        if (size == 0) {
            tree->root   = node;
            node->parent = ss_nil(tree);
            node->left   = ss_nil(tree);
            node->right  = ss_nil(tree);
            node->red    = false;
            size = 1;
            index++;
            continue;
        }
        if (index > size) {
            ss_ptree_node_t *last = tree_max(tree, tree->root);
            insert_after_node(tree, last, node);
        } else {
            ss_ptree_node_t *target = ss_piece_tree_select(tree, index);
            insert_before_node(tree, target, node);
        }
        size++;
        index++;
    }

    free(buf);
    return 0;
}


static void decrement_sizes(ss_piece_tree_t *tree, ss_ptree_node_t *node) {
    ss_ptree_node_t *nil = ss_nil(tree);
    while (node != nil) {
        node->size--;
        node = node->parent;
    }
}

int ss_piece_tree_delete_node(ss_piece_tree_t *tree, ss_ptree_node_t *z) {
    if (!tree || !z || z == ss_nil(tree)) {
        return -1;
    }
    ss_ptree_node_t *nil = ss_nil(tree);
    ss_ptree_node_t *y = z;
    ss_ptree_node_t *x = NULL;
    bool decremented_once = false;
    bool y_original_red = y->red;
    if (z->left == nil) {
        x = z->right;
        transplant(tree, z, z->right);
        decrement_sizes(tree, z->parent);
    } else if (z->right == nil) {
        x = z->left;
        transplant(tree, z, z->left);
        decrement_sizes(tree, z->parent);
    } else {
        y = tree_min(tree, z->right);
        y_original_red = y->red;
        x = y->right;
        if (y->parent == z) {
            x->parent = y;
        } else {
            transplant(tree, y, y->right);
            y->right = z->right;
            y->right->parent = y;
            decrement_sizes(tree, y->parent);
            decremented_once = true;
        }
        transplant(tree, z, y);
        y->left = z->left;
        y->left->parent = y;
        y->red = z->red;
        ss_ptree_update_size(y);
        if (!decremented_once) {
            // Only decrement sizes up the ancestor chain once for the single removed node.
            decrement_sizes(tree, y->parent);
        }
    }
    if (!y_original_red) {
        delete_fixup(tree, x);
    }
    free(z);
    return 0;
}

int ss_piece_tree_replace(ss_piece_tree_t *tree, uint64_t node_id, const ss_piece_t *pieces, size_t piece_count, uint64_t *rank_out) {
    if (!tree) return -1;
    ss_ptree_node_t *node = ss_piece_tree_find(tree, node_id);
    if (!node) return -1;
    uint64_t index = 0;
    if (ss_piece_tree_rank(tree, node, &index) != 0) {
        return -1;
    }
    if (rank_out) {
        *rank_out = index;
    }
    if (ss_piece_tree_delete_node(tree, node) != 0) {
        return -1;
    }
    if (piece_count == 0) {
        return 0;
    }
    return ss_piece_tree_insert_at(tree, index, pieces, piece_count);
}

int ss_piece_tree_inorder(ss_piece_tree_t *tree, ss_ptree_visit_fn fn, void *arg) {
    if (!tree || !fn) return -1;
    ss_ptree_node_t *nil = ss_nil(tree);
    size_t capacity = 4096;
    size_t top = 0;
    ss_ptree_node_t **stack = malloc(capacity * sizeof(*stack));
    if (!stack) return -1;
    ss_ptree_node_t *cur = tree->root;
    while (cur != nil || top > 0) {
        while (cur != nil) {
            if (top >= capacity) {
                capacity *= 2;
                ss_ptree_node_t **new_stack = realloc(stack, capacity * sizeof(*new_stack));
                if (!new_stack) {
                    free(stack);
                    return -1;
                }
                stack = new_stack;
            }
            stack[top++] = cur;
            cur = cur->left;
        }
        if (top == 0) break;
        cur = stack[--top];
        if (fn(cur, arg) != 0) {
            free(stack);
            return -1;
        }
        cur = cur->right;
    }
    free(stack);
    return 0;
}
