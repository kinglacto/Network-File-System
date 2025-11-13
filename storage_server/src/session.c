#include "ss/session.h"

#include "ss/util.h"

static bool corr_equals(const ss_corr_id_t *a, const uint8_t b[SS_CORRID_LEN]) {
    return memcmp(a->bytes, b, SS_CORRID_LEN) == 0;
}

static void corr_copy(ss_corr_id_t *dst, const uint8_t src[SS_CORRID_LEN]) {
    memcpy(dst->bytes, src, SS_CORRID_LEN);
}

static void free_session_words(ss_write_session_t *session) {
    if (!session) return;
    for (size_t i = 0; i < session->word_count; ++i) {
        free(session->words[i]);
    }
    free(session->words);
}

int ss_session_manager_init(ss_session_manager_t *mgr) {
    if (!mgr) return -1;
    memset(mgr, 0, sizeof(*mgr));
    if (pthread_mutex_init(&mgr->lock, NULL) != 0) {
        return -1;
    }
    return 0;
}

void ss_session_manager_destroy(ss_session_manager_t *mgr) {
    if (!mgr) return;
    ss_lock_node_t *lock = mgr->locks;
    while (lock) {
        ss_lock_node_t *next = lock->next;
        free(lock);
        lock = next;
    }
    ss_session_node_t *node = mgr->sessions;
    while (node) {
        ss_session_node_t *next = node->next;
        free_session_words(&node->session);
        free(node);
        node = next;
    }
    pthread_mutex_destroy(&mgr->lock);
}

int ss_session_lock_sentence(ss_session_manager_t *mgr, uint64_t file_id, uint64_t sentence_id,
                             int fd, const uint8_t corr_id[SS_CORRID_LEN]) {
    if (!mgr) return -1;
    pthread_mutex_lock(&mgr->lock);
    ss_lock_node_t *cur = mgr->locks;
    while (cur) {
        if (cur->lock.file_id == file_id && cur->lock.sentence_id == sentence_id) {
            pthread_mutex_unlock(&mgr->lock);
            return -1;
        }
        cur = cur->next;
    }
    ss_lock_node_t *node = calloc(1, sizeof(*node));
    if (!node) {
        pthread_mutex_unlock(&mgr->lock);
        return -1;
    }
    node->lock.file_id = file_id;
    node->lock.sentence_id = sentence_id;
    node->lock.fd = fd;
    corr_copy(&node->lock.corr, corr_id);
    node->next = mgr->locks;
    mgr->locks = node;
    pthread_mutex_unlock(&mgr->lock);
    return 0;
}

void ss_session_unlock_sentence(ss_session_manager_t *mgr, uint64_t file_id, uint64_t sentence_id, int fd) {
    if (!mgr) return;
    pthread_mutex_lock(&mgr->lock);
    ss_lock_node_t *prev = NULL;
    ss_lock_node_t *cur = mgr->locks;
    while (cur) {
        if (cur->lock.file_id == file_id && cur->lock.sentence_id == sentence_id && cur->lock.fd == fd) {
            if (prev) {
                prev->next = cur->next;
            } else {
                mgr->locks = cur->next;
            }
            free(cur);
            break;
        }
        prev = cur;
        cur = cur->next;
    }
    pthread_mutex_unlock(&mgr->lock);
}

static char **split_words(const char *text, size_t *count_out, size_t *cap_out) {
    size_t capacity = 8;
    size_t count = 0;
    char **words = calloc(capacity, sizeof(char *));
    if (!words) return NULL;
    size_t len = strlen(text);
    size_t i = 0;
    while (i < len) {
        while (i < len && text[i] == ' ') i++;
        if (i >= len) break;
        size_t start = i;
        while (i < len && text[i] != ' ') i++;
        size_t word_len = i - start;
        if (word_len == 0) continue;
        if (count >= capacity) {
            capacity *= 2;
            char **tmp = realloc(words, capacity * sizeof(char *));
            if (!tmp) {
                for (size_t j = 0; j < count; ++j) free(words[j]);
                free(words);
                return NULL;
            }
            words = tmp;
        }
        char *w = strndup(text + start, word_len);
        if (!w) {
            for (size_t j = 0; j < count; ++j) free(words[j]);
            free(words);
            return NULL;
        }
        words[count++] = w;
    }
    *count_out = count;
    *cap_out = capacity;
    return words;
}

ss_write_session_t *ss_session_begin(ss_session_manager_t *mgr, uint64_t file_id, uint64_t sentence_id,
                                     uint64_t user_id, uint64_t expected_version, int fd,
                                     const uint8_t corr_id[SS_CORRID_LEN], ss_ptree_node_t *anchor,
                                     const char *sentence_text) {
    if (!mgr || !sentence_text) return NULL;
    pthread_mutex_lock(&mgr->lock);
    for (ss_session_node_t *node = mgr->sessions; node; node = node->next) {
        if (node->session.fd == fd && corr_equals(&node->session.corr, corr_id)) {
            pthread_mutex_unlock(&mgr->lock);
            return NULL;
        }
    }
    ss_session_node_t *new_node = calloc(1, sizeof(*new_node));
    if (!new_node) {
        pthread_mutex_unlock(&mgr->lock);
        return NULL;
    }
    ss_write_session_t *session = &new_node->session;
    session->file_id = file_id;
    session->sentence_id = sentence_id;
    session->user_id = user_id;
    session->expected_version = expected_version;
    session->fd = fd;
    session->anchor_node = anchor;
    session->anchor_node_id = anchor ? anchor->node_id : 0;
    corr_copy(&session->corr, corr_id);
    session->words = split_words(sentence_text, &session->word_count, &session->word_capacity);
    if (!session->words && strlen(sentence_text) > 0) {
        free(new_node);
        pthread_mutex_unlock(&mgr->lock);
        return NULL;
    }
    if (!session->words) {
        session->word_capacity = 0;
        session->word_count = 0;
    }
    new_node->next = mgr->sessions;
    mgr->sessions = new_node;
    pthread_mutex_unlock(&mgr->lock);
    return session;
}

ss_write_session_t *ss_session_get(ss_session_manager_t *mgr, int fd, const uint8_t corr_id[SS_CORRID_LEN]) {
    if (!mgr) return NULL;
    pthread_mutex_lock(&mgr->lock);
    for (ss_session_node_t *node = mgr->sessions; node; node = node->next) {
        if (node->session.fd == fd && corr_equals(&node->session.corr, corr_id)) {
            ss_write_session_t *session = &node->session;
            pthread_mutex_unlock(&mgr->lock);
            return session;
        }
    }
    pthread_mutex_unlock(&mgr->lock);
    return NULL;
}

static int ensure_words_capacity(ss_write_session_t *session, size_t needed_extra) {
    if (session->word_count + needed_extra <= session->word_capacity) {
        return 0;
    }

    size_t new_cap = session->word_capacity ? session->word_capacity : 8;
    size_t needed = session->word_count + needed_extra;
    while (new_cap < needed) {
        new_cap *= 2;
    }

    char **tmp = realloc(session->words, new_cap * sizeof(char *));
    if (!tmp) {
        return -1;
    }

    session->words = tmp;
    session->word_capacity = new_cap;
    return 0;
}

/*
 * ss_session_apply:
 *
 * Insert `content` into the sentence at the given word_index.
 *
 * Semantics:
 *   - word_index is 1-based.
 *   - Valid range: 1 .. word_count + 1
 *   - For 1 <= word_index <= word_count:
 *        insert BEFORE the current word at that index.
 *   - For word_index == word_count + 1:
 *        insert at the end (after the last word).
 *
 * Example:
 *   words = ["I","dont","like","PNS"], word_count = 4
 *
 *   word_index = 1, content="Im"
 *     => ["Im","I","dont","like","PNS"]
 *
 *   word_index = 3, content="T-T"
 *     => ["I","dont","T-T","like","PNS"]
 *
 *   word_index = 5 (word_count + 1), content="!"
 *     => ["I","dont","like","PNS","!"]
 */
int ss_session_apply(ss_write_session_t *session, uint32_t word_index, const char *content) {
    if (!session || !content) {
        return -1;
    }

    // Treat empty or whitespace-only content as a no-op.
    const char *p = content;
    while (*p == ' ') {
        ++p;
    }
    if (*p == '\0') {
        return 0;
    }

    // word_index is 1-based; valid range is [1, word_count + 1]
    if (word_index == 0 || word_index > session->word_count + 1) {
        return -1;
    }

    size_t add_count = 0, add_cap = 0;
    char **to_add = split_words(content, &add_count, &add_cap);
    if (!to_add) {
        // split_words only returns NULL on allocation failure
        return -1;
    }
    if (add_count == 0) {
        // content was only spaces, etc. Treat as no-op.
        free(to_add);
        return 0;
    }

    if (ensure_words_capacity(session, add_count) != 0) {
        for (size_t i = 0; i < add_count; ++i) {
            free(to_add[i]);
        }
        free(to_add);
        return -1;
    }

    // 1-based index k means "insert at position k", i.e. before word k.
    // Our array is 0-based, so:
    //   insert_pos = k - 1
    //
    // If k == word_count + 1, insert_pos == word_count => append at end.
    size_t insert_pos = (size_t)(word_index - 1);

    size_t tail_count = session->word_count - insert_pos;
    if (tail_count > 0) {
        memmove(&session->words[insert_pos + add_count],
                &session->words[insert_pos],
                tail_count * sizeof(char *));
    }

    for (size_t i = 0; i < add_count; ++i) {
        session->words[insert_pos + i] = to_add[i];
    }

    session->word_count += add_count;
    free(to_add);
    return 0;
}



int ss_session_materialize(ss_write_session_t *session, char **out_sentence) {
    if (!session || !out_sentence) return -1;
    size_t total = 0;
    for (size_t i = 0; i < session->word_count; ++i) {
        total += strlen(session->words[i]);
    }
    if (session->word_count > 0) {
        total += session->word_count - 1;
    }
    char *buf = calloc(1, total + 1);
    if (!buf) return -1;
    size_t pos = 0;
    for (size_t i = 0; i < session->word_count; ++i) {
        size_t len = strlen(session->words[i]);
        memcpy(buf + pos, session->words[i], len);
        pos += len;
        if (i + 1 < session->word_count) {
            buf[pos++] = ' ';
        }
    }
    buf[pos] = '\0';
    *out_sentence = buf;
    return 0;
}

void ss_session_end(ss_session_manager_t *mgr, int fd, const uint8_t corr_id[SS_CORRID_LEN]) {
    if (!mgr) return;
    pthread_mutex_lock(&mgr->lock);
    ss_session_node_t *prev = NULL;
    ss_session_node_t *node = mgr->sessions;
    while (node) {
        if (node->session.fd == fd && corr_equals(&node->session.corr, corr_id)) {
            if (prev) {
                prev->next = node->next;
            } else {
                mgr->sessions = node->next;
            }
            free_session_words(&node->session);
            free(node);
            break;
        }
        prev = node;
        node = node->next;
    }
    pthread_mutex_unlock(&mgr->lock);
}

bool ss_session_has_locks(ss_session_manager_t *mgr, uint64_t file_id) {
    if (!mgr) return false;
    bool found = false;
    pthread_mutex_lock(&mgr->lock);
    for (ss_lock_node_t *node = mgr->locks; node; node = node->next) {
        if (node->lock.file_id == file_id) {
            found = true;
            break;
        }
    }
    pthread_mutex_unlock(&mgr->lock);
    return found;
}

bool ss_session_has_sessions(ss_session_manager_t *mgr, uint64_t file_id) {
    if (!mgr) return false;
    bool found = false;
    pthread_mutex_lock(&mgr->lock);
    for (ss_session_node_t *node = mgr->sessions; node; node = node->next) {
        if (node->session.file_id == file_id) {
            found = true;
            break;
        }
    }
    pthread_mutex_unlock(&mgr->lock);
    return found;
}
