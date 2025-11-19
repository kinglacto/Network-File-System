#include "ns_state.h"

#include <assert.h>
#include <inttypes.h>

static bool ns_ptr_array_reserve(void ***data, size_t *cap, size_t needed) {
    if (*cap >= needed) {
        return true;
    }
    size_t new_cap = (*cap == 0) ? 8 : (*cap * 2);
    while (new_cap < needed) {
        new_cap *= 2;
    }
    void **new_items = realloc(*data, new_cap * sizeof(void *));
    if (!new_items) {
        return false;
    }
    *data = new_items;
    *cap = new_cap;
    return true;
}

static bool ns_ptr_array_append(void ***data, size_t *len, size_t *cap, void *value) {
    if (!ns_ptr_array_reserve(data, cap, *len + 1)) {
        return false;
    }
    (*data)[*len] = value;
    (*len)++;
    return true;
}

static char *ns_strdup_checked(const char *src) {
    if (!src) {
        return NULL;
    }
    size_t len = strlen(src);
    char *copy = malloc(len + 1);
    if (!copy) {
        return NULL;
    }
    memcpy(copy, src, len);
    copy[len] = '\0';
    return copy;
}

static void ns_init_file_summary(Nfs__FileSummary *summary) {
    nfs__file_summary__init(summary);
    summary->placements = NULL;
    summary->n_placements = 0;
}

static void ns_summary_clear_placements(Nfs__FileSummary *summary) {
    if (!summary || !summary->placements) {
        if (summary) {
            summary->n_placements = 0;
        }
        return;
    }
    for (size_t i = 0; i < summary->n_placements; ++i) {
        free(summary->placements[i]);
    }
    free(summary->placements);
    summary->placements = NULL;
    summary->n_placements = 0;
}

static void ns_free_file_summary(Nfs__FileSummary *summary) {
    if (!summary) {
        return;
    }
    ns_summary_clear_placements(summary);
}

void ns_state_init(NsState *state) {
    if (!state) {
        return;
    }
    memset(state, 0, sizeof(*state));
    state->next_user_id = 1;
    state->next_file_id = 1;
    state->next_ticket_id = 1;
    ns_ht_init(&state->users_by_name, NS_HASH_KEY_STRING);
    ns_ht_init(&state->users_by_id, NS_HASH_KEY_U64);
    ns_ht_init(&state->files_by_name, NS_HASH_KEY_STRING);
    ns_ht_init(&state->files_by_id, NS_HASH_KEY_U64);
}

static void ns_free_users(NsUserList *list) {
    for (size_t i = 0; i < list->len; ++i) {
        if (!list->items[i]) {
            continue;
        }
        free(list->items[i]->username);
        free(list->items[i]);
    }
    free(list->items);
    list->items = NULL;
    list->len = list->cap = 0;
}

static void ns_free_files(NsFileList *list) {
    for (size_t i = 0; i < list->len; ++i) {
        NsFile *file = list->items[i];
        if (!file) {
            continue;
        }
        free(file->filename);
        free(file->owner_username);
        ns_free_file_summary(&file->summary);
        free(file);
    }
    free(list->items);
    list->items = NULL;
    list->len = list->cap = 0;
}

static void ns_free_acls(NsAccessList *list) {
    for (size_t i = 0; i < list->len; ++i) {
        free(list->items[i]);
    }
    free(list->items);
    list->items = NULL;
    list->len = list->cap = 0;
}

void ns_state_free(NsState *state) {
    if (!state) {
        return;
    }
    ns_free_users(&state->users);
    ns_free_files(&state->files);
    ns_free_acls(&state->acls);
    ns_ht_destroy(&state->users_by_name);
    ns_ht_destroy(&state->users_by_id);
    ns_ht_destroy(&state->files_by_name);
    ns_ht_destroy(&state->files_by_id);
}

NsUser *ns_state_add_user(NsState *state, uint64_t user_id, const char *username) {
    if (!state || !username) {
        return NULL;
    }
    if (ns_ht_get_str(&state->users_by_name, username) || ns_ht_get_u64(&state->users_by_id, user_id)) {
        return NULL;
    }
    NsUser *slot = calloc(1, sizeof(NsUser));
    if (!slot) {
        return NULL;
    }
    slot->user_id = user_id;
    slot->username = ns_strdup_checked(username);
    if (!slot->username) {
        free(slot);
        return NULL;
    }
    if (!ns_ptr_array_append((void ***)&state->users.items, &state->users.len, &state->users.cap, slot)) {
        free(slot->username);
        free(slot);
        return NULL;
    }
    if (!ns_ht_put_str(&state->users_by_name, slot->username, slot)) {
        state->users.len--;
        free(slot->username);
        free(slot);
        return NULL;
    }
    if (!ns_ht_put_u64(&state->users_by_id, slot->user_id, slot)) {
        ns_ht_remove_str(&state->users_by_name, slot->username);
        state->users.len--;
        free(slot->username);
        free(slot);
        return NULL;
    }
    if (user_id >= state->next_user_id) {
        state->next_user_id = user_id + 1;
    }
    return slot;
}

static void ns_populate_summary(NsFile *file) {
    ns_init_file_summary(&file->summary);
    file->summary.file_id = file->file_id;
    file->summary.filename = file->filename;
    file->summary.owner = file->owner_username ? file->owner_username : "";
    file->summary.size_bytes = 0;
    file->summary.word_count = 0;
    file->summary.char_count = 0;
    file->summary.created_unix = 0;
    file->summary.updated_unix = 0;
    file->summary.last_access_unix = 0;
    file->summary.version = 0;
}

NsFile *ns_state_add_file(NsState *state, uint64_t file_id, const char *filename,
                          uint64_t owner_user_id, const char *owner_username) {
    if (!state || !filename) {
        return NULL;
    }
    if (ns_ht_get_str(&state->files_by_name, filename) || ns_ht_get_u64(&state->files_by_id, file_id)) {
        return NULL;
    }
    NsFile *slot = calloc(1, sizeof(NsFile));
    if (!slot) {
        return NULL;
    }
    slot->file_id = file_id;
    slot->filename = ns_strdup_checked(filename);
    slot->owner_user_id = owner_user_id;
    slot->owner_username = owner_username ? ns_strdup_checked(owner_username) : NULL;
    if (!slot->filename || (owner_username && !slot->owner_username)) {
        free(slot->filename);
        free(slot->owner_username);
        free(slot);
        return NULL;
    }
    ns_populate_summary(slot);
    if (!ns_ptr_array_append((void ***)&state->files.items, &state->files.len, &state->files.cap, slot)) {
        free(slot->filename);
        free(slot->owner_username);
        free(slot);
        return NULL;
    }
    if (!ns_ht_put_str(&state->files_by_name, slot->filename, slot)) {
        state->files.len--;
        free(slot->filename);
        free(slot->owner_username);
        free(slot);
        return NULL;
    }
    if (!ns_ht_put_u64(&state->files_by_id, slot->file_id, slot)) {
        ns_ht_remove_str(&state->files_by_name, slot->filename);
        state->files.len--;
        free(slot->filename);
        free(slot->owner_username);
        free(slot);
        return NULL;
    }
    if (file_id >= state->next_file_id) {
        state->next_file_id = file_id + 1;
    }
    return slot;
}

NsAccess *ns_state_set_access(NsState *state, uint64_t file_id, uint64_t user_id, bool can_write) {
    if (!state) {
        return NULL;
    }
    for (size_t i = 0; i < state->acls.len; ++i) {
        NsAccess *entry = state->acls.items[i];
        if (entry->file_id == file_id && entry->user_id == user_id) {
            entry->can_write = can_write;
            return entry;
        }
    }
    NsAccess *slot = calloc(1, sizeof(NsAccess));
    if (!slot) {
        return NULL;
    }
    slot->file_id = file_id;
    slot->user_id = user_id;
    slot->can_write = can_write;
    if (!ns_ptr_array_append((void ***)&state->acls.items, &state->acls.len, &state->acls.cap, slot)) {
        free(slot);
        return NULL;
    }
    return slot;
}

void ns_state_remove_access(NsState *state, uint64_t file_id, uint64_t user_id) {
    if (!state) {
        return;
    }
    size_t write_idx = 0;
    for (size_t i = 0; i < state->acls.len; ++i) {
        NsAccess *entry = state->acls.items[i];
        if (entry->file_id == file_id && entry->user_id == user_id) {
            free(entry);
            continue;
        }
        if (write_idx != i) {
            state->acls.items[write_idx] = state->acls.items[i];
        }
        ++write_idx;
    }
    state->acls.len = write_idx;
}

NsUser *ns_state_get_user_by_name(const NsState *state, const char *username) {
    return state ? ns_ht_get_str(&state->users_by_name, username) : NULL;
}

NsUser *ns_state_get_user_by_id(const NsState *state, uint64_t user_id) {
    return state ? ns_ht_get_u64(&state->users_by_id, user_id) : NULL;
}

NsFile *ns_state_get_file_by_name(const NsState *state, const char *filename) {
    return state ? ns_ht_get_str(&state->files_by_name, filename) : NULL;
}

NsFile *ns_state_get_file_by_id(const NsState *state, uint64_t file_id) {
    return state ? ns_ht_get_u64(&state->files_by_id, file_id) : NULL;
}

void ns_state_clear_acls(NsState *state, uint64_t file_id) {
    if (!state) {
        return;
    }
    size_t write_idx = 0;
    for (size_t i = 0; i < state->acls.len; ++i) {
        NsAccess *entry = state->acls.items[i];
        if (entry->file_id == file_id) {
            free(entry);
            continue;
        }
        if (write_idx != i) {
            state->acls.items[write_idx] = state->acls.items[i];
        }
        ++write_idx;
    }
    state->acls.len = write_idx;
}

bool ns_state_user_can_read(const NsState *state, uint64_t file_id, uint64_t user_id) {
    if (!state) {
        return false;
    }
    NsFile *file = ns_state_get_file_by_id(state, file_id);
    if (file && file->owner_user_id == user_id) {
        return true;
    }
    for (size_t i = 0; i < state->acls.len; ++i) {
        const NsAccess *entry = state->acls.items[i];
        if (entry->file_id == file_id && entry->user_id == user_id) {
            return true;
        }
    }
    return false;
}

bool ns_state_user_can_write(const NsState *state, uint64_t file_id, uint64_t user_id) {
    if (!state) {
        return false;
    }
    NsFile *file = ns_state_get_file_by_id(state, file_id);
    if (file && file->owner_user_id == user_id) {
        return true;
    }
    for (size_t i = 0; i < state->acls.len; ++i) {
        const NsAccess *entry = state->acls.items[i];
        if (entry->file_id == file_id && entry->user_id == user_id && entry->can_write) {
            return true;
        }
    }
    return false;
}

void ns_state_remove_file(NsState *state, uint64_t file_id) {
    if (!state) {
        return;
    }
    size_t idx = SIZE_MAX;
    for (size_t i = 0; i < state->files.len; ++i) {
        NsFile *candidate = state->files.items[i];
        if (candidate && candidate->file_id == file_id) {
            idx = i;
            break;
        }
    }
    if (idx == SIZE_MAX) {
        return;
    }
    NsFile *file = state->files.items[idx];
    ns_ht_remove_str(&state->files_by_name, file->filename);
    ns_ht_remove_u64(&state->files_by_id, file->file_id);
    free(file->filename);
    free(file->owner_username);
    ns_free_file_summary(&file->summary);
    free(file);
    if (idx != state->files.len - 1) {
        state->files.items[idx] = state->files.items[state->files.len - 1];
    }
    state->files.len--;
}

void ns_state_clear_file_primary_server(NsFile *file) {
    if (!file) {
        return;
    }
    ns_summary_clear_placements(&file->summary);
}

void ns_state_set_file_primary_server(NsFile *file, uint64_t server_id) {
    if (!file) {
        return;
    }
    ns_summary_clear_placements(&file->summary);
    if (server_id == 0) {
        return;
    }
    char label[64];
    int written = snprintf(label, sizeof(label), "ss:%" PRIu64, server_id);
    if (written < 0 || (size_t)written >= sizeof(label)) {
        return;
    }
    char *placement = ns_strdup_checked(label);
    if (!placement) {
        return;
    }
    file->summary.placements = calloc(1, sizeof(char *));
    if (!file->summary.placements) {
        free(placement);
        return;
    }
    file->summary.placements[0] = placement;
    file->summary.n_placements = 1;
}

static void ns_copy_summary(NsFile *file, const Nfs__FileSummary *src) {
    if (!src) {
        return;
    }
    ns_free_file_summary(&file->summary);
    ns_init_file_summary(&file->summary);
    file->summary.file_id = file->file_id;
    file->summary.filename = file->filename;
    file->summary.owner = file->owner_username ? file->owner_username : "";
    file->summary.size_bytes = src->size_bytes;
    file->summary.word_count = src->word_count;
    file->summary.char_count = src->char_count;
    file->summary.created_unix = src->created_unix;
    file->summary.updated_unix = src->updated_unix;
    file->summary.last_access_unix = src->last_access_unix;
    file->summary.version = src->version;
    if (src->n_placements > 0 && src->placements) {
        file->summary.placements = calloc(src->n_placements, sizeof(char *));
        if (file->summary.placements) {
            for (size_t i = 0; i < src->n_placements; ++i) {
                file->summary.placements[i] = ns_strdup_checked(src->placements[i]);
            }
            file->summary.n_placements = src->n_placements;
        }
    }
}

static int ns_state_load_users(NsState *state, const Ns__NsPersistentState *proto) {
    for (size_t i = 0; i < proto->n_users; ++i) {
        Ns__PersistentUser *user = proto->users[i];
        if (!user || !user->username) {
            continue;
        }
        if (!ns_state_add_user(state, user->user_id, user->username)) {
            return -1;
        }
    }
    return 0;
}

static int ns_state_load_files(NsState *state, const Ns__NsPersistentState *proto) {
    for (size_t i = 0; i < proto->n_files; ++i) {
        Ns__PersistentFile *file = proto->files[i];
        if (!file || !file->filename) {
            continue;
        }
        const char *owner_name = NULL;
        if (file->summary && file->summary->owner) {
            owner_name = file->summary->owner;
        }
        NsFile *created = ns_state_add_file(state, file->file_id, file->filename,
                                            file->owner_user_id, owner_name);
        if (!created) {
            return -1;
        }
        if (file->summary) {
            ns_copy_summary(created, file->summary);
        }
    }
    return 0;
}

static int ns_state_load_acls(NsState *state, const Ns__NsPersistentState *proto) {
    for (size_t i = 0; i < proto->n_acls; ++i) {
        Ns__PersistentAccess *acl = proto->acls[i];
        if (!acl) {
            continue;
        }
        if (!ns_state_set_access(state, acl->file_id, acl->user_id, acl->can_write)) {
            return -1;
        }
    }
    return 0;
}

int ns_state_from_proto(NsState *state, const Ns__NsPersistentState *proto, NsLogger *logger) {
    if (!state || !proto) {
        return -1;
    }
    state->next_user_id = proto->next_user_id ? proto->next_user_id : state->next_user_id;
    state->next_file_id = proto->next_file_id ? proto->next_file_id : state->next_file_id;
    state->next_ticket_id = proto->next_ticket_id ? proto->next_ticket_id : state->next_ticket_id;
    if (ns_state_load_users(state, proto) != 0) {
        NS_LOG_ERROR(logger, "Failed to restore users from snapshot");
        return -1;
    }
    if (ns_state_load_files(state, proto) != 0) {
        NS_LOG_ERROR(logger, "Failed to restore files from snapshot");
        return -1;
    }
    if (ns_state_load_acls(state, proto) != 0) {
        NS_LOG_ERROR(logger, "Failed to restore ACLs from snapshot");
        return -1;
    }
    return 0;
}

static int ns_export_users(const NsState *state, NsStateProtoWrapper *wrapper) {
    if (state->users.len == 0) {
        return 0;
    }
    wrapper->user_storage = calloc(state->users.len, sizeof(Ns__PersistentUser));
    wrapper->user_ptrs = calloc(state->users.len, sizeof(Ns__PersistentUser *));
    if (!wrapper->user_storage || !wrapper->user_ptrs) {
        return -1;
    }
    for (size_t i = 0; i < state->users.len; ++i) {
        Ns__PersistentUser *user = &wrapper->user_storage[i];
        ns__persistent_user__init(user);
        NsUser *src = state->users.items[i];
        user->user_id = src->user_id;
        user->username = src->username;
        wrapper->user_ptrs[i] = user;
    }
    wrapper->proto.n_users = state->users.len;
    wrapper->proto.users = wrapper->user_ptrs;
    return 0;
}

static int ns_export_files(const NsState *state, NsStateProtoWrapper *wrapper) {
    if (state->files.len == 0) {
        return 0;
    }
    wrapper->file_storage = calloc(state->files.len, sizeof(Ns__PersistentFile));
    wrapper->file_ptrs = calloc(state->files.len, sizeof(Ns__PersistentFile *));
    if (!wrapper->file_storage || !wrapper->file_ptrs) {
        return -1;
    }
    for (size_t i = 0; i < state->files.len; ++i) {
        Ns__PersistentFile *file = &wrapper->file_storage[i];
        ns__persistent_file__init(file);
        const NsFile *src = state->files.items[i];
        file->file_id = src->file_id;
        file->filename = src->filename;
        file->owner_user_id = src->owner_user_id;
        if (src->summary.filename) {
            file->summary = malloc(sizeof(Nfs__FileSummary));
            if (!file->summary) {
                return -1;
            }
            nfs__file_summary__init(file->summary);
            file->summary->file_id = src->summary.file_id;
            file->summary->filename = src->filename;
            file->summary->owner = src->owner_username ? src->owner_username : "";
            file->summary->size_bytes = src->summary.size_bytes;
            file->summary->word_count = src->summary.word_count;
            file->summary->char_count = src->summary.char_count;
            file->summary->created_unix = src->summary.created_unix;
            file->summary->updated_unix = src->summary.updated_unix;
            file->summary->last_access_unix = src->summary.last_access_unix;
            file->summary->version = src->summary.version;
            if (src->summary.n_placements > 0 && src->summary.placements) {
                file->summary->placements = calloc(src->summary.n_placements, sizeof(char *));
                if (!file->summary->placements) {
                    return -1;
                }
                for (size_t j = 0; j < src->summary.n_placements; ++j) {
                    file->summary->placements[j] = src->summary.placements[j];
                }
                file->summary->n_placements = src->summary.n_placements;
            }
        }
        wrapper->file_ptrs[i] = file;
    }
    wrapper->proto.n_files = state->files.len;
    wrapper->proto.files = wrapper->file_ptrs;
    return 0;
}

static int ns_export_acls(const NsState *state, NsStateProtoWrapper *wrapper) {
    if (state->acls.len == 0) {
        return 0;
    }
    wrapper->acl_storage = calloc(state->acls.len, sizeof(Ns__PersistentAccess));
    wrapper->acl_ptrs = calloc(state->acls.len, sizeof(Ns__PersistentAccess *));
    if (!wrapper->acl_storage || !wrapper->acl_ptrs) {
        return -1;
    }
    for (size_t i = 0; i < state->acls.len; ++i) {
        Ns__PersistentAccess *acl = &wrapper->acl_storage[i];
        ns__persistent_access__init(acl);
        NsAccess *src = state->acls.items[i];
        acl->file_id = src->file_id;
        acl->user_id = src->user_id;
        acl->can_write = src->can_write;
        wrapper->acl_ptrs[i] = acl;
    }
    wrapper->proto.n_acls = state->acls.len;
    wrapper->proto.acls = wrapper->acl_ptrs;
    return 0;
}

int ns_state_proto_build(const NsState *state, NsStateProtoWrapper *wrapper, NsLogger *logger) {
    if (!state || !wrapper) {
        return -1;
    }
    memset(wrapper, 0, sizeof(*wrapper));
    ns__ns_persistent_state__init(&wrapper->proto);
    wrapper->proto.next_user_id = state->next_user_id;
    wrapper->proto.next_file_id = state->next_file_id;
    wrapper->proto.next_ticket_id = state->next_ticket_id;
    if (ns_export_users(state, wrapper) != 0 ||
        ns_export_files(state, wrapper) != 0 ||
        ns_export_acls(state, wrapper) != 0) {
        NS_LOG_ERROR(logger, "Failed to export state");
        ns_state_proto_free(wrapper);
        return -1;
    }
    return 0;
}

void ns_state_proto_free(NsStateProtoWrapper *wrapper) {
    if (!wrapper) {
        return;
    }
    free(wrapper->user_ptrs);
    free(wrapper->user_storage);
    wrapper->user_ptrs = NULL;
    wrapper->user_storage = NULL;

    if (wrapper->file_storage) {
        for (size_t i = 0; i < wrapper->proto.n_files; ++i) {
            Ns__PersistentFile *file = &wrapper->file_storage[i];
            if (file->summary) {
                free(file->summary->placements);
                free(file->summary);
            }
        }
    }
    free(wrapper->file_ptrs);
    free(wrapper->file_storage);
    wrapper->file_ptrs = NULL;
    wrapper->file_storage = NULL;

    free(wrapper->acl_ptrs);
    free(wrapper->acl_storage);
    wrapper->acl_ptrs = NULL;
    wrapper->acl_storage = NULL;

    wrapper->proto.n_users = 0;
    wrapper->proto.n_files = 0;
    wrapper->proto.n_acls = 0;
    wrapper->proto.users = NULL;
    wrapper->proto.files = NULL;
    wrapper->proto.acls = NULL;
}
