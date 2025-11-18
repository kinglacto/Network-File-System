#include "ns_state.h"

#include <assert.h>

static void *ns_list_emplace(void **data, size_t *len, size_t *cap, size_t elem_size) {
    if (*len == *cap) {
        size_t new_cap = (*cap == 0) ? 8 : (*cap * 2);
        void *new_data = realloc(*data, new_cap * elem_size);
        if (!new_data) {
            return NULL;
        }
        *data = new_data;
        *cap = new_cap;
    }
    void *slot = (char *)(*data) + (*len * elem_size);
    memset(slot, 0, elem_size);
    (*len)++;
    return slot;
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

static void ns_free_file_summary(Nfs__FileSummary *summary) {
    if (!summary) {
        return;
    }
    if (summary->placements) {
        for (size_t i = 0; i < summary->n_placements; ++i) {
            free(summary->placements[i]);
        }
        free(summary->placements);
        summary->placements = NULL;
        summary->n_placements = 0;
    }
}

void ns_state_init(NsState *state) {
    if (!state) {
        return;
    }
    memset(state, 0, sizeof(*state));
    state->next_user_id = 1;
    state->next_file_id = 1;
    state->next_ticket_id = 1;
    state->next_server_id = 1;
    ns_ht_init(&state->users_by_name, NS_HASH_KEY_STRING);
    ns_ht_init(&state->users_by_id, NS_HASH_KEY_U64);
    ns_ht_init(&state->files_by_name, NS_HASH_KEY_STRING);
    ns_ht_init(&state->files_by_id, NS_HASH_KEY_U64);
    ns_ht_init(&state->servers_by_id, NS_HASH_KEY_U64);
}

static void ns_free_users(NsUserList *list) {
    for (size_t i = 0; i < list->len; ++i) {
        free(list->items[i].username);
    }
    free(list->items);
    list->items = NULL;
    list->len = list->cap = 0;
}

static void ns_free_files(NsFileList *list) {
    for (size_t i = 0; i < list->len; ++i) {
        NsFile *file = &list->items[i];
        free(file->filename);
        free(file->owner_username);
        free(file->replica_server_ids);
        ns_free_file_summary(&file->summary);
    }
    free(list->items);
    list->items = NULL;
    list->len = list->cap = 0;
}

static void ns_free_acls(NsAccessList *list) {
    free(list->items);
    list->items = NULL;
    list->len = list->cap = 0;
}

static void ns_free_servers(NsServerList *list) {
    for (size_t i = 0; i < list->len; ++i) {
        free(list->items[i].ss_client_addr);
        free(list->items[i].ss_control_addr);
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
    ns_free_servers(&state->servers);
    ns_ht_destroy(&state->users_by_name);
    ns_ht_destroy(&state->users_by_id);
    ns_ht_destroy(&state->files_by_name);
    ns_ht_destroy(&state->files_by_id);
    ns_ht_destroy(&state->servers_by_id);
}

NsUser *ns_state_add_user(NsState *state, uint64_t user_id, const char *username) {
    if (!state || !username) {
        return NULL;
    }
    if (ns_ht_get_str(&state->users_by_name, username) || ns_ht_get_u64(&state->users_by_id, user_id)) {
        return NULL;
    }
    NsUser *slot = ns_list_emplace((void **)&state->users.items, &state->users.len, &state->users.cap, sizeof(NsUser));
    if (!slot) {
        return NULL;
    }
    slot->user_id = user_id;
    slot->username = ns_strdup_checked(username);
    if (!slot->username) {
        state->users.len--;
        return NULL;
    }
    if (!ns_ht_put_str(&state->users_by_name, slot->username, slot)) {
        free(slot->username);
        state->users.len--;
        return NULL;
    }
    if (!ns_ht_put_u64(&state->users_by_id, slot->user_id, slot)) {
        ns_ht_remove_str(&state->users_by_name, slot->username);
        free(slot->username);
        state->users.len--;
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
                          uint64_t owner_user_id, const char *owner_username,
                          uint64_t primary_server_id) {
    if (!state || !filename) {
        return NULL;
    }
    if (ns_ht_get_str(&state->files_by_name, filename) || ns_ht_get_u64(&state->files_by_id, file_id)) {
        return NULL;
    }
    NsFile *slot = ns_list_emplace((void **)&state->files.items, &state->files.len, &state->files.cap, sizeof(NsFile));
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
        state->files.len--;
        return NULL;
    }
    slot->primary_server_id = primary_server_id;
    slot->replica_count = 0;
    slot->replica_server_ids = NULL;
    ns_populate_summary(slot);
    if (!ns_ht_put_str(&state->files_by_name, slot->filename, slot)) {
        free(slot->filename);
        free(slot->owner_username);
        state->files.len--;
        return NULL;
    }
    if (!ns_ht_put_u64(&state->files_by_id, slot->file_id, slot)) {
        ns_ht_remove_str(&state->files_by_name, slot->filename);
        free(slot->filename);
        free(slot->owner_username);
        state->files.len--;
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
        NsAccess *entry = &state->acls.items[i];
        if (entry->file_id == file_id && entry->user_id == user_id) {
            entry->can_write = can_write;
            return entry;
        }
    }
    NsAccess *slot = ns_list_emplace((void **)&state->acls.items, &state->acls.len, &state->acls.cap, sizeof(NsAccess));
    if (!slot) {
        return NULL;
    }
    slot->file_id = file_id;
    slot->user_id = user_id;
    slot->can_write = can_write;
    return slot;
}

void ns_state_remove_access(NsState *state, uint64_t file_id, uint64_t user_id) {
    if (!state) {
        return;
    }
    size_t write_idx = 0;
    for (size_t i = 0; i < state->acls.len; ++i) {
        NsAccess *entry = &state->acls.items[i];
        if (entry->file_id == file_id && entry->user_id == user_id) {
            continue;
        }
        if (write_idx != i) {
            state->acls.items[write_idx] = state->acls.items[i];
        }
        ++write_idx;
    }
    state->acls.len = write_idx;
}

NsServer *ns_state_add_server(NsState *state, uint64_t server_id, const char *client_addr,
                              uint32_t client_port, const char *control_addr, uint32_t control_port) {
    if (!state || !client_addr || !control_addr) {
        return NULL;
    }
    if (ns_ht_get_u64(&state->servers_by_id, server_id)) {
        return NULL;
    }
    NsServer *slot = ns_list_emplace((void **)&state->servers.items, &state->servers.len, &state->servers.cap, sizeof(NsServer));
    if (!slot) {
        return NULL;
    }
    slot->server_id = server_id;
    slot->ss_client_port = client_port;
    slot->ss_control_port = control_port;
    slot->ss_client_addr = ns_strdup_checked(client_addr);
    slot->ss_control_addr = ns_strdup_checked(control_addr);
    if (!slot->ss_client_addr || !slot->ss_control_addr) {
        free(slot->ss_client_addr);
        free(slot->ss_control_addr);
        state->servers.len--;
        return NULL;
    }
    if (!ns_ht_put_u64(&state->servers_by_id, slot->server_id, slot)) {
        free(slot->ss_client_addr);
        free(slot->ss_control_addr);
        state->servers.len--;
        return NULL;
    }
    if (server_id >= state->next_server_id) {
        state->next_server_id = server_id + 1;
    }
    return slot;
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

NsServer *ns_state_get_server_by_id(const NsState *state, uint64_t server_id) {
    return state ? ns_ht_get_u64(&state->servers_by_id, server_id) : NULL;
}

void ns_state_clear_acls(NsState *state, uint64_t file_id) {
    if (!state) {
        return;
    }
    size_t write_idx = 0;
    for (size_t i = 0; i < state->acls.len; ++i) {
        NsAccess *entry = &state->acls.items[i];
        if (entry->file_id == file_id) {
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
        const NsAccess *entry = &state->acls.items[i];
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
        const NsAccess *entry = &state->acls.items[i];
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
        if (state->files.items[i].file_id == file_id) {
            idx = i;
            break;
        }
    }
    if (idx == SIZE_MAX) {
        return;
    }
    NsFile *file = &state->files.items[idx];
    ns_ht_remove_str(&state->files_by_name, file->filename);
    ns_ht_remove_u64(&state->files_by_id, file->file_id);
    free(file->filename);
    free(file->owner_username);
    free(file->replica_server_ids);
    ns_free_file_summary(&file->summary);
    if (idx != state->files.len - 1) {
        state->files.items[idx] = state->files.items[state->files.len - 1];
        NsFile *moved = &state->files.items[idx];
        ns_ht_remove_str(&state->files_by_name, moved->filename);
        ns_ht_remove_u64(&state->files_by_id, moved->file_id);
        ns_ht_put_str(&state->files_by_name, moved->filename, moved);
        ns_ht_put_u64(&state->files_by_id, moved->file_id, moved);
    }
    state->files.len--;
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
                                            file->owner_user_id, owner_name,
                                            file->primary_server_id);
        if (!created) {
            return -1;
        }
        if (file->n_replica_server_ids > 0 && file->replica_server_ids) {
            created->replica_server_ids = calloc(file->n_replica_server_ids, sizeof(uint64_t));
            if (!created->replica_server_ids) {
                return -1;
            }
            memcpy(created->replica_server_ids, file->replica_server_ids,
                   file->n_replica_server_ids * sizeof(uint64_t));
            created->replica_count = file->n_replica_server_ids;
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

static int ns_state_load_servers(NsState *state, const Ns__NsPersistentState *proto) {
    for (size_t i = 0; i < proto->n_servers; ++i) {
        Ns__PersistentServer *srv = proto->servers[i];
        if (!srv || !srv->ss_client_addr || !srv->ss_control_addr) {
            continue;
        }
        if (!ns_state_add_server(state, srv->server_id, srv->ss_client_addr,
                                 srv->ss_client_port, srv->ss_control_addr,
                                 srv->ss_control_port)) {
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
    state->next_server_id = proto->next_server_id ? proto->next_server_id : state->next_server_id;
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
    if (ns_state_load_servers(state, proto) != 0) {
        NS_LOG_ERROR(logger, "Failed to restore servers from snapshot");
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
        user->user_id = state->users.items[i].user_id;
        user->username = state->users.items[i].username;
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
        const NsFile *src = &state->files.items[i];
        file->file_id = src->file_id;
        file->filename = src->filename;
        file->owner_user_id = src->owner_user_id;
        file->primary_server_id = src->primary_server_id;
        if (src->replica_count > 0 && src->replica_server_ids) {
            file->n_replica_server_ids = src->replica_count;
            file->replica_server_ids = calloc(src->replica_count, sizeof(uint64_t));
            if (!file->replica_server_ids) {
                return -1;
            }
            memcpy(file->replica_server_ids, src->replica_server_ids,
                   src->replica_count * sizeof(uint64_t));
        }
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
        acl->file_id = state->acls.items[i].file_id;
        acl->user_id = state->acls.items[i].user_id;
        acl->can_write = state->acls.items[i].can_write;
        wrapper->acl_ptrs[i] = acl;
    }
    wrapper->proto.n_acls = state->acls.len;
    wrapper->proto.acls = wrapper->acl_ptrs;
    return 0;
}

static int ns_export_servers(const NsState *state, NsStateProtoWrapper *wrapper) {
    if (state->servers.len == 0) {
        return 0;
    }
    wrapper->srv_storage = calloc(state->servers.len, sizeof(Ns__PersistentServer));
    wrapper->srv_ptrs = calloc(state->servers.len, sizeof(Ns__PersistentServer *));
    if (!wrapper->srv_storage || !wrapper->srv_ptrs) {
        return -1;
    }
    for (size_t i = 0; i < state->servers.len; ++i) {
        Ns__PersistentServer *srv = &wrapper->srv_storage[i];
        ns__persistent_server__init(srv);
        srv->server_id = state->servers.items[i].server_id;
        srv->ss_client_addr = state->servers.items[i].ss_client_addr;
        srv->ss_client_port = state->servers.items[i].ss_client_port;
        srv->ss_control_addr = state->servers.items[i].ss_control_addr;
        srv->ss_control_port = state->servers.items[i].ss_control_port;
        wrapper->srv_ptrs[i] = srv;
    }
    wrapper->proto.n_servers = state->servers.len;
    wrapper->proto.servers = wrapper->srv_ptrs;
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
    wrapper->proto.next_server_id = state->next_server_id;
    if (ns_export_users(state, wrapper) != 0 ||
        ns_export_files(state, wrapper) != 0 ||
        ns_export_acls(state, wrapper) != 0 ||
        ns_export_servers(state, wrapper) != 0) {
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
            free(file->replica_server_ids);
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

    free(wrapper->srv_ptrs);
    free(wrapper->srv_storage);
    wrapper->srv_ptrs = NULL;
    wrapper->srv_storage = NULL;
    wrapper->proto.n_users = 0;
    wrapper->proto.n_files = 0;
    wrapper->proto.n_acls = 0;
    wrapper->proto.n_servers = 0;
    wrapper->proto.users = NULL;
    wrapper->proto.files = NULL;
    wrapper->proto.acls = NULL;
    wrapper->proto.servers = NULL;
}
