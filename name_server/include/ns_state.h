#ifndef NS_STATE_H
#define NS_STATE_H

#include "ns_common.h"
#include "ns_hashmap.h"
#include "ns_logger.h"
#include "nfs.pb-c.h"
#include "ns_state.pb-c.h"

typedef struct {
    uint64_t user_id;
    char *username;
} NsUser;

typedef struct {
    uint64_t file_id;
    char *filename;
    uint64_t owner_user_id;
    char *owner_username;
    uint64_t primary_server_id;
    uint64_t replica_count;
    uint64_t *replica_server_ids;
    Nfs__FileSummary summary;
} NsFile;

typedef struct {
    uint64_t file_id;
    uint64_t user_id;
    bool can_write;
} NsAccess;

typedef struct {
    uint64_t server_id;
    char *ss_client_addr;
    uint32_t ss_client_port;
    char *ss_control_addr;
    uint32_t ss_control_port;
} NsServer;

typedef struct {
    NsUser *items;
    size_t len;
    size_t cap;
} NsUserList;

typedef struct {
    NsFile *items;
    size_t len;
    size_t cap;
} NsFileList;

typedef struct {
    NsAccess *items;
    size_t len;
    size_t cap;
} NsAccessList;

typedef struct {
    NsServer *items;
    size_t len;
    size_t cap;
} NsServerList;

typedef struct NsState {
    uint64_t next_user_id;
    uint64_t next_file_id;
    uint64_t next_ticket_id;
    uint64_t next_server_id;
    NsUserList users;
    NsFileList files;
    NsAccessList acls;
    NsServerList servers;
    NsHashTable users_by_name;
    NsHashTable users_by_id;
    NsHashTable files_by_name;
    NsHashTable files_by_id;
    NsHashTable servers_by_id;
} NsState;

void ns_state_init(NsState *state);
void ns_state_free(NsState *state);
NsUser *ns_state_add_user(NsState *state, uint64_t user_id, const char *username);
NsFile *ns_state_add_file(NsState *state, uint64_t file_id, const char *filename,
                          uint64_t owner_user_id, const char *owner_username,
                          uint64_t primary_server_id);
NsAccess *ns_state_set_access(NsState *state, uint64_t file_id, uint64_t user_id, bool can_write);
void ns_state_remove_access(NsState *state, uint64_t file_id, uint64_t user_id);
NsServer *ns_state_add_server(NsState *state, uint64_t server_id, const char *client_addr,
                              uint32_t client_port, const char *control_addr, uint32_t control_port);
NsUser *ns_state_get_user_by_name(const NsState *state, const char *username);
NsUser *ns_state_get_user_by_id(const NsState *state, uint64_t user_id);
NsFile *ns_state_get_file_by_name(const NsState *state, const char *filename);
NsFile *ns_state_get_file_by_id(const NsState *state, uint64_t file_id);
NsServer *ns_state_get_server_by_id(const NsState *state, uint64_t server_id);
void ns_state_clear_acls(NsState *state, uint64_t file_id);
bool ns_state_user_can_read(const NsState *state, uint64_t file_id, uint64_t user_id);
bool ns_state_user_can_write(const NsState *state, uint64_t file_id, uint64_t user_id);
void ns_state_remove_file(NsState *state, uint64_t file_id);

typedef struct NsStateProtoWrapper {
    Ns__NsPersistentState proto;
    Ns__PersistentUser *user_storage;
    Ns__PersistentUser **user_ptrs;
    Ns__PersistentFile *file_storage;
    Ns__PersistentFile **file_ptrs;
    Ns__PersistentAccess *acl_storage;
    Ns__PersistentAccess **acl_ptrs;
    Ns__PersistentServer *srv_storage;
    Ns__PersistentServer **srv_ptrs;
} NsStateProtoWrapper;

int ns_state_from_proto(NsState *state, const Ns__NsPersistentState *proto, NsLogger *logger);
int ns_state_proto_build(const NsState *state, NsStateProtoWrapper *wrapper, NsLogger *logger);
void ns_state_proto_free(NsStateProtoWrapper *wrapper);

#endif /* NS_STATE_H */
