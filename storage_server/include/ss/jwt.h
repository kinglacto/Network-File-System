#ifndef SS_JWT_H
#define SS_JWT_H

#include "common.h"
#include <openssl/evp.h>

#define SS_JWT_OP_READ      "READ"
#define SS_JWT_OP_WRITE     "WRITE"
#define SS_JWT_OP_STREAM    "STREAM"
#define SS_JWT_OP_UNDO      "UNDO"
#define SS_JWT_OP_CHECKPOINT_CREATE "CHECKPOINT_CREATE"
#define SS_JWT_OP_CHECKPOINT_VIEW   "CHECKPOINT_VIEW"
#define SS_JWT_OP_CHECKPOINT_REVERT "CHECKPOINT_REVERT"
#define SS_JWT_OP_CHECKPOINT_LIST   "CHECKPOINT_LIST"
#define SS_JWT_OP_SYNC      "SYNC"

typedef struct {
    uint64_t user_id;
    uint64_t file_id;
    char audience[128];
    char operation[32];
    int64_t expires_unix;
} ss_jwt_claims_t;

typedef struct {
    EVP_PKEY *public_key;
} ss_jwt_validator_t;

int ss_jwt_validator_init(ss_jwt_validator_t *validator, const char *public_key_path);
void ss_jwt_validator_destroy(ss_jwt_validator_t *validator);
int ss_jwt_validate(ss_jwt_validator_t *validator, const char *jwt, ss_jwt_claims_t *claims);

#endif
