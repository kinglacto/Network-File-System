#include "errors.h"

#include "protocol.h"

#include <stdio.h>

typedef struct {
    uint32_t code;
    const char *name;
    const char *description;
} ErrorCodeEntry;

static const ErrorCodeEntry kErrorTable[] = {
    {ERR_OK, "OK", "Success"},
    {ERR_BAD_REQUEST, "BAD_REQUEST", "Malformed or missing fields"},
    {ERR_VERSION_UNSUPPORTED, "VERSION_UNSUPPORTED", "Protocol or ticket version mismatch"},
    {ERR_UNAUTHORIZED, "UNAUTHORIZED", "Client not logged in or ticket invalid"},
    {ERR_SESSION_EXPIRED, "SESSION_EXPIRED", "Session or ticket expired"},
    {ERR_FORBIDDEN, "FORBIDDEN", "Operation not permitted"},
    {ERR_ALREADY_LOGGED_IN, "ALREADY_LOGGED_IN", "Duplicate login on the same connection"},
    {ERR_NOT_FOUND, "NOT_FOUND", "User, file or server not found"},
    {ERR_NAME_EXISTS, "NAME_EXISTS", "Duplicate filename or username"},
    {ERR_FILE_LOCKED, "FILE_LOCKED", "Sentence or file locked by another writer"},
    {ERR_CONFLICT, "CONFLICT", "State conflict / optimistic write collision"},
    {ERR_SS_UNAVAILABLE, "SS_UNAVAILABLE", "Storage server unreachable"},
    {ERR_STREAM_INTERRUPTED, "STREAM_INTERRUPTED", "Streaming aborted mid-flight"},
    {ERR_EXECUTION_FAILED, "EXECUTION_FAILED", "EXEC command failed"},
    {ERR_INTERNAL, "INTERNAL_ERROR", "Unexpected system failure"},
    {ERR_NOT_IMPLEMENTED, "NOT_IMPLEMENTED", "Operation not implemented"},
};

static const ErrorCodeEntry kUnknownError = {
    0, "UNKNOWN_ERROR", "Unrecognized error code",
};

static const ErrorCodeEntry *lookup_error(uint32_t code) {
    for (size_t i = 0; i < sizeof(kErrorTable) / sizeof(kErrorTable[0]); ++i) {
        if (kErrorTable[i].code == code) {
            return &kErrorTable[i];
        }
    }
    return &kUnknownError;
}

const char *error_code_name(uint32_t code) {
    return lookup_error(code)->name;
}

const char *error_code_description(uint32_t code) {
    return lookup_error(code)->description;
}

void format_error(char *buf, size_t len, uint32_t code, const char *server_msg) {
    if (!buf || len == 0) {
        return;
    }
    const ErrorCodeEntry *entry = lookup_error(code);
    if (server_msg && server_msg[0]) {
        snprintf(buf, len, "%s (%s) [code=%u] - %s",
                 entry->name, entry->description, code, server_msg);
    } else {
        snprintf(buf, len, "%s (%s) [code=%u]",
                 entry->name, entry->description, code);
    }
}
