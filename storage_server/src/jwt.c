#include "ss/jwt.h"

#include "ss/util.h"

#include <openssl/bio.h>
#include <openssl/evp.h>
#include <openssl/pem.h>

#include <stdlib.h>
#include <string.h>

static int find_json_value(const char *json, const char *key, const char **value_start) {
    if (!json || !key || !*key || !value_start) {
        return -1;
    }

    char pattern[128];
    int n = snprintf(pattern, sizeof(pattern), "\"%s\"", key);
    if (n < 0 || (size_t)n >= sizeof(pattern)) {
        // Key too long for our buffer
        return -1;
    }

    const char *p = json;
    size_t pat_len = (size_t)n;

    for (;;) {
        p = strstr(p, pattern);
        if (!p) {
            return -1; // key not found
        }

        // Ensure this quote isn't escaped (\" inside a string)
        if (p > json && p[-1] == '\\') {
            p += 1;
            continue;
        }

        // Basic check: previous non-space char should be '{' or ','
        const char *prev = p - 1;
        while (prev >= json && isspace((unsigned char)*prev)) {
            prev--;
        }
        if (prev >= json && *prev != '{' && *prev != ',') {
            p += 1;
            continue; // likely inside some other context/string
        }

        const char *q = p + pat_len;

        // Skip whitespace between "key" and ':'
        while (*q && isspace((unsigned char)*q)) {
            q++;
        }
        if (*q != ':') {
            p += 1;
            continue; // not a proper key: value pair
        }
        q++; // skip ':'

        // Skip whitespace before value
        while (*q && isspace((unsigned char)*q)) {
            q++;
        }

        if (!*q) {
            return -1; // nothing after ':'
        }

        *value_start = q;
        return 0;
    }
}

static int base64url_decode(const char *input, uint8_t **out, size_t *out_len) {
    size_t len = strlen(input);
    size_t padded_len = len;
    size_t mod = len % 4;
    if (mod != 0) {
        padded_len += 4 - mod;
    }
    char *buf = malloc(padded_len + 1);
    if (!buf) return -1;
    for (size_t i = 0; i < len; ++i) {
        if (input[i] == '-') {
            buf[i] = '+';
        } else if (input[i] == '_') {
            buf[i] = '/';
        } else {
            buf[i] = input[i];
        }
    }
    for (size_t i = len; i < padded_len; ++i) {
        buf[i] = '=';
    }
    buf[padded_len] = '\0';

    BIO *bio = BIO_new_mem_buf(buf, padded_len);
    if (!bio) {
        free(buf);
        return -1;
    }
    BIO *b64 = BIO_new(BIO_f_base64());
    BIO_set_flags(b64, BIO_FLAGS_BASE64_NO_NL);
    bio = BIO_push(b64, bio);

    uint8_t *decoded = malloc(padded_len + 1);
    if (!decoded) {
        BIO_free_all(bio);
        free(buf);
        return -1;
    }
    int decoded_len = BIO_read(bio, decoded, padded_len);
    BIO_free_all(bio);
    free(buf);
    if (decoded_len < 0) {
        free(decoded);
        return -1;
    }
    decoded[decoded_len] = '\0';
    *out = decoded;
    if (out_len) *out_len = (size_t)decoded_len;
    return 0;
}

int ss_jwt_validator_init(ss_jwt_validator_t *validator, const char *public_key_path) {
    if (!validator || !public_key_path) return -1;
    memset(validator, 0, sizeof(*validator));
    FILE *fp = fopen(public_key_path, "r");
    if (!fp) {
        return -1;
    }
    validator->public_key = PEM_read_PUBKEY(fp, NULL, NULL, NULL);
    fclose(fp);
    if (!validator->public_key) {
        return -1;
    }
    return 0;
}

void ss_jwt_validator_destroy(ss_jwt_validator_t *validator) {
    if (!validator) return;
    if (validator->public_key) {
        EVP_PKEY_free(validator->public_key);
        validator->public_key = NULL;
    }
}

static int extract_json_string(const char *json, const char *key,
                               char *out, size_t out_len) {
    if (!json || !key || !out || out_len == 0) {
        return -1;
    }

    const char *p = NULL;
    if (find_json_value(json, key, &p) != 0) {
        return -1;
    }

    if (*p != '"') {
        // Not a JSON string value
        return -1;
    }
    p++; // skip opening quote

    char *dst = out;
    size_t remaining = out_len - 1; // reserve space for '\0'

    while (*p) {
        if (*p == '"') {
            // End of string
            *dst = '\0';
            return 0;
        }

        if (*p == '\\') {
            // Handle simple escape sequences: we just unescape \" and \\ minimally.
            p++;
            if (!*p) {
                break; // malformed escape at end
            }
            char c = *p;
            // You can add more JSON escape handling here if needed (e.g. \n, \t, \uXXXX)
            if (remaining > 0) {
                *dst++ = c;
                remaining--;
            }
            p++;
        } else {
            if (remaining > 0) {
                *dst++ = *p;
                remaining--;
            }
            p++;
        }
    }

    // Unterminated string
    return -1;
}


static int extract_json_u64(const char *json, const char *key, uint64_t *value) {
    if (!json || !key || !value) {
        return -1;
    }

    const char *p = NULL;
    if (find_json_value(json, key, &p) != 0) {
        return -1;
    }

    // JSON numbers can't have quotes, so we expect a digit or '-' here.
    // For u64 we don't accept negative values, so we just require digit.
    if (!isdigit((unsigned char)*p)) {
        return -1;
    }

    errno = 0;
    char *endptr = NULL;
    unsigned long long v = strtoull(p, &endptr, 10);
    if (endptr == p) {
        // No digits consumed
        return -1;
    }
    if (errno == ERANGE) {
        // Overflow
        return -1;
    }

    // After the number, we expect either a delimiter or end-of-string.
    char c = *endptr;
    if (c != '\0' && c != ',' && c != '}' && !isspace((unsigned char)c)) {
        // e.g., "123abc" → reject
        return -1;
    }

    *value = (uint64_t)v;
    return 0;
}


static int extract_json_i64(const char *json, const char *key, int64_t *value) {
    if (!json || !key || !value) {
        return -1;
    }

    const char *p = NULL;
    if (find_json_value(json, key, &p) != 0) {
        return -1;
    }

    // Allow optional leading minus sign
    const char *q = p;
    if (*q == '-') {
        q++;
    }

    // After an optional '-', we must see a digit
    if (!isdigit((unsigned char)*q)) {
        return -1;
    }

    errno = 0;
    char *endptr = NULL;
    long long v = strtoll(p, &endptr, 10);
    if (endptr == p) {
        // No digits consumed
        return -1;
    }
    if (errno == ERANGE) {
        // Out of range for long long
        return -1;
    }

    // After the number, we expect a valid JSON delimiter or end-of-string
    char c = *endptr;
    if (c != '\0' && c != ',' && c != '}' && !isspace((unsigned char)c)) {
        // e.g. "123abc" → reject
        return -1;
    }

    *value = (int64_t)v;
    return 0;
}


int ss_jwt_validate(ss_jwt_validator_t *validator, const char *jwt, ss_jwt_claims_t *claims) {
    if (!validator || !validator->public_key || !jwt || !claims) return -1;
    memset(claims, 0, sizeof(*claims));
    const char *dot1 = strchr(jwt, '.');
    if (!dot1) return -1;
    const char *dot2 = strchr(dot1 + 1, '.');
    if (!dot2) return -1;
    size_t signing_len = dot2 - jwt;
    const char *signature_b64 = dot2 + 1;

    size_t header_len = dot1 - jwt;
    char *header_b64 = strndup(jwt, header_len);
    char *payload_b64 = strndup(dot1 + 1, signing_len - header_len - 1);
    if (!header_b64 || !payload_b64) {
        free(header_b64);
        free(payload_b64);
        return -1;
    }

    uint8_t *header = NULL, *payload = NULL, *signature = NULL;
    size_t header_dec_len = 0, payload_dec_len = 0, signature_len = 0;
    if (base64url_decode(header_b64, &header, &header_dec_len) != 0 ||
        base64url_decode(payload_b64, &payload, &payload_dec_len) != 0 ||
        base64url_decode(signature_b64, &signature, &signature_len) != 0) {
        free(header_b64);
        free(payload_b64);
        free(header);
        free(payload);
        free(signature);
        return -1;
    }
    free(header_b64);
    free(payload_b64);

    ((char *)header)[header_dec_len] = '\0';
    ((char *)payload)[payload_dec_len] = '\0';

    if (!strstr((char *)header, "\"alg\":\"RS256\"")) {
        free(header);
        free(payload);
        free(signature);
        return -1;
    }

    if (extract_json_u64((char *)payload, "uid", &claims->user_id) != 0 ||
        extract_json_u64((char *)payload, "file_id", &claims->file_id) != 0 ||
        extract_json_string((char *)payload, "aud", claims->audience, sizeof(claims->audience)) != 0 ||
        extract_json_string((char *)payload, "op", claims->operation, sizeof(claims->operation)) != 0 ||
        extract_json_i64((char *)payload, "exp", &claims->expires_unix) != 0) {
        free(header);
        free(payload);
        free(signature);
        return -1;
    }

    uint64_t now = ss_now_sec();
    if (claims->expires_unix < (int64_t)now) {
        free(header);
        free(payload);
        free(signature);
        return -1;
    }

    EVP_MD_CTX *mdctx = EVP_MD_CTX_new();
    if (!mdctx) {
        free(header);
        free(payload);
        free(signature);
        return -1;
    }
    int ok = EVP_DigestVerifyInit(mdctx, NULL, EVP_sha256(), NULL, validator->public_key);
    if (ok != 1) {
        EVP_MD_CTX_free(mdctx);
        free(header);
        free(payload);
        free(signature);
        return -1;
    }
    if (EVP_DigestVerifyUpdate(mdctx, jwt, signing_len) != 1) {
        EVP_MD_CTX_free(mdctx);
        free(header);
        free(payload);
        free(signature);
        return -1;
    }
    ok = EVP_DigestVerifyFinal(mdctx, signature, signature_len);
    EVP_MD_CTX_free(mdctx);
    free(header);
    free(payload);
    free(signature);
    if (ok != 1) {
        return -1;
    }
    return 0;
}
