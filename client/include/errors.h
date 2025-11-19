#ifndef CLIENT_ERRORS_H
#define CLIENT_ERRORS_H

#include <stdint.h>
#include <stddef.h>

const char *error_code_name(uint32_t code);
const char *error_code_description(uint32_t code);
void format_error(char *buf, size_t len, uint32_t code, const char *server_msg);

#endif /* CLIENT_ERRORS_H */
