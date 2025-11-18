#ifndef CLIENT_SS_CLIENT_H
#define CLIENT_SS_CLIENT_H

#include "logging.h"

#include "nfs.pb-c.h"

int ss_do_read(const Nfs__Ticket *ticket, ClientLogger *logger, const char *filename);
int ss_do_stream(const Nfs__Ticket *ticket, ClientLogger *logger, const char *filename);
int ss_do_write(const Nfs__Ticket *ticket, ClientLogger *logger, const char *filename, uint32_t sentence_no);
int ss_do_undo(const Nfs__Ticket *ticket, ClientLogger *logger, const char *filename);
int ss_checkpoint_create(const Nfs__Ticket *ticket, ClientLogger *logger, const char *filename, const char *tag);
int ss_checkpoint_view(const Nfs__Ticket *ticket, ClientLogger *logger, const char *filename, const char *tag);
int ss_checkpoint_revert(const Nfs__Ticket *ticket, ClientLogger *logger, const char *filename, const char *tag);
int ss_checkpoint_list(const Nfs__Ticket *ticket, ClientLogger *logger, const char *filename);

#endif /* CLIENT_SS_CLIENT_H */
