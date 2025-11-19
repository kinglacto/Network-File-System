#ifndef NS_SUMMARY_H
#define NS_SUMMARY_H

#include "ns_state.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct NsSummaryCopy {
    Nfs__FileSummary proto;
    char *filename;
    char *owner;
    char **placements;
} NsSummaryCopy;

void ns_summary_copy_init(NsSummaryCopy *copy);
int ns_summary_copy_from_file(const NsFile *file, NsSummaryCopy *copy);
int ns_summary_copy_from_proto(NsSummaryCopy *copy, const Nfs__FileSummary *proto);
int ns_summary_copy_clone(const NsSummaryCopy *src, NsSummaryCopy *dst);
void ns_summary_copy_free(NsSummaryCopy *copy);

#ifdef __cplusplus
}
#endif

#endif /* NS_SUMMARY_H */
