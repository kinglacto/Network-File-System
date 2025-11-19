#include "ns_summary.h"

#include <stdlib.h>
#include <string.h>

static char *ns_summary_strdup(const char *src) {
    if (!src) {
        src = "";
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

void ns_summary_copy_init(NsSummaryCopy *copy) {
    if (!copy) {
        return;
    }
    memset(copy, 0, sizeof(*copy));
    nfs__file_summary__init(&copy->proto);
}

static void ns_summary_copy_reset(NsSummaryCopy *copy) {
    if (!copy) {
        return;
    }
    ns_summary_copy_free(copy);
    ns_summary_copy_init(copy);
}

static int ns_summary_copy_set_common(NsSummaryCopy *copy, uint64_t file_id,
                                      const char *filename, const char *owner) {
    copy->filename = ns_summary_strdup(filename ? filename : "");
    if (!copy->filename) {
        return -1;
    }
    copy->owner = ns_summary_strdup(owner ? owner : "");
    if (!copy->owner) {
        free(copy->filename);
        copy->filename = NULL;
        return -1;
    }
    copy->proto.file_id = file_id;
    copy->proto.filename = copy->filename;
    copy->proto.owner = copy->owner;
    return 0;
}

static int ns_summary_copy_clone_placements(NsSummaryCopy *dest, const Nfs__FileSummary *src) {
    if (!src || src->n_placements == 0 || !src->placements) {
        return 0;
    }
    dest->placements = calloc(src->n_placements, sizeof(char *));
    if (!dest->placements) {
        return -1;
    }
    for (size_t i = 0; i < src->n_placements; ++i) {
        dest->placements[i] = ns_summary_strdup(src->placements[i]);
        if (!dest->placements[i]) {
            for (size_t j = 0; j < i; ++j) {
                free(dest->placements[j]);
            }
            free(dest->placements);
            dest->placements = NULL;
            return -1;
        }
    }
    dest->proto.placements = dest->placements;
    dest->proto.n_placements = src->n_placements;
    return 0;
}

int ns_summary_copy_from_file(const NsFile *file, NsSummaryCopy *copy) {
    if (!file || !copy) {
        return -1;
    }
    ns_summary_copy_reset(copy);
    if (ns_summary_copy_set_common(copy, file->file_id,
                                   file->summary.filename ? file->summary.filename : file->filename,
                                   file->owner_username ? file->owner_username : "") != 0) {
        return -1;
    }
    copy->proto.size_bytes = file->summary.size_bytes;
    copy->proto.word_count = file->summary.word_count;
    copy->proto.char_count = file->summary.char_count;
    copy->proto.created_unix = file->summary.created_unix;
    copy->proto.updated_unix = file->summary.updated_unix;
    copy->proto.last_access_unix = file->summary.last_access_unix;
    copy->proto.version = file->summary.version;
    if (ns_summary_copy_clone_placements(copy, &file->summary) != 0) {
        ns_summary_copy_free(copy);
        return -1;
    }
    return 0;
}

int ns_summary_copy_from_proto(NsSummaryCopy *copy, const Nfs__FileSummary *proto) {
    if (!copy || !proto) {
        return -1;
    }
    ns_summary_copy_reset(copy);
    if (ns_summary_copy_set_common(copy, proto->file_id, proto->filename, proto->owner) != 0) {
        return -1;
    }
    copy->proto.size_bytes = proto->size_bytes;
    copy->proto.word_count = proto->word_count;
    copy->proto.char_count = proto->char_count;
    copy->proto.created_unix = proto->created_unix;
    copy->proto.updated_unix = proto->updated_unix;
    copy->proto.last_access_unix = proto->last_access_unix;
    copy->proto.version = proto->version;
    if (ns_summary_copy_clone_placements(copy, proto) != 0) {
        ns_summary_copy_free(copy);
        return -1;
    }
    return 0;
}

int ns_summary_copy_clone(const NsSummaryCopy *src, NsSummaryCopy *dst) {
    if (!src || !dst) {
        return -1;
    }
    return ns_summary_copy_from_proto(dst, &src->proto);
}

void ns_summary_copy_free(NsSummaryCopy *copy) {
    if (!copy) {
        return;
    }
    if (copy->placements) {
        for (uint32_t i = 0; i < copy->proto.n_placements; ++i) {
            free(copy->placements[i]);
        }
        free(copy->placements);
    }
    free(copy->filename);
    free(copy->owner);
    copy->filename = NULL;
    copy->owner = NULL;
    copy->placements = NULL;
    copy->proto.filename = NULL;
    copy->proto.owner = NULL;
    copy->proto.placements = NULL;
    copy->proto.n_placements = 0;
}
