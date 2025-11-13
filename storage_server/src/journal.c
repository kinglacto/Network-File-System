#include "ss/journal.h"

#include "ss/util.h"

typedef struct __attribute__((packed)) {
    char magic[4];
    uint8_t state;
    uint8_t reserved[3];
} ss_journal_header_t;

static int write_full(int fd, const void *buf, size_t len) {
    const uint8_t *ptr = buf;
    size_t written = 0;
    while (written < len) {
        ssize_t n = write(fd, ptr + written, len - written);
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        written += (size_t)n;
    }
    return 0;
}

int ss_journal_write(const char *path, const ss_journal_record_t *record) {
    if (!path || !record) return -1;
    int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) return -1;
    ss_journal_header_t header = {.magic = "JNL1", .state = record->state, .reserved = {0}};
    if (write_full(fd, &header, sizeof(header)) != 0) {
        close(fd);
        return -1;
    }
    if (write_full(fd, &record->file_id, sizeof(record->file_id)) != 0 ||
        write_full(fd, &record->prior_version, sizeof(record->prior_version)) != 0 ||
        write_full(fd, &record->ts_unix, sizeof(record->ts_unix)) != 0 ||
        write_full(fd, &record->uid, sizeof(record->uid)) != 0 ||
        write_full(fd, &record->k, sizeof(record->k)) != 0) {
        close(fd);
        return -1;
    }
    ss_disk_piece_t before = {.buf = record->before_piece.buf, .start = record->before_piece.start, .end = record->before_piece.end};
    if (write_full(fd, &before, sizeof(before)) != 0) {
        close(fd);
        return -1;
    }
    if (write_full(fd, &record->after_count, sizeof(record->after_count)) != 0) {
        close(fd);
        return -1;
    }
    for (uint32_t i = 0; i < record->after_count; ++i) {
        if (write_full(fd, &record->after_pieces[i], sizeof(ss_disk_piece_t)) != 0) {
            close(fd);
            return -1;
        }
    }
    if (write_full(fd, &record->append_size_at_commit, sizeof(record->append_size_at_commit)) != 0) {
        close(fd);
        return -1;
    }
    if (ss_fsync_fd(fd) != 0) {
        close(fd);
        return -1;
    }
    close(fd);
    return 0;
}

int ss_journal_mark_committed(const char *path) {
    int fd = open(path, O_WRONLY);
    if (fd < 0) return -1;
    if (lseek(fd, offsetof(ss_journal_header_t, state), SEEK_SET) < 0) {
        close(fd);
        return -1;
    }
    uint8_t state = SS_JNL_COMMITTED;
    if (write_full(fd, &state, sizeof(state)) != 0) {
        close(fd);
        return -1;
    }
    if (ss_fsync_fd(fd) != 0) {
        close(fd);
        return -1;
    }
    close(fd);
    return 0;
}

int ss_journal_load(const char *path, ss_journal_record_t *record) {
    if (!path || !record) return -1;
    memset(record, 0, sizeof(*record));
    int fd = open(path, O_RDONLY);
    if (fd < 0) {
        record->state = SS_JNL_EMPTY;
        return 0;
    }
    ss_journal_header_t header;
    ssize_t n = read(fd, &header, sizeof(header));
    if (n != sizeof(header) || memcmp(header.magic, "JNL1", 4) != 0) {
        close(fd);
        record->state = SS_JNL_EMPTY;
        return -1;
    }
    record->state = header.state;
    if (record->state == SS_JNL_EMPTY) {
        close(fd);
        return 0;
    }
    if (read(fd, &record->file_id, sizeof(record->file_id)) != sizeof(record->file_id) ||
        read(fd, &record->prior_version, sizeof(record->prior_version)) != sizeof(record->prior_version) ||
        read(fd, &record->ts_unix, sizeof(record->ts_unix)) != sizeof(record->ts_unix) ||
        read(fd, &record->uid, sizeof(record->uid)) != sizeof(record->uid) ||
        read(fd, &record->k, sizeof(record->k)) != sizeof(record->k)) {
        close(fd);
        return -1;
    }
    ss_disk_piece_t before_disk;
    if (read(fd, &before_disk, sizeof(before_disk)) != sizeof(before_disk)) {
        close(fd);
        return -1;
    }
    record->before_piece.buf = before_disk.buf;
    record->before_piece.start = before_disk.start;
    record->before_piece.end = before_disk.end;
    if (read(fd, &record->after_count, sizeof(record->after_count)) != sizeof(record->after_count)) {
        close(fd);
        return -1;
    }
    if (record->after_count > 0) {
        record->after_pieces = calloc(record->after_count, sizeof(ss_disk_piece_t));
        if (!record->after_pieces) {
            close(fd);
            return -1;
        }
        for (uint32_t i = 0; i < record->after_count; ++i) {
            if (read(fd, &record->after_pieces[i], sizeof(ss_disk_piece_t)) != sizeof(ss_disk_piece_t)) {
                ss_journal_record_free(record);
                close(fd);
                return -1;
            }
        }
    }
    if (read(fd, &record->append_size_at_commit, sizeof(record->append_size_at_commit)) != sizeof(record->append_size_at_commit)) {
        ss_journal_record_free(record);
        close(fd);
        return -1;
    }
    close(fd);
    return 0;
}

void ss_journal_record_free(ss_journal_record_t *record) {
    if (!record) return;
    free(record->after_pieces);
    record->after_pieces = NULL;
    record->after_count = 0;
}
