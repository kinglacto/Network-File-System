TARGET := ns_main
SRC_DIR := src
INC_DIR := include
GEN_DIR := gen
PROTO_DIR := proto
PROTO_SRC := $(PROTO_DIR)/ns_state.proto
PROTO_GEN_SRCS := $(GEN_DIR)/ns_state.pb-c.c
PROTO_GEN_HDRS := $(GEN_DIR)/ns_state.pb-c.h
PROTO_LIB := ../proto/libnfsproto.a

SRCS := $(wildcard $(SRC_DIR)/*.c) $(PROTO_GEN_SRCS)
OBJS := $(SRCS:.c=.o)

CFLAGS := -std=gnu17 -Wall -Wextra -pedantic -O2 -g -I$(INC_DIR) -I$(GEN_DIR) -I../proto/gen
LDFLAGS :=
LDLIBS := $(PROTO_LIB) -lprotobuf-c -lpthread

.PHONY: all clean proto

all: $(TARGET)

$(TARGET): $(OBJS) $(PROTO_GEN_SRCS) $(PROTO_LIB)
	$(CC) $(LDFLAGS) -o $@ $(OBJS) $(LDLIBS)

$(SRC_DIR)/%.o: $(SRC_DIR)/%.c $(PROTO_GEN_HDRS)
	$(CC) $(CFLAGS) -c -o $@ $<

$(GEN_DIR)/%.o: $(GEN_DIR)/%.c
	$(CC) $(CFLAGS) -c -o $@ $<

$(PROTO_GEN_SRCS) $(PROTO_GEN_HDRS): $(PROTO_SRC)
	mkdir -p $(GEN_DIR)
	protoc-c --proto_path=$(PROTO_DIR) --proto_path=../proto --c_out=$(GEN_DIR) $<

clean:
	rm -f $(OBJS) $(TARGET)
	rm -f $(GEN_DIR)/*.c $(GEN_DIR)/*.h
