TARGET := ss_main
SRC_DIR := src
INC_DIR := include
PROTO_DIR := ../proto
PROTO_GEN_DIR := $(PROTO_DIR)/gen
PROTO_LIB := $(PROTO_DIR)/libnfsproto.a

SRCS := $(wildcard $(SRC_DIR)/*.c)
OBJS := $(SRCS:.c=.o)

CFLAGS := -std=gnu17 -Wall -Wextra -pedantic -O2 -g -I$(INC_DIR) -I$(PROTO_GEN_DIR)
LDFLAGS :=
LDLIBS := $(PROTO_LIB) -lprotobuf-c -lpthread

.PHONY: all clean

all: $(TARGET)

$(TARGET): $(OBJS) $(PROTO_LIB)
	$(CC) $(LDFLAGS) -o $@ $(OBJS) $(LDLIBS)

$(SRC_DIR)/%.o: $(SRC_DIR)/%.c
	$(CC) $(CFLAGS) -c -o $@ $<

clean:
	rm -f $(OBJS) $(TARGET)
