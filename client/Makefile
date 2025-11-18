TARGET := client
SRC_DIR := src
INC_DIR := include
PROTO_LIB := ../proto/libnfsproto.a

SRCS := $(wildcard $(SRC_DIR)/*.c)
OBJS := $(SRCS:.c=.o)

CFLAGS := -std=gnu17 -Wall -Wextra -pedantic -O2 -g -I$(INC_DIR) -I../proto/gen
LDLIBS := $(PROTO_LIB) -lprotobuf-c -lpthread

.PHONY: all clean

all: $(TARGET)

$(TARGET): $(OBJS) $(PROTO_LIB)
	$(CC) $(LDFLAGS) -o $@ $(OBJS) $(LDLIBS)

$(SRC_DIR)/%.o: $(SRC_DIR)/%.c
	$(CC) $(CFLAGS) -c -o $@ $<

clean:
	rm -f $(OBJS) $(TARGET)
