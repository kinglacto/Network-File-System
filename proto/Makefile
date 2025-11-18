GEN_DIR := gen
LIB := libnfsproto.a
SRCS := $(wildcard $(GEN_DIR)/*.c)
OBJS := $(SRCS:.c=.o)
CFLAGS := -std=gnu17 -Wall -Wextra -O2 -I$(GEN_DIR)

.PHONY: all clean

all: $(LIB)

$(LIB): $(OBJS)
	ar rcs $@ $^

$(GEN_DIR)/%.o: $(GEN_DIR)/%.c
	$(CC) $(CFLAGS) -c -o $@ $<

clean:
	rm -f $(OBJS) $(LIB)
