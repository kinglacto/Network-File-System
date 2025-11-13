SRCDIR := src
INCDIR := include
TARGET := ss.bin

SRCS := $(wildcard $(SRCDIR)/*.c)
OBJS := $(SRCS:.c=.o)

CFLAGS := -std=gnu17 -Wall -Wextra -Werror -I$(INCDIR) -g
LDFLAGS := -lpthread -lcrypto

.PHONY: all clean

all: $(TARGET)

$(TARGET): $(OBJS)
	$(CC) $(CFLAGS) -o $@ $^ $(LDFLAGS)

%.o: %.c
	$(CC) $(CFLAGS) -c -o $@ $<

clean:
	rm -f $(OBJS) $(TARGET)
