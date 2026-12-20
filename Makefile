
CC = gcc
CFLAGS = -Wall -Wextra

all: server client

server: server.c common.h
	$(CC) $(CFLAGS) server.c -o server

client: client.c common.h
	$(CC) $(CFLAGS) client.c -o client

clean:
	rm -f server client test_send

.PHONY: all clean
