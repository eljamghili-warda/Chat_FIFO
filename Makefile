
CC = gcc
CFLAGS = -Wall -Wextra
TARGET = server
SRC = server.c

all: $(TARGET)

$(TARGET): $(SRC) common.h
	$(CC) $(CFLAGS) $(SRC) -o $(TARGET)

clean:
	rm -f $(TARGET) test_send

.PHONY: all clean
