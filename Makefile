CC := gcc
TARGET := testTunnel

SRC := \
	testTunnel.c \
	mqtt_signal.c \
	queue.c \
	handler_task.c \
	datachannel.c

CFLAGS := -Wall -Wextra -g
LIBS := -lmosquitto -lpthread -ldatachannel

build: $(TARGET)

all: build

$(TARGET): $(SRC)
	$(CC) $(SRC) -o $(TARGET) $(CFLAGS) $(LIBS)

clean:
	rm -f $(TARGET) *.o

runA: build
	./$(TARGET) A

runB: build
	./$(TARGET) B

rebuild:
	$(MAKE) clean
	$(MAKE) build
