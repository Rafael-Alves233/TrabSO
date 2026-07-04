CC := gcc
CFLAGS := -Wall -Wextra -Werror -std=c11 -g -pthread -D_DEFAULT_SOURCE
MODE_FLAGS ?= -DCPU_COUNT=1
BUILD_DIR ?= build/mono
TARGET_BIN := $(BUILD_DIR)/trabSO
SOURCES := main.c pcb.c queue.c scheduler.c log.c time_utils.c
OBJECTS := $(patsubst %.c,$(BUILD_DIR)/%.o,$(SOURCES))

.DEFAULT_GOAL := monoprocessador

.PHONY: monoprocessador multiprocessador trabSO clean

monoprocessador:
	@$(MAKE) --no-print-directory trabSO BUILD_DIR=build/mono MODE_FLAGS="-DCPU_COUNT=1"

multiprocessador:
	@$(MAKE) --no-print-directory trabSO BUILD_DIR=build/multi MODE_FLAGS="-DCPU_COUNT=2"

trabSO: $(TARGET_BIN)
	@cp $(TARGET_BIN) trabSO

$(TARGET_BIN): $(OBJECTS)
	@$(CC) $(CFLAGS) $(MODE_FLAGS) $(OBJECTS) -o $@

$(BUILD_DIR)/%.o: %.c
	@mkdir -p $(dir $@)
	@$(CC) $(CFLAGS) $(MODE_FLAGS) -c $< -o $@

clean:
	@rm -rf build trabSO log_execucao_minikernel.txt
