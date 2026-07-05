CC := gcc
CFLAGS := -Wall -Wextra -Werror -std=c11 -g -pthread -D_DEFAULT_SOURCE
MODE_FLAGS ?= -DCPU_COUNT=1
SOURCES := main.c pcb.c queue.c scheduler.c log.c time_utils.c
OBJECTS := $(SOURCES:.c=.o)

.DEFAULT_GOAL := monoprocessador

.PHONY: monoprocessador multiprocessador clean

monoprocessador:
	@$(MAKE) --no-print-directory clean
	@$(MAKE) --no-print-directory trabSO MODE_FLAGS="-DCPU_COUNT=1"

multiprocessador:
	@$(MAKE) --no-print-directory clean
	@$(MAKE) --no-print-directory trabSO MODE_FLAGS="-DCPU_COUNT=2"

trabSO: $(OBJECTS)
	@$(CC) $(CFLAGS) $(MODE_FLAGS) $(OBJECTS) -o trabSO

%.o: %.c
	@$(CC) $(CFLAGS) $(MODE_FLAGS) -c $< -o $@

clean:
	@rm -rf build
	@rm -f $(OBJECTS) trabSO log_execucao_minikernel.txt
