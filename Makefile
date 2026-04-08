# ─────────────────────────────────────────────────────────────────────────────
# Makefile — P2P Distributed Task Execution System
# ─────────────────────────────────────────────────────────────────────────────
# Targets:
#   make          → build the node binary
#   make clean    → remove build artefacts
#   make run      → launch a node on default port 10000
#   make run2     → launch a second node on port 10001 (for single-machine test)
#   make run3     → launch a third node on port 10002
#   make demo     → build + print quick-start instructions
# ─────────────────────────────────────────────────────────────────────────────

CC      := gcc
CFLAGS  := -Wall -Wextra -Wpedantic -std=c11 \
           -D_DEFAULT_SOURCE -D_GNU_SOURCE \
           -O2 -g
LDFLAGS := -lpthread

TARGET  := node
SRCS    := node.c
HEADERS := protocol.h

.PHONY: all clean run run2 run3 demo

all: $(TARGET)

$(TARGET): $(SRCS) $(HEADERS)
	$(CC) $(CFLAGS) -o $@ $(SRCS) $(LDFLAGS)
	@echo ""
	@echo "  Build successful → ./$(TARGET)"
	@echo "  Usage: ./$(TARGET) [worker_port] [bind_ip]"
	@echo ""

clean:
	rm -f $(TARGET)
	rm -rf /tmp/p2p_tasks
	@echo "  Cleaned."

# ── Quick-launch helpers (open separate terminals for each) ──────────────────
run:
	./$(TARGET) 10000

run2:
	./$(TARGET) 10001 127.0.0.1

run3:
	./$(TARGET) 10002 127.0.0.1

demo: all
	@echo ""
	@echo "═══════════════════════════════════════════════════════"
	@echo "  P2P Task Execution Node — Quick-Start Demo"
	@echo "═══════════════════════════════════════════════════════"
	@echo ""
	@echo "  Open THREE terminal windows and run:"
	@echo ""
	@echo "    Terminal 1:  ./node 10000 127.0.0.1"
	@echo "    Terminal 2:  ./node 10001 127.0.0.1"
	@echo "    Terminal 3:  ./node 10002 127.0.0.1"
	@echo ""
	@echo "  Wait ~5 s for peer discovery, then in any terminal:"
	@echo ""
	@echo "    peers               → see discovered nodes"
	@echo "    load                → query CPU load of all peers"
	@echo "    run hostname        → runs 'hostname' on best peer"
	@echo "    send examples/hello.c      → compile & run remotely"
	@echo "    send examples/cpu_stress.c → stress-test load balancer"
	@echo ""
	@echo "═══════════════════════════════════════════════════════"
	@echo ""
