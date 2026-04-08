# P2P Distributed Task Execution System — Technical Documentation

---

## 1. System Overview

This project implements a **Peer-to-Peer Distributed Task Execution Network**
in pure C, targeting Linux. Every node in the network is architecturally
identical — the same binary acts simultaneously as a *worker daemon* (receives
and executes tasks), a *discovery agent* (announces itself and learns about
peers), and a *client interface* (dispatches tasks to the best available node).

The design is inspired by two concepts:

**Peer-to-Peer (P2P) Architecture** — there is no master server. Any node can
send work to any other node. The network is self-organising: nodes announce
their presence, others record it, and the whole table rebuilds automatically
after a node disappears or restarts.

**Hypershell-style Execution** — once a task is dispatched to a remote node
(either a shell command or a `.c` source file), the receiving worker streams
`stdout` and `stderr` back to the sender's terminal in real-time, exactly as
if the command were running locally. The user never has to `ssh` anywhere or
manually collect output files.

---

## 2. Architecture Diagram

```
 ┌─────────────────────────────── NODE (unified binary) ────────────────────────────────┐
 │                                                                                        │
 │  ┌──────────────────────┐    ┌──────────────────────┐    ┌──────────────────────────┐ │
 │  │  discovery_broadcast │    │  discovery_listen    │    │  tcp_server_thread       │ │
 │  │  _thread             │    │  _thread             │    │                          │ │
 │  │                      │    │                      │    │  bind TCP :10000         │ │
 │  │  every 5s:           │    │  bind UDP :9999      │    │  accept() loop           │ │
 │  │  sendto(BROADCAST,   │    │  recvfrom() loop     │    │                          │ │
 │  │    MSG_DISCOVER)     │    │                      │    │  per connection →        │ │
 │  │                      │    │  MSG_DISCOVER   →    │    │  detached thread:        │ │
 │  │  payload:            │    │    peers_upsert()    │    │   MSG_LOAD_REQUEST       │ │
 │  │   hostname, ip, port │    │    + unicast reply   │    │   MSG_TASK_CMD           │ │
 │  └──────────────────────┘    │  MSG_DISCOVER_REPLY→ │    │   MSG_TASK_FILE          │ │
 │                               │    peers_upsert()   │    │   MSG_PING               │ │
 │                               └──────────────────────┘    └──────────────────────────┘ │
 │                                                                                        │
 │  ┌──────────────────────────────────────────────────────────────────────────────────┐  │
 │  │  Main Thread — Interactive CLI                                                   │  │
 │  │                                                                                  │  │
 │  │  peers_refresh_loads()  →  TCP MSG_LOAD_REQUEST to each known peer               │  │
 │  │  peers_best()           →  return peer with min(last_load)                      │  │
 │  │  client_run_remote_cmd()→  TCP MSG_TASK_CMD + receive_output_stream()           │  │
 │  │  client_run_remote_file()→ TCP MSG_TASK_FILE + chunks + receive_output_stream() │  │
 │  └──────────────────────────────────────────────────────────────────────────────────┘  │
 └────────────────────────────────────────────────────────────────────────────────────────┘

 ── LAN ────────────────── UDP :9999 (broadcast + unicast) ────────────────────────────
              ───────────── TCP :10000 (task dispatch + load query) ──────────────────
```

---

## 3. File-by-File Breakdown

### `protocol.h`

The single shared header that both defines the wire protocol and provides
inline I/O helpers.

**What it defines:**

- `DISCOVERY_PORT` (9999) and `WORKER_PORT_DEFAULT` (10000) — the two well-
  known ports used by the system.
- `MsgType` enum — 12 distinct message type codes (0x01–0x0C) that tag
  every message sent over the network.
- `MsgHeader` (12 bytes, packed) — a fixed-size preamble that precedes
  every TCP payload and every UDP datagram. Contains `type`, `seq`
  (sequence number), and `payload_len`.
- Payload structs — `DiscoverPayload`, `LoadPayload`, `CmdPayload`,
  `FileTaskPayload`, `OutputChunk`, `TaskDonePayload`.  All multi-byte
  integers are in network byte order.
- `PeerInfo` — a runtime-only struct (not on the wire) holding the IP,
  port, last load, last-seen timestamp, and alive flag for each discovered
  peer.
- `send_all()` / `recv_all()` — loop wrappers around `send()`/`recv()`
  that handle short writes and partial reads.
- `send_msg()` / `recv_msg()` — higher-level helpers that send/receive a
  complete `{MsgHeader, payload}` pair with a single call.
- `p2p_hton64()` / `p2p_ntoh64()` — portable 64-bit byte-order conversion
  (needed for the file-size field in `FileTaskPayload`).

### `node.c`

A single, heavily commented source file (~650 lines) split into 12 labelled
sections:

| Section | Role |
|---|---|
| 1 Includes | All system headers; `protocol.h` |
| 2 Constants | ANSI colour macros, `BACKLOG`, `TASK_TMP_DIR` |
| 3 Global State | `g_peers[]` table, self IP/hostname/port, `g_running` flag |
| 4 Utility Functions | `get_local_ip()`, `get_load_1min()`, `make_task_dir()`, `next_seq()` |
| 5 Peer Table | `peers_upsert()`, `peers_cleanup()`, `peers_best()`, `peers_refresh_loads()` |
| 6 UDP Discovery | `discovery_broadcast_thread()`, `discovery_listen_thread()` |
| 7 Task Execution Engine | `stream_process_output()`, `send_banner()`, `finish_task()`, `handle_cmd_task()`, `handle_file_task()` |
| 8 TCP Worker Daemon | `handle_connection()`, `tcp_server_thread()` |
| 9 Client Interface | `connect_to_peer()`, `receive_output_stream()`, `client_run_remote_cmd()`, `client_run_remote_file()`, `run_locally()`, `compile_and_run_locally()` |
| 10 Cleanup Thread | `peer_cleanup_thread()` — evicts timed-out peers |
| 11 CLI Helpers | `print_banner()`, `print_help()`, `print_peers()`, `print_status()` |
| 12 Signal + Main | `sigint_handler()`, argument parsing, thread launch, CLI loop |

---

## 4. Theoretical & Technical Concepts

### 4.1 Peer Discovery via UDP Broadcast

UDP broadcast is the LAN's "shout to everyone". When a node starts, its
`discovery_broadcast_thread` sends a `MSG_DISCOVER` datagram every 5 seconds
to `255.255.255.255:9999` (or the subnet broadcast address). Every other node
listening on UDP port 9999 receives this datagram regardless of its IP address.

The datagram carries a `{MsgHeader + DiscoverPayload}` packed struct in a
**single `sendto()` call** — this is critical because UDP is a datagram
protocol; calling `sendto()` twice would produce two separate datagrams, and
the receiving `recvfrom()` might only see the first one.

Upon receiving a `MSG_DISCOVER`, the listener:
1. Calls `peers_upsert()` to add or refresh the sender in its peer table.
2. Sends a **unicast** `MSG_DISCOVER_REPLY` back to the broadcaster's UDP port
   (`DISCOVERY_PORT`). This is necessary because the broadcaster may not be
   listening at the exact moment of broadcast — the reply ensures that Node A
   also learns about Node B even if the broadcast arrived before Node A was
   ready to process it.

`peers_upsert()` is mutex-protected because both the broadcast and listen
threads (and the cleanup thread) can race to modify `g_peers[]`.

**Peer eviction** — a `peer_cleanup_thread` runs every 15 seconds and calls
`peers_cleanup()`, which removes any peer whose `last_seen` timestamp is older
than `PEER_TIMEOUT` (30 s). This handles node crashes gracefully: a dead node
simply stops broadcasting and is quietly evicted from the table.

### 4.2 Load-Balancing Algorithm

The load-balancing algorithm is intentionally simple and predictable:
**minimum 1-minute load average, measured at dispatch time**.

When the user runs `run <cmd>` or `send <file.c>`:

1. `peers_refresh_loads()` opens a short-lived TCP connection to every known
   peer, sends `MSG_LOAD_REQUEST`, receives the peer's `LoadPayload` (which
   includes `load_1min` from `/proc/loadavg` and the count of active tasks),
   and updates the peer table. The timeout per connection is `CONNECT_TIMEOUT_SEC`
   (5 s) to prevent blocking the CLI.

2. `peers_best()` scans `g_peers[]` under the mutex and returns the index of
   the peer with the lowest `last_load`.

3. The CLI compares `peers_best().last_load` against `get_load_1min()` (this
   node's own current load). If the self load is lower, the task runs locally.
   Otherwise, it is dispatched to the winner peer.

This is a **greedy, one-shot, reactive** load balancer — not a perfect
scheduler. It reflects the real state of the network at dispatch time, has
zero central coordination overhead, and always converges: the most loaded node
is bypassed until its load drops.

**Reading `/proc/loadavg`** — the file contains three space-separated floats:
the exponentially-weighted moving averages of the number of runnable processes
over 1, 5, and 15 minutes. The node uses the 1-minute average because it
reflects recent activity most sensitively.

### 4.3 Hypershell-style Real-Time Output Streaming

Once a task is dispatched, the worker must run an arbitrary process and relay
its terminal output back to the sender in real-time. The mechanism:

1. **Two `pipe()` pairs** — one pair for `stdout`, one for `stderr`. This
   separates the two streams so the client can display them correctly.

2. **`fork()` + `exec()`** — the worker forks a child. The child uses `dup2()`
   to connect its `STDOUT_FILENO` and `STDERR_FILENO` to the write-ends of the
   two pipes, then calls `execl("/bin/sh", "sh", "-c", cmd)`. The parent closes
   the write-ends.

3. **`select()` multiplexing** — `stream_process_output()` runs a `select()`
   loop over both read-ends of the pipes. Whenever either pipe has data, the
   function reads a chunk (up to `CHUNK_SIZE` = 4 096 bytes) and immediately
   sends it to the TCP connection as a `MSG_OUTPUT_CHUNK` message, tagged with
   `is_stderr` to identify the originating channel. The loop terminates when
   both pipes return EOF (child process exits).

4. **Client-side display** — `receive_output_stream()` on the sender reads
   `MSG_OUTPUT_CHUNK` messages in a loop. Stdout chunks go to `stdout`,
   stderr chunks go to `stderr`. The loop ends on `MSG_TASK_DONE`, which
   carries the integer exit code.

The entire pipeline is zero-copy between the child process and the TCP socket
(the data passes through one 4 KB kernel buffer and one userspace chunk).
There are no temporary files and no waiting for the process to finish before
displaying output.

### 4.4 C Source File Transfer and Remote Compilation

When the user issues `send file.c`, the client:

1. Stats the file to get its exact size.
2. Sends `MSG_TASK_FILE` with a `FileTaskPayload` header (filename, file size
   in network byte order, optional GCC flags, optional runtime args).
3. Sends the file contents as a sequence of `MSG_FILE_DATA` messages (each
   carrying up to `CHUNK_SIZE` bytes), terminated by a single `MSG_FILE_END`.

The worker:
1. Creates a unique temporary directory under `/tmp/p2p_tasks/<timestamp_pid>/`.
2. Writes the incoming chunks to `<dir>/<filename>` until `MSG_FILE_END`.
3. Forks a child to run `gcc -o <dir>/task_binary <dir>/<filename> <cflags>`,
   with the compiler's stdout/stderr streamed back to the client.
4. If gcc exits with code 0, forks another child to run the binary, again
   streaming its output.
5. Sends `MSG_TASK_DONE` with the binary's exit code.
6. Recursively removes the temporary directory (`rm -rf`).

The two-phase fork-and-stream (compile, then run) gives the user real-time
visibility into both compiler warnings/errors and the program's own output.

### 4.5 Concurrency Model

| Thread | Mechanism | Shared State Accessed |
|---|---|---|
| `discovery_broadcast_thread` | sleep loop | `g_self_ip`, `g_worker_port` (read-only) |
| `discovery_listen_thread` | `select()` loop | `g_peers[]` (via `peers_upsert`) |
| `tcp_server_thread` | `select()` + `accept()` loop | spawns per-connection threads |
| Per-connection thread | detached `pthread` | `g_active_tasks` (atomic inc/dec) |
| `peer_cleanup_thread` | sleep loop | `g_peers[]` (via `peers_cleanup`) |
| Main thread (CLI) | blocking `fgets()` | `g_peers[]` (via various helpers) |

All access to `g_peers[]` is serialised through `g_peers_mutex`.
`g_active_tasks` is modified using `g_tasks_mutex`.
`g_running` is `volatile int` — set to 0 by the signal handler to coordinate
shutdown of all threads.

---

## 5. Wire Protocol Summary

```
Every message on the wire:

 ┌──────────────┬──────────────┬───────────────┬────────────────────┐
 │ type (4B NBO)│ seq  (4B NBO)│plen  (4B NBO) │  payload (plen B)  │
 └──────────────┴──────────────┴───────────────┴────────────────────┘

UDP datagrams: entire {MsgHeader + payload} in a single sendto().
TCP streams:   MsgHeader first, then payload_len bytes.

MSG_DISCOVER / MSG_DISCOVER_REPLY  (UDP)
  payload = DiscoverPayload { hostname[64], ip[16], worker_port(2B), pad(2B) }

MSG_LOAD_REQUEST  (TCP, no payload)
MSG_LOAD_REPLY    (TCP)
  payload = LoadPayload { load_1min(f32), load_5min(f32), load_15min(f32),
                          active_tasks(4B NBO) }

MSG_TASK_CMD  (TCP)
  payload = CmdPayload { command[2048] }

MSG_TASK_FILE  (TCP) — followed by MSG_FILE_DATA* + MSG_FILE_END
  payload = FileTaskPayload { filename[256], filesize(8B NBO),
                               compile_flags[256], run_args[512] }

MSG_FILE_DATA  (TCP)
  payload = raw bytes (up to CHUNK_SIZE=4096 per message)

MSG_FILE_END   (TCP, no payload)

MSG_OUTPUT_CHUNK  (TCP) — may arrive many times
  payload = OutputChunk { is_stderr(4B NBO), data_len(4B NBO), data[4096] }
            (only data_len bytes of data[] are meaningful)

MSG_TASK_DONE  (TCP)
  payload = TaskDonePayload { exit_code(4B NBO), message[256] }

MSG_PING / MSG_PONG  (TCP, no payload)
```

---

## 6. Professor Demo Guide — Activities

---

### Activity 1 — Peer Discovery in Action

**Concept demonstrated:** UDP broadcast-based automatic peer discovery,
peer table management, real-time notification.

**Setup:** Three terminal windows on one machine (or three LAN devices).

```bash
# Terminal 1
./node 10000 127.0.0.1

# Terminal 2
./node 10001 127.0.0.1

# Terminal 3
./node 10002 127.0.0.1
```

**What to show the professor:**

Watch the terminals. Within 5 seconds, each terminal prints a green
`[+] New peer discovered` line, with no manual configuration.

Then in Terminal 1:
```
p2p> peers
```

**Expected output:**
```
  HOSTNAME      IP              PORT   LOAD     TASKS  LAST SEEN
  mymachine     127.0.0.1       10001  0.10      0     3s ago
  mymachine     127.0.0.1       10002  0.10      0     3s ago
```

**Explain to the professor:**

> "There is no central directory server. Each node sends a UDP broadcast
> every 5 seconds to 255.255.255.255. Any other node on the same LAN
> receives this datagram and adds the sender to its peer table. It also
> sends a unicast reply so the discovery is bidirectional. The peer table
> is self-healing — if I kill Node 2 right now, it will disappear from the
> table after 30 seconds."

**Demonstrate peer eviction:**
```bash
# Kill Terminal 2 (Ctrl+C)
# Wait 30 seconds
```
Back in Terminal 1:
```
p2p> peers
# Node 2 is gone. "[-] Peer timed out" was printed automatically.
```

---

### Activity 2 — Remote Compilation and Hypershell Execution

**Concept demonstrated:** File transfer over TCP, remote `gcc` compilation,
real-time `stdout`/`stderr` streaming back to the sender.

**Setup:** Three nodes running (from Activity 1).

In Terminal 1, dispatch the hello-world example:
```
p2p> send examples/hello.c
```

**What to watch:**

On Terminal 1 you see:
```
[Client] → 127.0.0.1:10001  file: examples/hello.c (294 bytes)
[*] Receiving hello.c (294 bytes) …
[*] Compiling with gcc …
[*] Compilation successful. Running …
──────────────────────────────────────────
  Hello from the P2P Execution Network!
  This process is running on: mymachine     ← hostname of the WORKER, not sender
  PID: 47291
──────────────────────────────────────────
── Task Complete ── exit code: 0 ── program exited with code 0
```

The hostname printed is the **worker's** hostname, proving the code ran
on a different process (different peer on real LAN = different machine).

**Now demonstrate stdout + stderr streaming** together:
```
p2p> send examples/mixed_output.c
```

Watch the interleaved stdout and stderr lines appear in real-time with
~300 ms gaps between them — output is streamed as it is produced, not
buffered until the end.

**Explain to the professor:**

> "The `.c` file is sent over TCP in 4 KB chunks. The worker saves it to
> a temp directory, forks a child to run gcc, and streams the compiler's
> output back while it compiles. Once gcc succeeds, it forks the compiled
> binary and streams that output too — both stdout and stderr — using a
> `select()` multiplexer. The program is never stored locally on my machine
> as a binary; it is compiled and executed entirely on the remote node."

---

### Activity 3 — Load Balancing in Action

**Concept demonstrated:** Real-time load measurement via `/proc/loadavg`,
on-demand load refresh before dispatch, automatic routing to the least-loaded
node.

**Setup:** Three nodes running. Designate Node 1 (10000) as the
"sender" and Node 2 (10001) as the "stressed" node.

**Step 1** — Verify that all loads start low:
```
# In Terminal 1
p2p> load
  Self: mymachine (127.0.0.1:10000) load=0.10  active_tasks=0
  mymachine  127.0.0.1  10001  0.10  ...
  mymachine  127.0.0.1  10002  0.10  ...
```

**Step 2** — In Terminal 2 (Node 10001), manually stress the CPU:
```bash
# In a new shell on Terminal 2 (or run from Terminal 2's p2p prompt):
stress-ng --cpu 4 --timeout 30s &
# or: yes > /dev/null &
```

**Step 3** — Wait ~5 seconds, then query loads again:
```
# Terminal 1
p2p> load
  Self: mymachine (127.0.0.1:10000) load=0.10
  mymachine  127.0.0.1  10001  3.87     ← heavily loaded!
  mymachine  127.0.0.1  10002  0.12     ← idle
```

**Step 4** — Dispatch a task and watch the routing decision:
```
p2p> run hostname
```

Expected output:
```
Refreshing peer loads before dispatch…
[LB] Peer 127.0.0.1:10002 (load=0.12) < self (load=0.10) → routing remote
[Client] → 127.0.0.1:10002  command: hostname
mymachine
── Task Complete ── exit code: 0
```

The load balancer chose Node 3 (10002) — not the overloaded Node 2.

**Step 5** — Send the cpu_stress.c file for a complete end-to-end demo:
```
p2p> send examples/cpu_stress.c -lm
```

The file gets compiled and runs on the least-loaded node. You can see
which machine it ran on from the output.

**Explain to the professor:**

> "Before every `run` or `send`, the node opens a brief TCP connection to
> each known peer to request its current `/proc/loadavg` value. It then
> compares all loads — including its own — and dispatches the task to the
> winner. This is a greedy, decentralised minimum-load scheduler with no
> central coordinator. If the least-loaded node happens to be itself, the
> task runs locally with no network hop at all."

---

### Activity 4 — Fault Tolerance and Self-Healing

**Concept demonstrated:** Graceful handling of peer crashes, automatic
eviction from the peer table, continued operation with remaining nodes.

**Setup:** Three nodes running.

**Step 1** — Confirm all three peers visible:
```
p2p> peers
# Shows two remote peers
```

**Step 2** — Abruptly kill Node 2:
```bash
# In Terminal 2
kill -9 $(pgrep node)   # or just close the window
```

**Step 3** — Immediately try to dispatch a task from Terminal 1:
```
p2p> run echo "still working"
```

If the load balancer selected the dead node, the `connect()` will time out
(within `CONNECT_TIMEOUT_SEC` = 5 s) and the task will fail gracefully for
that node. The system continues to function with the remaining peer.

**Step 4** — Wait 30 seconds:
```
p2p> peers
# Node 2 is automatically evicted. "[-] Peer timed out: mymachine" was printed.
```

**Step 5** — Restart Node 2:
```bash
# Terminal 2
./node 10001 127.0.0.1
```

Within 5 seconds, Terminal 1 prints:
```
[+] New peer discovered: mymachine (127.0.0.1:10001)
```

The network has self-healed with no manual intervention.

**Explain to the professor:**

> "There is no persistent state. When a node starts, it begins broadcasting
> and within one DISCOVERY_INTERVAL it is known to all active peers. When
> a node dies, it stops broadcasting. After PEER_TIMEOUT seconds of silence,
> the cleanup thread evicts it. The whole cycle is stateless and requires
> no configuration files, no registry, and no central coordinator."

---

## 7. Known Limitations and Possible Extensions

| Limitation | Potential Extension |
|---|---|
| No authentication | Add a shared HMAC key in `DiscoverPayload` |
| Plain TCP (no TLS) | Wrap sockets in OpenSSL / mbedTLS |
| Single-file tasks only | Support multi-file archives (tar stream) |
| Greedy load balancer | Implement consistent hashing or FIFO queue |
| No task cancellation | Add `MSG_TASK_CANCEL` with PID tracking |
| UDP broadcast requires same subnet | Replace with mDNS or a DHT (Kademlia) |
| Float endianness assumed | Transmit load as fixed-point integer instead |
