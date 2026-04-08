# P2P Distributed Task Execution System — README

A peer-to-peer system written in pure C (Linux sockets + pthreads) where any
node on the network can dispatch shell commands or `.c` source files to the
**least-loaded peer**, which compiles and executes the task while streaming
live `stdout`/`stderr` back to the sender's terminal — a Hypershell-style
distributed executor.

---

## Prerequisites

| Requirement | Notes |
|---|---|
| Linux (kernel ≥ 3.9) | Tested on Ubuntu 20.04 / 22.04 / Debian 11 |
| GCC (≥ 7) | Must be on `$PATH` of every worker node |
| `make` | GNU Make |
| pthreads | Included in glibc (`-lpthread`) |
| Firewall | Open **UDP 9999** and **TCP 10000–10002** (or your chosen ports) |

---

## Building

```bash
git clone <repo-url>
cd p2p-task-exec
make
```

This produces a single binary `./node`.

---

## Scenario A — Single-Device Testing (Multiple Terminals on One Machine)

Use `127.0.0.1` as the bind IP and different ports for each node.
Because all nodes share the same machine, UDP broadcast self-exclusion
uses the IP+port pair — so each node on a different port is treated as
a distinct peer.

### Step 1 — Open three terminal windows

```
Terminal 1    Terminal 2    Terminal 3
```

### Step 2 — Start Node 1 (port 10000)

```bash
# Terminal 1
./node 10000 127.0.0.1
```

### Step 3 — Start Node 2 (port 10001)

```bash
# Terminal 2
./node 10001 127.0.0.1
```

### Step 4 — Start Node 3 (port 10002)

```bash
# Terminal 3
./node 10002 127.0.0.1
```

### Step 5 — Wait for discovery (≈5 seconds)

Within one DISCOVERY_INTERVAL (5 s) you should see green `[+] New peer`
notifications appearing in each terminal as nodes discover each other via
UDP broadcast.

### Step 6 — Verify peer table

In any terminal:
```
p2p> peers
```

Expected output:
```
  HOSTNAME      IP              PORT   LOAD     TASKS  LAST SEEN
  ──────────    ──────────────  ────   ──────   ─────  ─────────
  mymachine     127.0.0.1       10001  0.12      0     2s ago
  mymachine     127.0.0.1       10002  0.12      0     2s ago
```

### Step 7 — Run commands and send files

```
p2p> run uname -a
p2p> run uptime
p2p> send examples/hello.c
p2p> send examples/mixed_output.c
p2p> send examples/cpu_stress.c
```

### Port Configuration Quick-Reference

| Node | Start Command | TCP Worker Port | UDP Discovery Port |
|---|---|---|---|
| Node 1 | `./node 10000 127.0.0.1` | 10000 | 9999 (shared) |
| Node 2 | `./node 10001 127.0.0.1` | 10001 | 9999 (shared) |
| Node 3 | `./node 10002 127.0.0.1` | 10002 | 9999 (shared) |

---

## Scenario B — Multi-Device LAN Setup

Each device runs one node. They discover each other automatically via UDP
broadcast on the LAN subnet (e.g. `192.168.1.0/24`).

### Step 1 — Install the binary on every device

**Option A — Build on each machine:**
```bash
# On each device
sudo apt-get install -y gcc make
git clone <repo-url>
cd p2p-task-exec && make
```

**Option B — Cross-copy the pre-built binary:**
```bash
# From your build machine
scp ./node user@192.168.1.101:~/p2p-task-exec/
scp ./node user@192.168.1.102:~/p2p-task-exec/
```

### Step 2 — Find each machine's LAN IP

```bash
# On each device
hostname -I | awk '{print $1}'
# or
ip -4 addr show | grep 'inet ' | grep -v '127.0.0.1'
```

### Step 3 — Open the firewall on every device

```bash
# Ubuntu/Debian (ufw)
sudo ufw allow 9999/udp    # peer discovery
sudo ufw allow 10000/tcp   # worker daemon
sudo ufw reload

# RHEL/CentOS (firewalld)
sudo firewall-cmd --permanent --add-port=9999/udp
sudo firewall-cmd --permanent --add-port=10000/tcp
sudo firewall-cmd --reload

# Or temporarily flush all rules (lab environment only)
sudo iptables -F
```

### Step 4 — Start a node on each device

The second argument is optional — the node auto-detects its IP via
`getifaddrs()`. Specify it explicitly if the machine has multiple NICs.

```bash
# Device A (192.168.1.100)
./node 10000
# or: ./node 10000 192.168.1.100

# Device B (192.168.1.101)
./node 10000
# or: ./node 10000 192.168.1.101

# Device C (192.168.1.102)
./node 10000
# or: ./node 10000 192.168.1.102
```

All three use the **same port** (10000) because they are on separate machines.

### Step 5 — Verify cross-machine discovery

On Device A:
```
p2p> peers
  HOSTNAME      IP              PORT   LOAD     TASKS  LAST SEEN
  deviceB       192.168.1.101   10000  0.05      0     3s ago
  deviceC       192.168.1.102   10000  0.08      0     3s ago
```

### Step 6 — Dispatch tasks across the network

```bash
# From Device A, run a command that will execute on the least-loaded peer:
p2p> run hostname
p2p> run cat /etc/os-release

# Send a C file for remote compilation:
p2p> send examples/hello.c
p2p> send examples/cpu_stress.c -lm
```

### Troubleshooting Multi-Device Discovery

| Symptom | Likely Cause | Fix |
|---|---|---|
| No peers discovered | Firewall blocking UDP 9999 | `sudo ufw allow 9999/udp` |
| Peers discovered, tasks fail | Firewall blocking TCP 10000 | `sudo ufw allow 10000/tcp` |
| "bind: address already in use" | Another process on that port | Change port: `./node 10001` |
| Discovery works on LAN but not WiFi | AP isolation enabled | Disable AP isolation on router |
| Self-discovery loop (node sees itself) | Same IP + same port | Use different ports per node |

---

## Command Reference

| Command | Description |
|---|---|
| `peers` | Show all currently known peers with load/status |
| `load` | Query each peer for fresh load data, then show the table |
| `status` | Show this node's own hostname, IP, load, and active task count |
| `run <cmd>` | Auto-route shell command to the least-loaded peer |
| `runlocal <cmd>` | Force execution on this machine (bypasses load balancer) |
| `send <file.c> [flags] [-- args]` | Auto-route C file compile+run to least-loaded peer |
| `sendlocal <file.c> [flags]` | Force local compile and run |
| `help` | Print command reference |
| `quit` | Gracefully shutdown this node |

### `send` syntax examples

```
# Compile and run, no extra flags
send examples/hello.c

# With gcc flags (math library)
send examples/cpu_stress.c -lm

# With both gcc flags and runtime arguments
send myprogram.c -lm -O2 -- inputfile.txt 42
```

---

## Project File Structure

```
p2p-task-exec/
├── protocol.h              Wire protocol — shared between all compile units
├── node.c                  Unified node: all threads + CLI in one file
├── Makefile                Build, clean, and quick-launch targets
├── README.md               This file
├── DOCUMENTATION.md        Architecture deep-dive & professor demo guide
└── examples/
    ├── hello.c             Simple hello-world for Activity 2
    ├── mixed_output.c      stdout + stderr streaming demo
    └── cpu_stress.c        CPU burner for Activity 3 load-balancing demo
```
