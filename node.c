/*
 * node.c — Unified P2P Distributed Task Execution Node
 *
 * Architecture: three permanent background threads + one interactive CLI.
 *
 *  Thread 1 — discovery_broadcast_thread
 *      Every DISCOVERY_INTERVAL seconds, broadcasts a UDP MSG_DISCOVER
 *      datagram to the LAN so other nodes can learn about this node.
 *
 *  Thread 2 — discovery_listen_thread
 *      Listens on UDP DISCOVERY_PORT.  On MSG_DISCOVER it:
 *        • adds/refreshes the sender in the peer table
 *        • unicasts a MSG_DISCOVER_REPLY so the sender also learns of us
 *      On MSG_DISCOVER_REPLY it simply adds/refreshes the peer.
 *
 *  Thread 3 — tcp_server_thread
 *      Listens for TCP connections on g_worker_port.
 *      Each accepted connection is handed off to a detached
 *      handle_connection() thread that processes one of:
 *        • MSG_LOAD_REQUEST   → reply with current load
 *        • MSG_TASK_CMD       → execute shell command, stream output
 *        • MSG_TASK_FILE      → receive .c source, compile, run, stream output
 *        • MSG_PING           → reply MSG_PONG
 *
 *  Main thread — interactive CLI
 *      Commands: peers | load | status | run | runlocal | send | help | quit
 *      Before dispatching "run" or "send", it refreshes peer loads via
 *      peers_refresh_loads() and picks the least-loaded node.
 *
 * Build:  see Makefile
 * Usage:  ./node [worker_port] [bind_ip]
 */

/* ═══════════════════════════════════════════════════════════════════════════
 * SECTION 1 — INCLUDES
 * ═══════════════════════════════════════════════════════════════════════════ */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <stddef.h>
#include <unistd.h>
#include <errno.h>
#include <signal.h>
#include <time.h>
#include <fcntl.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <sys/socket.h>
#include <sys/select.h>
#include <sys/wait.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <net/if.h>
#include <ifaddrs.h>
#include <pthread.h>

#include "protocol.h"

/* ═══════════════════════════════════════════════════════════════════════════
 * SECTION 2 — CONSTANTS & ANSI COLORS
 * ═══════════════════════════════════════════════════════════════════════════ */
#define BACKLOG          16
#define TASK_TMP_DIR     "/tmp/p2p_tasks"

/* ANSI colour macros — used for the CLI only */
#define C_RESET   "\033[0m"
#define C_BOLD    "\033[1m"
#define C_RED     "\033[31m"
#define C_GREEN   "\033[32m"
#define C_YELLOW  "\033[33m"
#define C_CYAN    "\033[36m"
#define C_MAGENTA "\033[35m"
#define C_BLUE    "\033[34m"
#define C_DIM     "\033[2m"

/* ═══════════════════════════════════════════════════════════════════════════
 * SECTION 3 — GLOBAL STATE
 * ═══════════════════════════════════════════════════════════════════════════ */
static PeerInfo        g_peers[MAX_PEERS];
static int             g_peer_count = 0;
static pthread_mutex_t g_peers_mutex = PTHREAD_MUTEX_INITIALIZER;

static char            g_self_ip[INET_ADDRSTRLEN] = "127.0.0.1";
static char            g_self_hostname[MAX_HOSTNAME_LEN];
static uint16_t        g_worker_port  = WORKER_PORT_DEFAULT;
static volatile int    g_running      = 1;

static uint32_t        g_active_tasks = 0;
static pthread_mutex_t g_tasks_mutex  = PTHREAD_MUTEX_INITIALIZER;

static uint32_t        g_seq          = 0; /* global message sequence counter */

/* ═══════════════════════════════════════════════════════════════════════════
 * SECTION 4 — UTILITY FUNCTIONS
 * ═══════════════════════════════════════════════════════════════════════════ */

/* Probe non-loopback IPv4 interfaces; fall back to 127.0.0.1 */
static void get_local_ip(char *buf, size_t bufsz) {
    struct ifaddrs *ifas, *ifa;
    if (getifaddrs(&ifas) < 0) { strncpy(buf, "127.0.0.1", bufsz); return; }
    for (ifa = ifas; ifa != NULL; ifa = ifa->ifa_next) {
        if (!ifa->ifa_addr) continue;
        if (ifa->ifa_addr->sa_family != AF_INET) continue;
        if (ifa->ifa_flags & IFF_LOOPBACK) continue;
        struct sockaddr_in *sin = (struct sockaddr_in *)ifa->ifa_addr;
        inet_ntop(AF_INET, &sin->sin_addr, buf, (socklen_t)bufsz);
        freeifaddrs(ifas);
        return;
    }
    freeifaddrs(ifas);
    strncpy(buf, "127.0.0.1", bufsz);
}

/* Read /proc/loadavg and return the 1-minute load average */
static float get_load_1min(void) {
    FILE *f = fopen("/proc/loadavg", "r");
    if (!f) return 0.0f;
    float l1 = 0.0f, l5 = 0.0f, l15 = 0.0f;
    if (fscanf(f, "%f %f %f", &l1, &l5, &l15) < 1) { fclose(f); return 0.0f; }
    fclose(f);
    return l1;
}

/* Create TASK_TMP_DIR and a sub-directory named task_id */
static void make_task_dir(char *path, size_t sz, const char *task_id) {
    mkdir(TASK_TMP_DIR, 0755);
    snprintf(path, sz, "%s/%s", TASK_TMP_DIR, task_id);
    mkdir(path, 0755);
}

/* Increment and return the next global sequence number */
static uint32_t next_seq(void) {
    return __sync_fetch_and_add(&g_seq, 1);
}

/* ═══════════════════════════════════════════════════════════════════════════
 * SECTION 5 — PEER TABLE MANAGEMENT
 * ═══════════════════════════════════════════════════════════════════════════ */

/*
 * Add a new peer or refresh an existing one (matched on ip+port).
 * Called from the discovery threads — holds g_peers_mutex briefly.
 */
static void peers_upsert(const char *ip, uint16_t port,
                          const char *hostname, float load) {
    pthread_mutex_lock(&g_peers_mutex);

    /* Refresh if already known */
    for (int i = 0; i < g_peer_count; i++) {
        if (strcmp(g_peers[i].ip, ip) == 0 &&
            g_peers[i].worker_port == port) {
            if (load >= 0.0f) g_peers[i].last_load = load;
            g_peers[i].last_seen = time(NULL);
            g_peers[i].alive     = 1;
            pthread_mutex_unlock(&g_peers_mutex);
            return;
        }
    }

    /* New peer */
    if (g_peer_count < MAX_PEERS) {
        PeerInfo *p = &g_peers[g_peer_count++];
        memset(p, 0, sizeof(*p));
        strncpy(p->ip,       ip,       INET_ADDRSTRLEN - 1);
        strncpy(p->hostname, hostname, MAX_HOSTNAME_LEN  - 1);
        p->worker_port = port;
        p->last_load   = load >= 0.0f ? load : 0.0f;
        p->last_seen   = time(NULL);
        p->alive       = 1;
        pthread_mutex_unlock(&g_peers_mutex);

        /* Print notification without clobbering the current prompt */
        printf("\n" C_GREEN "[+]" C_RESET " New peer discovered: "
               C_CYAN "%s" C_RESET " (%s:%d)\n> ",
               hostname, ip, port);
        fflush(stdout);
        return;
    }
    pthread_mutex_unlock(&g_peers_mutex);
}

/* Evict peers that have not been seen for PEER_TIMEOUT seconds */
static void peers_cleanup(void) {
    time_t now = time(NULL);
    pthread_mutex_lock(&g_peers_mutex);
    for (int i = 0; i < g_peer_count; i++) {
        if (now - g_peers[i].last_seen > PEER_TIMEOUT) {
            printf("\n" C_RED "[-]" C_RESET " Peer timed out: "
                   C_CYAN "%s" C_RESET " (%s)\n> ",
                   g_peers[i].hostname, g_peers[i].ip);
            fflush(stdout);
            g_peers[i] = g_peers[--g_peer_count]; /* swap-erase */
            i--;
        }
    }
    pthread_mutex_unlock(&g_peers_mutex);
}

/*
 * Return the index of the peer with the lowest last_load.
 * Returns -1 if the table is empty.
 * Caller must NOT hold g_peers_mutex.
 */
static int peers_best(void) {
    pthread_mutex_lock(&g_peers_mutex);
    int   best      = -1;
    float best_load = 1e9f;
    for (int i = 0; i < g_peer_count; i++) {
        if (!g_peers[i].alive) continue;
        if (g_peers[i].last_load < best_load) {
            best_load = g_peers[i].last_load;
            best      = i;
        }
    }
    pthread_mutex_unlock(&g_peers_mutex);
    return best;
}

/*
 * Query every peer over TCP for its current load, then update the table.
 * This is called right before task dispatch to get fresh data.
 */
static void peers_refresh_loads(void) {
    /* Take a snapshot to avoid holding the lock during I/O */
    pthread_mutex_lock(&g_peers_mutex);
    int     count = g_peer_count;
    char    ips[MAX_PEERS][INET_ADDRSTRLEN];
    uint16_t ports[MAX_PEERS];
    for (int i = 0; i < count; i++) {
        strncpy(ips[i], g_peers[i].ip, INET_ADDRSTRLEN - 1);
        ports[i] = g_peers[i].worker_port;
    }
    pthread_mutex_unlock(&g_peers_mutex);

    for (int i = 0; i < count; i++) {
        int sock = socket(AF_INET, SOCK_STREAM, 0);
        if (sock < 0) continue;

        /* Short timeout — don't block the CLI */
        struct timeval tv = { CONNECT_TIMEOUT_SEC, 0 };
        setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        setsockopt(sock, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

        struct sockaddr_in addr = {0};
        addr.sin_family = AF_INET;
        addr.sin_port   = htons(ports[i]);
        inet_pton(AF_INET, ips[i], &addr.sin_addr);

        if (connect(sock, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
            close(sock); continue;
        }

        /* Send MSG_LOAD_REQUEST (header only, no payload) */
        MsgHeader req;
        req.type        = htonl(MSG_LOAD_REQUEST);
        req.seq         = htonl(next_seq());
        req.payload_len = 0;
        if (send_all(sock, &req, sizeof(req)) < 0) { close(sock); continue; }

        /* Receive MSG_LOAD_REPLY */
        MsgHeader rep;
        LoadPayload lp;
        if (recv_all(sock, &rep, sizeof(rep)) == 0) {
            rep.type        = ntohl(rep.type);
            rep.payload_len = ntohl(rep.payload_len);
            if (rep.type == MSG_LOAD_REPLY &&
                rep.payload_len == sizeof(lp) &&
                recv_all(sock, &lp, sizeof(lp)) == 0) {
                /* lp.load_* are native float — no ntohl needed for float */
                pthread_mutex_lock(&g_peers_mutex);
                for (int j = 0; j < g_peer_count; j++) {
                    if (strcmp(g_peers[j].ip, ips[i]) == 0 &&
                        g_peers[j].worker_port == ports[i]) {
                        g_peers[j].last_load    = lp.load_1min;
                        g_peers[j].active_tasks = ntohl(lp.active_tasks);
                        g_peers[j].last_seen    = time(NULL);
                    }
                }
                pthread_mutex_unlock(&g_peers_mutex);
            }
        }
        close(sock);
    }
}

/* ═══════════════════════════════════════════════════════════════════════════
 * SECTION 6 — UDP DISCOVERY THREADS
 * ═══════════════════════════════════════════════════════════════════════════ */

/*
 * Builds and broadcasts a combined {MsgHeader + DiscoverPayload} UDP datagram
 * every DISCOVERY_INTERVAL seconds on the LAN broadcast address.
 */
static void *discovery_broadcast_thread(void *arg) {
    (void)arg;

    int sock = socket(AF_INET, SOCK_DGRAM, 0);
    if (sock < 0) { perror("udp bcast socket"); return NULL; }

    int yes = 1;
    setsockopt(sock, SOL_SOCKET, SO_BROADCAST, &yes, sizeof(yes));

    /* Packed datagram: header immediately followed by payload */
    struct { MsgHeader hdr; DiscoverPayload dp; } pkt;
    memset(&pkt, 0, sizeof(pkt));
    pkt.hdr.type        = htonl(MSG_DISCOVER);
    pkt.hdr.seq         = 0;
    pkt.hdr.payload_len = htonl(sizeof(DiscoverPayload));
    strncpy(pkt.dp.hostname, g_self_hostname, MAX_HOSTNAME_LEN - 1);
    strncpy(pkt.dp.ip,       g_self_ip,       INET_ADDRSTRLEN  - 1);
    pkt.dp.worker_port = htons(g_worker_port);

    struct sockaddr_in bcast = {0};
    bcast.sin_family      = AF_INET;
    bcast.sin_port        = htons(DISCOVERY_PORT);
    bcast.sin_addr.s_addr = INADDR_BROADCAST;

    while (g_running) {
        pkt.hdr.seq = htonl(next_seq());
        sendto(sock, &pkt, sizeof(pkt), 0,
               (struct sockaddr *)&bcast, sizeof(bcast));
        sleep(DISCOVERY_INTERVAL);
    }
    close(sock);
    return NULL;
}

/*
 * Listens on UDP DISCOVERY_PORT.
 * MSG_DISCOVER  → add peer + send unicast MSG_DISCOVER_REPLY.
 * MSG_DISCOVER_REPLY → add peer.
 */
static void *discovery_listen_thread(void *arg) {
    (void)arg;

    int sock = socket(AF_INET, SOCK_DGRAM, 0);
    if (sock < 0) { perror("udp listen socket"); return NULL; }

    int yes = 1;
    setsockopt(sock, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));
    setsockopt(sock, SOL_SOCKET, SO_REUSEPORT, &yes, sizeof(yes));

    struct sockaddr_in me = {0};
    me.sin_family      = AF_INET;
    me.sin_port        = htons(DISCOVERY_PORT);
    me.sin_addr.s_addr = INADDR_ANY;

    if (bind(sock, (struct sockaddr *)&me, sizeof(me)) < 0) {
        perror("udp bind"); close(sock); return NULL;
    }

    /* Max UDP datagram we care about */
    char buf[sizeof(MsgHeader) + sizeof(DiscoverPayload) + 16];

    while (g_running) {
        struct timeval tv = {1, 0};
        fd_set rfds;
        FD_ZERO(&rfds);
        FD_SET(sock, &rfds);
        if (select(sock + 1, &rfds, NULL, NULL, &tv) <= 0) continue;

        struct sockaddr_in src;
        socklen_t src_len = sizeof(src);
        ssize_t n = recvfrom(sock, buf, sizeof(buf), 0,
                             (struct sockaddr *)&src, &src_len);
        if (n < (ssize_t)sizeof(MsgHeader)) continue;

        MsgHeader *hdr  = (MsgHeader *)buf;
        uint32_t   type = ntohl(hdr->type);
        uint32_t   plen = ntohl(hdr->payload_len);

        if (plen != sizeof(DiscoverPayload)) continue;
        if (n < (ssize_t)(sizeof(MsgHeader) + sizeof(DiscoverPayload))) continue;

        DiscoverPayload *dp = (DiscoverPayload *)(buf + sizeof(MsgHeader));
        uint16_t peer_port  = ntohs(dp->worker_port);

        /* Ignore our own broadcasts */
        if (strcmp(dp->ip, g_self_ip) == 0 && peer_port == g_worker_port)
            continue;

        if (type == MSG_DISCOVER || type == MSG_DISCOVER_REPLY) {
            peers_upsert(dp->ip, peer_port, dp->hostname, -1.0f);

            if (type == MSG_DISCOVER) {
                /* Send a unicast reply so the broadcaster learns about us */
                struct { MsgHeader hdr; DiscoverPayload dp; } rep;
                memset(&rep, 0, sizeof(rep));
                rep.hdr.type        = htonl(MSG_DISCOVER_REPLY);
                rep.hdr.seq         = htonl(next_seq());
                rep.hdr.payload_len = htonl(sizeof(DiscoverPayload));
                strncpy(rep.dp.hostname, g_self_hostname, MAX_HOSTNAME_LEN - 1);
                strncpy(rep.dp.ip,       g_self_ip,       INET_ADDRSTRLEN  - 1);
                rep.dp.worker_port = htons(g_worker_port);

                struct sockaddr_in dst = src;
                dst.sin_port = htons(DISCOVERY_PORT);
                sendto(sock, &rep, sizeof(rep), 0,
                       (struct sockaddr *)&dst, sizeof(dst));
            }
        }
    }
    close(sock);
    return NULL;
}

/* ═══════════════════════════════════════════════════════════════════════════
 * SECTION 7 — TASK EXECUTION ENGINE (Worker Side)
 * ═══════════════════════════════════════════════════════════════════════════ */

/*
 * stream_process_output — reads stdout_pipe and stderr_pipe of a running child
 * and forwards each chunk to conn_fd as MSG_OUTPUT_CHUNK messages.
 * Uses select() so both pipes are multiplexed without blocking.
 */
static void stream_process_output(int conn_fd, int stdout_rfd, int stderr_rfd) {
    int done_out = 0, done_err = 0;
    int maxfd = (stdout_rfd > stderr_rfd ? stdout_rfd : stderr_rfd) + 1;

    while (!done_out || !done_err) {
        fd_set rfds;
        FD_ZERO(&rfds);
        if (!done_out) FD_SET(stdout_rfd, &rfds);
        if (!done_err) FD_SET(stderr_rfd, &rfds);
        struct timeval tv = {10, 0};

        int ready = select(maxfd, &rfds, NULL, NULL, &tv);
        if (ready < 0 && errno == EINTR) continue;
        if (ready <= 0) break;

        for (int is_err = 0; is_err <= 1; is_err++) {
            int pipe_fd = is_err ? stderr_rfd : stdout_rfd;
            int *done   = is_err ? &done_err  : &done_out;
            if (*done || !FD_ISSET(pipe_fd, &rfds)) continue;

            /* Read data chunk */
            char data[CHUNK_SIZE];
            ssize_t n = read(pipe_fd, data, sizeof(data));
            if (n <= 0) { *done = 1; continue; }

            /* Build OutputChunk payload — only send as many data bytes as read */
            OutputChunk oc;
            oc.is_stderr = htonl((uint32_t)is_err);
            oc.data_len  = htonl((uint32_t)n);
            memcpy(oc.data, data, (size_t)n);

            size_t pay_sz = offsetof(OutputChunk, data) + (size_t)n;
            MsgHeader mhdr;
            mhdr.type        = htonl(MSG_OUTPUT_CHUNK);
            mhdr.seq         = htonl(next_seq());
            mhdr.payload_len = htonl((uint32_t)pay_sz);
            send_all(conn_fd, &mhdr, sizeof(mhdr));
            send_all(conn_fd, &oc, pay_sz);
        }
    }
}

/*
 * send_banner — pushes a stylised status line to the remote terminal
 * as an MSG_OUTPUT_CHUNK (stdout channel).
 */
static void send_banner(int conn_fd, const char *text) {
    char line[256];
    int  n = snprintf(line, sizeof(line), C_YELLOW "[*]" C_RESET " %s\n", text);
    OutputChunk oc;
    oc.is_stderr = 0;
    oc.data_len  = htonl((uint32_t)n);
    memcpy(oc.data, line, (size_t)n);
    size_t pay_sz = offsetof(OutputChunk, data) + (size_t)n;
    MsgHeader mhdr;
    mhdr.type        = htonl(MSG_OUTPUT_CHUNK);
    mhdr.seq         = htonl(next_seq());
    mhdr.payload_len = htonl((uint32_t)pay_sz);
    send_all(conn_fd, &mhdr, sizeof(mhdr));
    send_all(conn_fd, &oc, pay_sz);
}

/*
 * finish_task — send MSG_TASK_DONE to the remote client.
 */
static void finish_task(int conn_fd, int exit_code, const char *msg) {
    TaskDonePayload tdp;
    memset(&tdp, 0, sizeof(tdp));
    tdp.exit_code = htonl(exit_code);
    strncpy(tdp.message, msg, sizeof(tdp.message) - 1);
    send_msg(conn_fd, MSG_TASK_DONE, next_seq(), &tdp, sizeof(tdp));
}

/* ── CMD Task ─────────────────────────────────────────────────────────────── */
static void handle_cmd_task(int conn_fd, const char *cmd) {
    printf(C_CYAN "[Worker]" C_RESET " Executing command: %s\n", cmd);
    fflush(stdout);

    int out_pipe[2], err_pipe[2];
    if (pipe(out_pipe) < 0 || pipe(err_pipe) < 0) {
        finish_task(conn_fd, -1, "pipe() failed"); return;
    }

    pid_t pid = fork();
    if (pid < 0) {
        close(out_pipe[0]); close(out_pipe[1]);
        close(err_pipe[0]); close(err_pipe[1]);
        finish_task(conn_fd, -1, "fork() failed"); return;
    }

    if (pid == 0) {
        /* ── Child ── */
        close(out_pipe[0]); close(err_pipe[0]);
        dup2(out_pipe[1], STDOUT_FILENO);
        dup2(err_pipe[1], STDERR_FILENO);
        close(out_pipe[1]); close(err_pipe[1]);
        execl("/bin/sh", "sh", "-c", cmd, (char *)NULL);
        _exit(127);
    }

    /* ── Parent ── */
    close(out_pipe[1]); close(err_pipe[1]);
    stream_process_output(conn_fd, out_pipe[0], err_pipe[0]);
    close(out_pipe[0]); close(err_pipe[0]);

    int status = 0;
    waitpid(pid, &status, 0);
    int code = WIFEXITED(status) ? WEXITSTATUS(status) : -1;

    char msg[64];
    snprintf(msg, sizeof(msg), "command exited with code %d", code);
    finish_task(conn_fd, code, msg);
    printf(C_DIM "[Worker]" C_RESET " Command done (exit=%d): %s\n", code, cmd);
}

/* ── FILE Task (.c compile + run) ─────────────────────────────────────────── */
static void handle_file_task(int conn_fd, const FileTaskPayload *ftp,
                               uint64_t filesize) {
    /* Build a unique per-task working directory */
    char task_id[32], task_dir[256], src_path[512], bin_path[512];
    snprintf(task_id, sizeof(task_id), "%ld_%d",
             (long)time(NULL), (int)getpid());
    make_task_dir(task_dir, sizeof(task_dir), task_id);
    snprintf(src_path, sizeof(src_path), "%s/%s", task_dir, ftp->filename);
    snprintf(bin_path, sizeof(bin_path), "%s/task_binary", task_dir);

    /* ── Phase 1: receive file data ── */
    {
        char banner[128];
        snprintf(banner, sizeof(banner),
                 "Receiving %s (%llu bytes) …",
                 ftp->filename, (unsigned long long)filesize);
        send_banner(conn_fd, banner);
    }

    FILE *fp = fopen(src_path, "wb");
    if (!fp) {
        finish_task(conn_fd, -1, "cannot create source file"); return;
    }

    uint64_t remaining = filesize;
    char data_buf[CHUNK_SIZE];
    int  recv_ok = 1;

    while (remaining > 0) {
        MsgHeader dhdr;
        if (recv_all(conn_fd, &dhdr, sizeof(dhdr)) < 0) { recv_ok = 0; break; }
        dhdr.type        = ntohl(dhdr.type);
        dhdr.payload_len = ntohl(dhdr.payload_len);

        if (dhdr.type == MSG_FILE_END) break;
        if (dhdr.type != MSG_FILE_DATA) { recv_ok = 0; break; }

        uint32_t chunk_sz = dhdr.payload_len;
        while (chunk_sz > 0) {
            uint32_t rd = chunk_sz < CHUNK_SIZE ? chunk_sz : CHUNK_SIZE;
            if (recv_all(conn_fd, data_buf, rd) < 0) { recv_ok = 0; break; }
            fwrite(data_buf, 1, rd, fp);
            chunk_sz  -= rd;
            remaining -= rd;
        }
        if (!recv_ok) break;
    }
    fclose(fp);

    if (!recv_ok) {
        finish_task(conn_fd, -1, "file receive error"); goto cleanup;
    }

    /* ── Phase 2: compile ── */
    send_banner(conn_fd, "Compiling with gcc …");

    char compile_cmd[1024];
    snprintf(compile_cmd, sizeof(compile_cmd),
             "gcc -o '%s' '%s' %s",
             bin_path, src_path,
             ftp->compile_flags[0] ? ftp->compile_flags : "");

    printf(C_CYAN "[Worker]" C_RESET " Compiling: %s\n", compile_cmd);

    int co[2], ce[2];
    if (pipe(co) < 0 || pipe(ce) < 0) {
        finish_task(conn_fd, -1, "pipe() failed in compile"); goto cleanup;
    }
    pid_t cpid = fork();
    if (cpid == 0) {
        close(co[0]); close(ce[0]);
        dup2(co[1], STDOUT_FILENO); dup2(ce[1], STDERR_FILENO);
        close(co[1]); close(ce[1]);
        execl("/bin/sh", "sh", "-c", compile_cmd, (char *)NULL);
        _exit(1);
    }
    close(co[1]); close(ce[1]);
    stream_process_output(conn_fd, co[0], ce[0]);
    close(co[0]); close(ce[0]);

    int cstatus = 0;
    waitpid(cpid, &cstatus, 0);
    if (!WIFEXITED(cstatus) || WEXITSTATUS(cstatus) != 0) {
        finish_task(conn_fd, -1, "compilation failed");
        printf(C_RED "[Worker]" C_RESET " Compilation FAILED: %s\n", src_path);
        goto cleanup;
    }
    send_banner(conn_fd, "Compilation successful. Running …");
    printf(C_GREEN "[Worker]" C_RESET " Compiled OK, running binary\n");

    /* ── Phase 3: run ── */
    char run_cmd[1024];
    snprintf(run_cmd, sizeof(run_cmd), "'%s' %s",
             bin_path,
             ftp->run_args[0] ? ftp->run_args : "");

    int ro[2], re[2];
    if (pipe(ro) < 0 || pipe(re) < 0) {
        finish_task(conn_fd, -1, "pipe() failed in run"); goto cleanup;
    }
    pid_t rpid = fork();
    if (rpid == 0) {
        close(ro[0]); close(re[0]);
        dup2(ro[1], STDOUT_FILENO); dup2(re[1], STDERR_FILENO);
        close(ro[1]); close(re[1]);
        execl("/bin/sh", "sh", "-c", run_cmd, (char *)NULL);
        _exit(1);
    }
    close(ro[1]); close(re[1]);
    stream_process_output(conn_fd, ro[0], re[0]);
    close(ro[0]); close(re[0]);

    int rstatus = 0;
    waitpid(rpid, &rstatus, 0);
    int rcode = WIFEXITED(rstatus) ? WEXITSTATUS(rstatus) : -1;

    {
        char msg[64];
        snprintf(msg, sizeof(msg), "program exited with code %d", rcode);
        finish_task(conn_fd, rcode, msg);
        printf(C_DIM "[Worker]" C_RESET " Task done (exit=%d): %s\n",
               rcode, ftp->filename);
    }

cleanup:
    {
        char rm[512];
        snprintf(rm, sizeof(rm), "rm -rf '%s'", task_dir);
        if (system(rm) != 0)   /* best-effort cleanup */
            fprintf(stderr, "[Worker] Warning: cleanup failed for %s\n", task_dir);
    }
}

/* ═══════════════════════════════════════════════════════════════════════════
 * SECTION 8 — TCP WORKER DAEMON
 * ═══════════════════════════════════════════════════════════════════════════ */

typedef struct { int fd; } ConnArg;

static void *handle_connection(void *arg) {
    ConnArg *ca   = (ConnArg *)arg;
    int conn_fd   = ca->fd;
    free(ca);

    /* Receive the first message header */
    MsgHeader hdr;
    char payload_buf[sizeof(FileTaskPayload) + 8];

    if (recv_all(conn_fd, &hdr, sizeof(hdr)) < 0) goto done;
    hdr.type        = ntohl(hdr.type);
    hdr.seq         = ntohl(hdr.seq);
    hdr.payload_len = ntohl(hdr.payload_len);

    switch ((MsgType)hdr.type) {

    /* ── Load query ──────────────────────────────────────────────────────── */
    case MSG_LOAD_REQUEST: {
        LoadPayload lp;
        memset(&lp, 0, sizeof(lp));
        float l = get_load_1min();
        lp.load_1min    = l;
        lp.load_5min    = l;
        lp.load_15min   = l;
        lp.active_tasks = htonl(g_active_tasks);
        send_msg(conn_fd, MSG_LOAD_REPLY, next_seq(), &lp, sizeof(lp));
        break;
    }

    /* ── Shell command task ──────────────────────────────────────────────── */
    case MSG_TASK_CMD: {
        if (hdr.payload_len == 0 || hdr.payload_len >= sizeof(payload_buf))
            goto done;
        if (recv_all(conn_fd, payload_buf, hdr.payload_len) < 0) goto done;
        payload_buf[hdr.payload_len] = '\0';
        CmdPayload *cp = (CmdPayload *)payload_buf;

        pthread_mutex_lock(&g_tasks_mutex);
        g_active_tasks++;
        pthread_mutex_unlock(&g_tasks_mutex);

        handle_cmd_task(conn_fd, cp->command);

        pthread_mutex_lock(&g_tasks_mutex);
        g_active_tasks--;
        pthread_mutex_unlock(&g_tasks_mutex);
        break;
    }

    /* ── C source file task ──────────────────────────────────────────────── */
    case MSG_TASK_FILE: {
        if (hdr.payload_len != sizeof(FileTaskPayload)) goto done;
        if (recv_all(conn_fd, payload_buf, sizeof(FileTaskPayload)) < 0)
            goto done;
        FileTaskPayload *ftp = (FileTaskPayload *)payload_buf;
        uint64_t fsize_net;
        memcpy(&fsize_net, &ftp->filesize, sizeof(fsize_net));
        uint64_t fsize = p2p_ntoh64(fsize_net);

        pthread_mutex_lock(&g_tasks_mutex);
        g_active_tasks++;
        pthread_mutex_unlock(&g_tasks_mutex);

        handle_file_task(conn_fd, ftp, fsize);

        pthread_mutex_lock(&g_tasks_mutex);
        g_active_tasks--;
        pthread_mutex_unlock(&g_tasks_mutex);
        break;
    }

    /* ── Ping / liveness ─────────────────────────────────────────────────── */
    case MSG_PING:
        send_msg(conn_fd, MSG_PONG, next_seq(), NULL, 0);
        break;

    default:
        fprintf(stderr, "[Worker] Unknown message type 0x%02X\n", hdr.type);
        break;
    }

done:
    close(conn_fd);
    return NULL;
}

static void *tcp_server_thread(void *arg) {
    (void)arg;

    int srv = socket(AF_INET, SOCK_STREAM, 0);
    if (srv < 0) { perror("tcp server socket"); return NULL; }

    int yes = 1;
    setsockopt(srv, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));
    setsockopt(srv, SOL_SOCKET, SO_REUSEPORT, &yes, sizeof(yes));

    struct sockaddr_in addr = {0};
    addr.sin_family      = AF_INET;
    addr.sin_port        = htons(g_worker_port);
    addr.sin_addr.s_addr = INADDR_ANY;

    if (bind(srv, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("tcp bind"); close(srv); return NULL;
    }
    listen(srv, BACKLOG);

    printf(C_GREEN "[Worker]" C_RESET
           " TCP daemon online — port " C_BOLD "%d" C_RESET "\n",
           g_worker_port);
    fflush(stdout);

    while (g_running) {
        /* select() so we can check g_running periodically */
        fd_set rfds;
        FD_ZERO(&rfds);
        FD_SET(srv, &rfds);
        struct timeval tv = {1, 0};
        if (select(srv + 1, &rfds, NULL, NULL, &tv) <= 0) continue;

        struct sockaddr_in cli;
        socklen_t cli_len = sizeof(cli);
        int conn = accept(srv, (struct sockaddr *)&cli, &cli_len);
        if (conn < 0) continue;

        ConnArg *ca = malloc(sizeof(ConnArg));
        if (!ca) { close(conn); continue; }
        ca->fd = conn;

        pthread_t t;
        pthread_attr_t attr;
        pthread_attr_init(&attr);
        pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
        pthread_create(&t, &attr, handle_connection, ca);
        pthread_attr_destroy(&attr);
    }
    close(srv);
    return NULL;
}

/* ═══════════════════════════════════════════════════════════════════════════
 * SECTION 9 — CLIENT INTERFACE (task dispatch helpers)
 * ═══════════════════════════════════════════════════════════════════════════ */

static int connect_to_peer(const char *ip, uint16_t port) {
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) return -1;

    struct timeval tv = { CONNECT_TIMEOUT_SEC, 0 };
    setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    setsockopt(sock, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

    struct sockaddr_in addr = {0};
    addr.sin_family = AF_INET;
    addr.sin_port   = htons(port);
    inet_pton(AF_INET, ip, &addr.sin_addr);

    if (connect(sock, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        close(sock); return -1;
    }
    return sock;
}

/*
 * receive_output_stream — reads MSG_OUTPUT_CHUNK messages and writes them
 * to the local terminal until MSG_TASK_DONE is received.
 * Returns the remote exit code.
 */
static int receive_output_stream(int sock) {
    int exit_code = -1;
    while (1) {
        MsgHeader hdr;
        if (recv_all(sock, &hdr, sizeof(hdr)) < 0) break;
        hdr.type        = ntohl(hdr.type);
        hdr.payload_len = ntohl(hdr.payload_len);

        if ((MsgType)hdr.type == MSG_TASK_DONE) {
            if (hdr.payload_len >= sizeof(TaskDonePayload)) {
                TaskDonePayload tdp;
                recv_all(sock, &tdp, sizeof(tdp));
                exit_code = (int)(int32_t)ntohl((uint32_t)tdp.exit_code);
                printf(C_BOLD "\n── Task Complete " C_RESET
                       "── exit code: " C_CYAN "%d" C_RESET
                       " ── %s\n", exit_code, tdp.message);
            }
            break;
        }
        if ((MsgType)hdr.type == MSG_OUTPUT_CHUNK) {
            /* Read only the fixed-size header part of OutputChunk */
            uint32_t is_err_net, dlen_net;
            if (recv_all(sock, &is_err_net, sizeof(uint32_t)) < 0) break;
            if (recv_all(sock, &dlen_net,   sizeof(uint32_t)) < 0) break;
            uint32_t is_err = ntohl(is_err_net);
            uint32_t dlen   = ntohl(dlen_net);
            if (dlen > CHUNK_SIZE) break;

            char data[CHUNK_SIZE + 1];
            if (recv_all(sock, data, dlen) < 0) break;
            data[dlen] = '\0';

            /* Route to correct local stream */
            if (is_err) fwrite(data, 1, dlen, stderr);
            else        fwrite(data, 1, dlen, stdout);
            fflush(stdout);
        }
    }
    return exit_code;
}

/* Send a shell command to a remote peer and stream output locally */
static void client_run_remote_cmd(const char *ip, uint16_t port,
                                   const char *cmd) {
    printf(C_CYAN "[Client]" C_RESET " → " C_BOLD "%s:%d" C_RESET
           "  command: " C_YELLOW "%s" C_RESET "\n", ip, port, cmd);
    fflush(stdout);

    int sock = connect_to_peer(ip, port);
    if (sock < 0) { perror("connect"); return; }

    CmdPayload cp;
    memset(&cp, 0, sizeof(cp));
    strncpy(cp.command, cmd, MAX_CMD_LEN - 1);

    if (send_msg(sock, MSG_TASK_CMD, next_seq(), &cp, sizeof(cp)) < 0) {
        fprintf(stderr, "send failed\n"); close(sock); return;
    }
    receive_output_stream(sock);
    close(sock);
}

/*
 * Send a .c source file to a remote peer for compilation + execution.
 * compile_flags: optional gcc flags (e.g. "-lm -O2"), may be NULL.
 * run_args:      optional argv string passed to the binary, may be NULL.
 */
static void client_run_remote_file(const char *ip, uint16_t port,
                                    const char *filepath,
                                    const char *compile_flags,
                                    const char *run_args) {
    struct stat st;
    if (stat(filepath, &st) < 0) { perror("stat"); return; }
    uint64_t fsize = (uint64_t)st.st_size;

    FILE *fp = fopen(filepath, "rb");
    if (!fp) { perror("fopen"); return; }

    printf(C_CYAN "[Client]" C_RESET " → " C_BOLD "%s:%d" C_RESET
           "  file: " C_YELLOW "%s" C_RESET " (%llu bytes)\n",
           ip, port, filepath, (unsigned long long)fsize);
    fflush(stdout);

    int sock = connect_to_peer(ip, port);
    if (sock < 0) { perror("connect"); fclose(fp); return; }

    /* Extract base filename */
    const char *fname = strrchr(filepath, '/');
    fname = fname ? fname + 1 : filepath;

    /* Build and send FileTaskPayload */
    FileTaskPayload ftp;
    memset(&ftp, 0, sizeof(ftp));
    strncpy(ftp.filename, fname, MAX_FILENAME_LEN - 1);
    uint64_t fsize_net = p2p_hton64(fsize);
    memcpy(&ftp.filesize, &fsize_net, sizeof(fsize_net));
    if (compile_flags) strncpy(ftp.compile_flags, compile_flags, 255);
    if (run_args)      strncpy(ftp.run_args,      run_args,      511);

    if (send_msg(sock, MSG_TASK_FILE, next_seq(), &ftp, sizeof(ftp)) < 0)
        goto fail;

    /* Send file data in CHUNK_SIZE slices */
    char buf[CHUNK_SIZE];
    uint64_t sent = 0;
    while (sent < fsize) {
        size_t toread = (fsize - sent) < CHUNK_SIZE
                        ? (size_t)(fsize - sent) : CHUNK_SIZE;
        size_t nread = fread(buf, 1, toread, fp);
        if (nread == 0) break;

        MsgHeader dhdr;
        dhdr.type        = htonl(MSG_FILE_DATA);
        dhdr.seq         = htonl(next_seq());
        dhdr.payload_len = htonl((uint32_t)nread);
        if (send_all(sock, &dhdr, sizeof(dhdr)) < 0) goto fail;
        if (send_all(sock, buf, nread) < 0) goto fail;
        sent += nread;
    }

    /* Signal end of file */
    {
        MsgHeader ehdr;
        ehdr.type        = htonl(MSG_FILE_END);
        ehdr.seq         = htonl(next_seq());
        ehdr.payload_len = 0;
        send_all(sock, &ehdr, sizeof(ehdr));
    }

    fclose(fp); fp = NULL;
    receive_output_stream(sock);
    close(sock);
    return;

fail:
    if (fp) fclose(fp);
    close(sock);
    fprintf(stderr, C_RED "[Client]" C_RESET " Connection error during file send\n");
}

/* ── Local execution (no peer involved) ─────────────────────────────────── */
static void run_locally(const char *cmd) {
    printf(C_GREEN "[Local]" C_RESET " Running: %s\n", cmd);
    fflush(stdout);

    int out[2], err[2];
    if (pipe(out) < 0 || pipe(err) < 0) { (void)system(cmd); return; }

    pid_t pid = fork();
    if (pid == 0) {
        close(out[0]); close(err[0]);
        dup2(out[1], STDOUT_FILENO);
        dup2(err[1], STDERR_FILENO);
        close(out[1]); close(err[1]);
        execl("/bin/sh", "sh", "-c", cmd, (char *)NULL);
        _exit(127);
    }
    close(out[1]); close(err[1]);

    char buf[4096];
    int done_o = 0, done_e = 0;
    int maxfd = (out[0] > err[0] ? out[0] : err[0]) + 1;
    while (!done_o || !done_e) {
        fd_set rfds;
        FD_ZERO(&rfds);
        if (!done_o) FD_SET(out[0], &rfds);
        if (!done_e) FD_SET(err[0], &rfds);
        struct timeval tv = {10, 0};
        if (select(maxfd, &rfds, NULL, NULL, &tv) <= 0) break;
        if (!done_o && FD_ISSET(out[0], &rfds)) {
            ssize_t n = read(out[0], buf, sizeof(buf));
            if (n <= 0) done_o = 1; else fwrite(buf, 1, (size_t)n, stdout);
        }
        if (!done_e && FD_ISSET(err[0], &rfds)) {
            ssize_t n = read(err[0], buf, sizeof(buf));
            if (n <= 0) done_e = 1; else fwrite(buf, 1, (size_t)n, stderr);
        }
    }
    fflush(stdout);
    close(out[0]); close(err[0]);

    int status = 0;
    waitpid(pid, &status, 0);
    int code = WIFEXITED(status) ? WEXITSTATUS(status) : -1;
    printf(C_BOLD "\n── Local Task Complete" C_RESET
           " ── exit code: " C_CYAN "%d" C_RESET "\n", code);
}

/* ── Local compile + run ─────────────────────────────────────────────────── */
static void compile_and_run_locally(const char *filepath,
                                     const char *compile_flags,
                                     const char *run_args) {
    struct stat st;
    if (stat(filepath, &st) < 0) { perror("stat"); return; }

    char bin_path[512];
    snprintf(bin_path, sizeof(bin_path),
             "%s/p2p_local_%ld", TASK_TMP_DIR, (long)time(NULL));

    char compile_cmd[1024];
    snprintf(compile_cmd, sizeof(compile_cmd), "gcc -o '%s' '%s' %s",
             bin_path, filepath, compile_flags ? compile_flags : "");

    printf(C_GREEN "[Local]" C_RESET " Compiling: %s\n", compile_cmd);
    fflush(stdout);

    if (system(compile_cmd) != 0) {
        printf(C_RED "[Local]" C_RESET " Compilation failed.\n"); return;
    }
    printf(C_GREEN "[Local]" C_RESET " Running: %s %s\n",
           bin_path, run_args ? run_args : "");

    char run_cmd[1024];
    snprintf(run_cmd, sizeof(run_cmd), "'%s' %s",
             bin_path, run_args ? run_args : "");
    run_locally(run_cmd);

    remove(bin_path);
}

/* ═══════════════════════════════════════════════════════════════════════════
 * SECTION 10 — PEER CLEANUP & REFRESH THREAD
 * ═══════════════════════════════════════════════════════════════════════════ */
static void *peer_cleanup_thread(void *arg) {
    (void)arg;
    while (g_running) {
        sleep(PEER_TIMEOUT / 2);
        peers_cleanup();
    }
    return NULL;
}

/* ═══════════════════════════════════════════════════════════════════════════
 * SECTION 11 — CLI HELPERS
 * ═══════════════════════════════════════════════════════════════════════════ */

static void print_banner(void) {
    printf(C_BOLD C_CYAN
           "╔══════════════════════════════════════════════════╗\n"
           "║    P2P Distributed Task Execution Node  v1.0    ║\n"
           "╠══════════════════════════════════════════════════╣\n" C_RESET);
    printf(C_BOLD "║" C_RESET " Hostname : %-38s" C_BOLD "║\n" C_RESET,
           g_self_hostname);
    printf(C_BOLD "║" C_RESET " IP       : %-38s" C_BOLD "║\n" C_RESET,
           g_self_ip);
    printf(C_BOLD "║" C_RESET " TCP Port : %-38d" C_BOLD "║\n" C_RESET,
           g_worker_port);
    printf(C_BOLD "║" C_RESET " UDP Disc : %-38d" C_BOLD "║\n" C_RESET,
           DISCOVERY_PORT);
    printf(C_BOLD C_CYAN
           "╚══════════════════════════════════════════════════╝\n\n"
           C_RESET);
}

static void print_help(void) {
    printf(C_BOLD "Available commands:\n" C_RESET);
    printf("  " C_CYAN "peers" C_RESET
           "                          List all discovered peers\n");
    printf("  " C_CYAN "load" C_RESET
           "                           Refresh & show peer CPU loads\n");
    printf("  " C_CYAN "status" C_RESET
           "                         Show this node's own status\n");
    printf("  " C_CYAN "run" C_RESET " <cmd>"
           "                     Route shell command to best peer\n");
    printf("  " C_CYAN "runlocal" C_RESET " <cmd>"
           "               Force local shell command execution\n");
    printf("  " C_CYAN "send" C_RESET " <file.c> [flags] [-- args]"
           "  Compile & run .c on best peer\n");
    printf("  " C_CYAN "sendlocal" C_RESET " <file.c> [flags]"
           "       Force local compile & run\n");
    printf("  " C_CYAN "help" C_RESET
           "                           Show this help\n");
    printf("  " C_CYAN "quit" C_RESET
           "                           Shutdown this node\n\n");
    printf(C_DIM "  send syntax: send path/to/prog.c [-lm -O2] [-- arg1 arg2]\n"
           C_RESET);
}

static void print_peers(void) {
    pthread_mutex_lock(&g_peers_mutex);
    if (g_peer_count == 0) {
        printf(C_YELLOW "  No peers discovered yet. "
               "(Waiting for UDP broadcasts…)\n" C_RESET);
    } else {
        printf(C_BOLD "  %-22s %-16s %-6s %-8s %-6s %s\n" C_RESET,
               "HOSTNAME", "IP", "PORT", "LOAD", "TASKS", "LAST SEEN");
        printf(C_DIM "  %-22s %-16s %-6s %-8s %-6s %s\n" C_RESET,
               "────────────────────", "──────────────", "────",
               "──────", "─────", "─────────");
        time_t now = time(NULL);
        for (int i = 0; i < g_peer_count; i++) {
            float load = g_peers[i].last_load;
            const char *load_col = load < 1.0f ? C_GREEN
                                 : load < 2.0f ? C_YELLOW : C_RED;
            printf("  %-22s %-16s %-6d %s%-8.2f%s %-6u %lds ago\n",
                   g_peers[i].hostname, g_peers[i].ip,
                   g_peers[i].worker_port,
                   load_col, load, C_RESET,
                   g_peers[i].active_tasks,
                   (long)(now - g_peers[i].last_seen));
        }
    }
    pthread_mutex_unlock(&g_peers_mutex);
}

static void print_status(void) {
    float load = get_load_1min();
    const char *col = load < 1.0f ? C_GREEN : load < 2.0f ? C_YELLOW : C_RED;
    printf("  Self: " C_BOLD "%s" C_RESET " (%s:%d)  load=" C_BOLD "%s%.2f%s"
           C_RESET "  active_tasks=%u\n",
           g_self_hostname, g_self_ip, g_worker_port,
           col, load, C_RESET, g_active_tasks);
}

/* ═══════════════════════════════════════════════════════════════════════════
 * SECTION 12 — SIGNAL HANDLER & MAIN
 * ═══════════════════════════════════════════════════════════════════════════ */

static void sigint_handler(int sig) {
    (void)sig;
    g_running = 0;
    printf("\n" C_YELLOW "[!]" C_RESET " Shutting down…\n");
}

int main(int argc, char *argv[]) {
    signal(SIGINT,  sigint_handler);
    signal(SIGPIPE, SIG_IGN);  /* don't die on broken TCP pipes */

    /* ── Parse arguments ── */
    if (argc >= 2) g_worker_port = (uint16_t)atoi(argv[1]);
    if (argc >= 3) strncpy(g_self_ip, argv[2], INET_ADDRSTRLEN - 1);
    else           get_local_ip(g_self_ip, INET_ADDRSTRLEN);

    gethostname(g_self_hostname, MAX_HOSTNAME_LEN - 1);
    mkdir(TASK_TMP_DIR, 0755);

    print_banner();

    /* ── Launch background threads ── */
    pthread_t t_bcast, t_disc, t_tcp, t_clean;
    pthread_create(&t_bcast, NULL, discovery_broadcast_thread, NULL);
    pthread_create(&t_disc,  NULL, discovery_listen_thread,    NULL);
    pthread_create(&t_tcp,   NULL, tcp_server_thread,          NULL);
    pthread_create(&t_clean, NULL, peer_cleanup_thread,        NULL);

    /* Small pause so the worker prints before the prompt */
    usleep(200 * 1000);
    print_help();

    /* ═══════════════════════════════════════════════════════════════════════
     * INTERACTIVE CLI LOOP
     * ═══════════════════════════════════════════════════════════════════════ */
    char line[MAX_CMD_LEN + 128];
    while (g_running) {
        printf(C_BOLD C_MAGENTA "p2p" C_RESET "> ");
        fflush(stdout);

        if (!fgets(line, sizeof(line), stdin)) break;
        line[strcspn(line, "\n")] = '\0';
        if (line[0] == '\0') continue;

        /* ── quit ─────────────────────────────────────────────────────── */
        if (!strcmp(line, "quit") || !strcmp(line, "exit")) {
            g_running = 0;
            break;

        /* ── help ─────────────────────────────────────────────────────── */
        } else if (!strcmp(line, "help")) {
            print_help();

        /* ── peers ────────────────────────────────────────────────────── */
        } else if (!strcmp(line, "peers")) {
            print_peers();

        /* ── status ───────────────────────────────────────────────────── */
        } else if (!strcmp(line, "status")) {
            print_status();
            print_peers();

        /* ── load ─────────────────────────────────────────────────────── */
        } else if (!strcmp(line, "load")) {
            printf(C_DIM "Querying peer loads…\n" C_RESET);
            peers_refresh_loads();
            print_status();
            print_peers();

        /* ── runlocal <cmd> ───────────────────────────────────────────── */
        } else if (!strncmp(line, "runlocal ", 9)) {
            run_locally(line + 9);

        /* ── run <cmd> — route to best peer ──────────────────────────── */
        } else if (!strncmp(line, "run ", 4)) {
            const char *cmd = line + 4;
            printf(C_DIM "Refreshing peer loads before dispatch…\n" C_RESET);
            peers_refresh_loads();

            float self_load = get_load_1min();
            int   best      = peers_best();

            pthread_mutex_lock(&g_peers_mutex);
            int    use_remote  = 0;
            char   peer_ip[INET_ADDRSTRLEN];
            uint16_t peer_port = 0;
            float  peer_load   = 0.0f;

            if (best >= 0 && g_peers[best].last_load < self_load) {
                use_remote = 1;
                strncpy(peer_ip, g_peers[best].ip, INET_ADDRSTRLEN - 1);
                peer_port  = g_peers[best].worker_port;
                peer_load  = g_peers[best].last_load;
            }
            pthread_mutex_unlock(&g_peers_mutex);

            if (use_remote) {
                printf(C_GREEN "[LB]" C_RESET
                       " Peer " C_BOLD "%s:%d" C_RESET
                       " (load=%.2f) < self (load=%.2f) → routing remote\n",
                       peer_ip, peer_port, peer_load, self_load);
                client_run_remote_cmd(peer_ip, peer_port, cmd);
            } else {
                printf(C_GREEN "[LB]" C_RESET
                       " Self is least-loaded (load=%.2f) → running locally\n",
                       self_load);
                run_locally(cmd);
            }

        /* ── sendlocal <file.c> [flags] ───────────────────────────────── */
        } else if (!strncmp(line, "sendlocal ", 10)) {
            char  filepath[512]  = {0};
            char  cflags[256]    = {0};
            char *rest  = line + 10;
            char *space = strchr(rest, ' ');
            if (space) {
                strncpy(filepath, rest, (size_t)(space - rest));
                strncpy(cflags, space + 1, sizeof(cflags) - 1);
            } else {
                strncpy(filepath, rest, sizeof(filepath) - 1);
            }
            compile_and_run_locally(filepath,
                                    cflags[0] ? cflags : NULL, NULL);

        /* ── send <file.c> [flags] [-- run_args] ─────────────────────── */
        } else if (!strncmp(line, "send ", 5)) {
            char  filepath[512] = {0};
            char  cflags[256]   = {0};
            char  run_args[512] = {0};
            char *rest = line + 5;

            /* Tokenise: send  <path>  [cflags]  [-- run_args] */
            char *sp = strchr(rest, ' ');
            if (sp) {
                strncpy(filepath, rest, (size_t)(sp - rest));
                char *rp = sp + 1;
                char *dashdash = strstr(rp, " -- ");
                if (dashdash) {
                    strncpy(cflags,   rp, (size_t)(dashdash - rp));
                    strncpy(run_args, dashdash + 4, sizeof(run_args) - 1);
                } else {
                    strncpy(cflags, rp, sizeof(cflags) - 1);
                }
            } else {
                strncpy(filepath, rest, sizeof(filepath) - 1);
            }

            printf(C_DIM "Refreshing peer loads before dispatch…\n" C_RESET);
            peers_refresh_loads();

            float    self_load = get_load_1min();
            int      best      = peers_best();

            pthread_mutex_lock(&g_peers_mutex);
            int      use_remote = 0;
            char     peer_ip[INET_ADDRSTRLEN];
            uint16_t peer_port  = 0;
            float    peer_load  = 0.0f;

            if (best >= 0 && g_peers[best].last_load < self_load) {
                use_remote = 1;
                strncpy(peer_ip, g_peers[best].ip, INET_ADDRSTRLEN - 1);
                peer_port  = g_peers[best].worker_port;
                peer_load  = g_peers[best].last_load;
            }
            pthread_mutex_unlock(&g_peers_mutex);

            if (use_remote) {
                printf(C_GREEN "[LB]" C_RESET
                       " Routing to peer " C_BOLD "%s:%d" C_RESET
                       " (load=%.2f) < self (load=%.2f)\n",
                       peer_ip, peer_port, peer_load, self_load);
                client_run_remote_file(peer_ip, peer_port, filepath,
                                       cflags[0]    ? cflags    : NULL,
                                       run_args[0]  ? run_args  : NULL);
            } else {
                printf(C_GREEN "[LB]" C_RESET
                       " Self is least-loaded (load=%.2f) → compiling locally\n",
                       self_load);
                compile_and_run_locally(filepath,
                                        cflags[0]   ? cflags   : NULL,
                                        run_args[0] ? run_args : NULL);
            }

        } else {
            printf(C_RED "Unknown command." C_RESET
                   " Type 'help' for the command list.\n");
        }
    }

    /* ── Shutdown ── */
    g_running = 0;
    pthread_join(t_bcast, NULL);
    pthread_join(t_disc,  NULL);
    pthread_join(t_tcp,   NULL);
    pthread_join(t_clean, NULL);
    printf(C_CYAN "Goodbye.\n" C_RESET);
    return 0;
}
