/*
 * protocol.h — P2P Distributed Task Execution System
 *              Shared wire-protocol definitions
 *
 * All multi-byte integers are sent in network byte order (big-endian).
 * Every TCP exchange begins with a MsgHeader, followed by payload_len bytes.
 * UDP datagrams carry a MsgHeader + payload in a single sendto() call.
 */

#ifndef PROTOCOL_H
#define PROTOCOL_H

#include <stdint.h>
#include <stddef.h>
#include <netinet/in.h>
#include <sys/socket.h>

/* ── Port & Sizing Constants ─────────────────────────────────────────────── */
#define DISCOVERY_PORT       9999   /* UDP: peer announce / reply              */
#define WORKER_PORT_DEFAULT  10000  /* TCP: task execution (overridden by argv)*/
#define MAX_PEERS            32     /* max entries in runtime peer table        */
#define MAX_HOSTNAME_LEN     64
#define MAX_CMD_LEN          2048
#define MAX_FILENAME_LEN     256
#define CHUNK_SIZE           4096   /* I/O chunk for streaming & file transfer  */
#define DISCOVERY_INTERVAL   5      /* seconds between UDP beacon broadcasts    */
#define PEER_TIMEOUT         30     /* seconds before a silent peer is evicted  */
#define CONNECT_TIMEOUT_SEC  5      /* TCP connect/recv timeout                 */

/* ── Message Type Identifiers ────────────────────────────────────────────── */
typedef enum {
    MSG_DISCOVER        = 0x01, /* UDP bcast: "I exist at IP:port"            */
    MSG_DISCOVER_REPLY  = 0x02, /* UDP ucast: "I heard you, I exist too"      */
    MSG_LOAD_REQUEST    = 0x03, /* TCP: "report your current CPU load"         */
    MSG_LOAD_REPLY      = 0x04, /* TCP: load_1min + active task count          */
    MSG_TASK_CMD        = 0x05, /* TCP: run a shell command, stream output     */
    MSG_TASK_FILE       = 0x06, /* TCP: compile+run a .c file, stream output  */
    MSG_FILE_DATA       = 0x07, /* TCP: raw chunk of the .c file payload       */
    MSG_FILE_END        = 0x08, /* TCP: signals end of file transfer           */
    MSG_OUTPUT_CHUNK    = 0x09, /* TCP: stdout/stderr fragment from child proc */
    MSG_TASK_DONE       = 0x0A, /* TCP: task finished, carries exit code       */
    MSG_PING            = 0x0B, /* TCP: liveness check                         */
    MSG_PONG            = 0x0C, /* TCP: liveness reply                         */
} MsgType;

/* ═══════════════════════════════════════════════════════════════════════════
 * Wire-Format Structures  (all fields network byte order unless noted)
 * ═══════════════════════════════════════════════════════════════════════════ */

/*
 * MsgHeader — fixed-size preamble sent before every payload.
 * TCP: header then payload_len bytes follow.
 * UDP: header + payload packed into one datagram.
 */
typedef struct __attribute__((packed)) {
    uint32_t type;          /* MsgType, htonl()                  */
    uint32_t seq;           /* monotonic sequence (informational) */
    uint32_t payload_len;   /* bytes that follow this header      */
} MsgHeader;

/* MSG_DISCOVER / MSG_DISCOVER_REPLY payload */
typedef struct __attribute__((packed)) {
    char     hostname[MAX_HOSTNAME_LEN];
    char     ip[INET_ADDRSTRLEN];   /* dotted-decimal string */
    uint16_t worker_port;            /* htons()               */
    uint16_t _pad;
} DiscoverPayload;

/* MSG_LOAD_REPLY payload */
typedef struct __attribute__((packed)) {
    float    load_1min;     /* host byte order (float endianness == host) */
    float    load_5min;
    float    load_15min;
    uint32_t active_tasks;  /* htonl() */
} LoadPayload;

/* MSG_TASK_CMD payload */
typedef struct __attribute__((packed)) {
    char command[MAX_CMD_LEN];  /* NUL-terminated shell command string */
} CmdPayload;

/*
 * MSG_TASK_FILE payload — sent once before the raw file chunks.
 * File bytes follow as MSG_FILE_DATA messages, terminated by MSG_FILE_END.
 */
typedef struct __attribute__((packed)) {
    char     filename[MAX_FILENAME_LEN]; /* base filename only, e.g. "main.c"  */
    uint64_t filesize;                   /* htobe64() — total source bytes      */
    char     compile_flags[256];         /* extra gcc flags, e.g. "-lm -O2"    */
    char     run_args[512];              /* argv string passed to the binary    */
} FileTaskPayload;

/*
 * MSG_OUTPUT_CHUNK payload — carries one fragment of stdout or stderr.
 * The 'data' field is NOT NUL-terminated; use data_len for the byte count.
 */
typedef struct __attribute__((packed)) {
    uint32_t is_stderr; /* htonl(0)=stdout, htonl(1)=stderr */
    uint32_t data_len;  /* htonl(byte count in data[])      */
    char     data[CHUNK_SIZE];
} OutputChunk;

/* MSG_TASK_DONE payload */
typedef struct __attribute__((packed)) {
    int32_t exit_code;       /* htonl(); -1 means compile/launch failure */
    char    message[256];    /* human-readable status string              */
} TaskDonePayload;

/* ── Runtime Peer Table Entry (not sent on wire) ─────────────────────────── */
typedef struct {
    char     hostname[MAX_HOSTNAME_LEN];
    char     ip[INET_ADDRSTRLEN];
    uint16_t worker_port;
    float    last_load;      /* most-recently observed load_1min     */
    uint32_t active_tasks;   /* last reported active task count      */
    time_t   last_seen;      /* unix timestamp of last contact       */
    int      alive;          /* 0 = pending eviction                  */
} PeerInfo;

/* ═══════════════════════════════════════════════════════════════════════════
 * Inline I/O Helpers
 * ═══════════════════════════════════════════════════════════════════════════ */

/*
 * send_all — retries partial writes on a TCP socket.
 * Returns 0 on success, -1 on error/closed connection.
 */
static inline int send_all(int fd, const void *buf, size_t len) {
    const char *p = (const char *)buf;
    size_t sent = 0;
    while (sent < len) {
        ssize_t n = send(fd, p + sent, len - sent, MSG_NOSIGNAL);
        if (n <= 0) return -1;
        sent += (size_t)n;
    }
    return 0;
}

/*
 * recv_all — retries partial reads on a TCP socket.
 * Returns 0 on success, -1 on error/closed connection.
 */
static inline int recv_all(int fd, void *buf, size_t len) {
    char *p = (char *)buf;
    size_t got = 0;
    while (got < len) {
        ssize_t n = recv(fd, p + got, len - got, 0);
        if (n <= 0) return -1;
        got += (size_t)n;
    }
    return 0;
}

/*
 * send_msg — convenience: send header + payload in two calls.
 * Pass payload=NULL / plen=0 for header-only messages.
 */
static inline int send_msg(int fd, MsgType type, uint32_t seq,
                            const void *payload, uint32_t plen) {
    MsgHeader hdr;
    hdr.type        = htonl((uint32_t)type);
    hdr.seq         = htonl(seq);
    hdr.payload_len = htonl(plen);
    if (send_all(fd, &hdr, sizeof(hdr)) < 0) return -1;
    if (plen > 0 && payload != NULL)
        if (send_all(fd, payload, plen) < 0) return -1;
    return 0;
}

/*
 * recv_msg — read one message; decodes header fields to host byte order.
 * buf/bufsz: caller-provided buffer for the payload.
 * Returns  0 on success,
 *         -1 on socket error,
 *         -2 if payload exceeds bufsz.
 */
static inline int recv_msg(int fd, MsgHeader *hdr, void *buf, uint32_t bufsz) {
    if (recv_all(fd, hdr, sizeof(*hdr)) < 0) return -1;
    hdr->type        = ntohl(hdr->type);
    hdr->seq         = ntohl(hdr->seq);
    hdr->payload_len = ntohl(hdr->payload_len);
    if (hdr->payload_len == 0) return 0;
    if (hdr->payload_len > bufsz) return -2;
    return recv_all(fd, buf, hdr->payload_len) < 0 ? -1 : 0;
}

/* Portable 64-bit host↔network conversion */
static inline uint64_t p2p_hton64(uint64_t x) {
#if __BYTE_ORDER == __LITTLE_ENDIAN
    return (((uint64_t)htonl((uint32_t)(x & 0xFFFFFFFFULL))) << 32)
           | (uint64_t)htonl((uint32_t)(x >> 32));
#else
    return x;
#endif
}
static inline uint64_t p2p_ntoh64(uint64_t x) { return p2p_hton64(x); }

#endif /* PROTOCOL_H */
