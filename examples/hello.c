/*
 * examples/hello.c
 * A trivial "hello world" program used in demo Activity 2.
 * Compile and run it on a remote peer with:
 *   send examples/hello.c
 */
#include <stdio.h>
#include <unistd.h>

int main(void) {
    char hostname[256] = {0};
    gethostname(hostname, sizeof(hostname) - 1);

    printf("──────────────────────────────────────────\n");
    printf("  Hello from the P2P Execution Network!\n");
    printf("  This process is running on: %s\n", hostname);
    printf("  PID: %d\n", (int)getpid());
    printf("──────────────────────────────────────────\n");
    return 0;
}
