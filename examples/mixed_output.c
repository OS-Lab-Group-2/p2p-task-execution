/*
 * examples/mixed_output.c
 * Demonstrates real-time stdout + stderr streaming back to the sender.
 *
 * Run with:
 *   send examples/mixed_output.c
 *
 * You should see interleaved stdout (normal text) and stderr (error channel)
 * lines streaming in real-time to your terminal, even though the program is
 * executing on a remote machine.
 */
#include <stdio.h>
#include <unistd.h>

int main(void) {
    char host[256] = {0};
    gethostname(host, sizeof(host) - 1);

    fprintf(stdout, "[stdout] Hello from %s — stdout line 1\n", host);
    fflush(stdout);
    usleep(300000);

    fprintf(stderr, "[stderr] This is an error message (stderr line 1)\n");
    fflush(stderr);
    usleep(300000);

    fprintf(stdout, "[stdout] stdout line 2\n");
    fflush(stdout);
    usleep(300000);

    fprintf(stderr, "[stderr] stderr line 2\n");
    fflush(stderr);
    usleep(300000);

    for (int i = 1; i <= 5; i++) {
        fprintf(stdout, "[stdout] counting … %d/5\n", i);
        fflush(stdout);
        usleep(200000);
    }

    fprintf(stdout, "[stdout] Done. Both channels streamed in real-time!\n");
    return 0;
}
