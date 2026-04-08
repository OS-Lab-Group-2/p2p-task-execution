/*
 * examples/cpu_stress.c
 * A CPU-intensive workload used in demo Activity 3 (Load Balancing).
 *
 * This deliberately spikes the 1-minute load average of the machine it runs
 * on, making it easy to observe the load balancer redirect subsequent tasks
 * to the less-loaded peer.
 *
 * Compile and run remotely with:
 *   send examples/cpu_stress.c
 *
 * While this is running on a peer, dispatch another task from a different
 * node and watch the load balancer choose the idle node instead.
 */
#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <math.h>

#define ITERATIONS  200000000UL   /* ~3-5 seconds of compute on modern hardware */

static double burn_cpu(unsigned long iters) {
    double result = 1.0;
    for (unsigned long i = 1; i < iters; i++) {
        result += sqrt((double)i) / (double)(i + 1);
    }
    return result;
}

int main(void) {
    printf("[cpu_stress] Starting CPU-intensive workload (%lu iterations)...\n",
           ITERATIONS);
    fflush(stdout);

    struct timespec t0, t1;
    clock_gettime(CLOCK_MONOTONIC, &t0);

    double result = burn_cpu(ITERATIONS);

    clock_gettime(CLOCK_MONOTONIC, &t1);
    double elapsed = (t1.tv_sec - t0.tv_sec)
                   + (t1.tv_nsec - t0.tv_nsec) * 1e-9;

    printf("[cpu_stress] Done. result=%.6f  elapsed=%.3fs\n", result, elapsed);
    printf("[cpu_stress] This machine's load should now be elevated.\n");
    printf("[cpu_stress] Run 'load' on another node to confirm,\n");
    printf("[cpu_stress] then dispatch a task — it should go elsewhere.\n");
    return 0;
}
