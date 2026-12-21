// Equivalent C reference benchmark using vendored libvalkey directly.
#define _POSIX_C_SOURCE 200809L
#include <valkey/valkey.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

static double now_sec(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec + (double)ts.tv_nsec * 1e-9;
}

static long read_vmhwm_kib(void) {
    FILE *f = fopen("/proc/self/status", "r");
    if (!f) return 0;
    char line[256];
    long kib = 0;
    while (fgets(line, sizeof(line), f)) {
        if (strncmp(line, "VmHWM:", 6) == 0) {
            sscanf(line + 6, "%ld", &kib);
            break;
        }
    }
    fclose(f);
    return kib;
}

typedef struct {
    const char *host;
    int port;
    int tid;
    int iters;
} WorkerArgs;

static void *pool_worker(void *arg) {
    WorkerArgs *w = (WorkerArgs *)arg;
    valkeyContext *c = valkeyConnect(w->host, w->port);
    if (!c || c->err) {
        if (c) valkeyFree(c);
        return NULL;
    }
    char key[32];
    int klen = snprintf(key, sizeof(key), "bench:c:%d", w->tid);
    const char *val = "value-1234567890";
    size_t vlen = strlen(val);
    const char *set_argv[3] = { "SET", key, val };
    size_t set_lens[3] = { 3, (size_t)klen, vlen };
    const char *get_argv[2] = { "GET", key };
    size_t get_lens[2] = { 3, (size_t)klen };
    for (int i = 0; i < w->iters; i++) {
        void *r1 = valkeyCommandArgv(c, 3, set_argv, set_lens);
        if (r1) freeReplyObject(r1);
        void *r2 = valkeyCommandArgv(c, 2, get_argv, get_lens);
        if (r2) freeReplyObject(r2);
    }
    valkeyFree(c);
    return NULL;
}

int main(void) {
    const char *host = getenv("REDIS_HOST");
    if (!host) host = "127.0.0.1";
    const char *port_s = getenv("REDIS_PORT");
    int port = port_s ? atoi(port_s) : 6379;
    int n_single = getenv("BENCH_SINGLE") ? atoi(getenv("BENCH_SINGLE")) : 20000;
    int n_pipe = getenv("BENCH_PIPE") ? atoi(getenv("BENCH_PIPE")) : 4000;
    int n_pool = getenv("BENCH_POOL") ? atoi(getenv("BENCH_POOL")) : 10000;

    valkeyContext *c = valkeyConnect(host, port);
    if (!c || c->err) {
        fprintf(stderr, "connect failed\n");
        return 1;
    }

    const char *val = "value-1234567890";
    size_t vlen = strlen(val);
    const char *set_argv[3] = { "SET", "bench:ck", val };
    size_t set_lens[3] = { 3, 8, vlen };
    const char *get_argv[2] = { "GET", "bench:ck" };
    size_t get_lens[2] = { 3, 8 };
    const char *incr_argv[2] = { "INCR", "bench:ccnt" };
    size_t incr_lens[2] = { 4, 10 };

    for (int i = 0; i < 500; i++) {
        void *r1 = valkeyCommandArgv(c, 3, set_argv, set_lens);
        if (r1) freeReplyObject(r1);
        void *r2 = valkeyCommandArgv(c, 2, get_argv, get_lens);
        if (r2) freeReplyObject(r2);
    }

    double t0 = now_sec();
    for (int i = 0; i < n_single; i++) {
        void *r1 = valkeyCommandArgv(c, 3, set_argv, set_lens);
        if (r1) freeReplyObject(r1);
        void *r2 = valkeyCommandArgv(c, 2, get_argv, get_lens);
        if (r2) freeReplyObject(r2);
    }
    double dt_sg = now_sec() - t0;
    long ops_sg = (long)((double)(n_single * 2) / dt_sg);

    double t1 = now_sec();
    for (int i = 0; i < n_single; i++) {
        void *r = valkeyCommandArgv(c, 2, incr_argv, incr_lens);
        if (r) freeReplyObject(r);
    }
    double dt_incr = now_sec() - t1;
    long ops_incr = (long)((double)n_single / dt_incr);

    char pkeys[8][32];
    size_t pklens[8];
    for (int j = 0; j < 8; j++) {
        pklens[j] = (size_t)snprintf(pkeys[j], sizeof(pkeys[j]), "bench:cp:%d", j);
    }
    double t2 = now_sec();
    for (int i = 0; i < n_pipe; i++) {
        for (int j = 0; j < 8; j++) {
            const char *sa[3] = { "SET", pkeys[j], val };
            size_t sl[3] = { 3, pklens[j], vlen };
            valkeyAppendCommandArgv(c, 3, sa, sl);
            const char *ga[2] = { "GET", pkeys[j] };
            size_t gl[2] = { 3, pklens[j] };
            valkeyAppendCommandArgv(c, 2, ga, gl);
        }
        for (int k = 0; k < 16; k++) {
            void *r = NULL;
            if (valkeyGetReply(c, &r) == VALKEY_OK && r) freeReplyObject(r);
        }
    }
    double dt_pipe = now_sec() - t2;
    long ops_pipe = (long)((double)(n_pipe * 16) / dt_pipe);
    valkeyFree(c);

    pthread_t th[8];
    WorkerArgs args[8];
    double t3 = now_sec();
    for (int tid = 0; tid < 8; tid++) {
        args[tid].host = host;
        args[tid].port = port;
        args[tid].tid = tid;
        args[tid].iters = n_pool;
        pthread_create(&th[tid], NULL, pool_worker, &args[tid]);
    }
    for (int tid = 0; tid < 8; tid++) {
        pthread_join(th[tid], NULL);
    }
    double dt_pool = now_sec() - t3;
    long ops_pool = (long)((double)(8L * n_pool * 2) / dt_pool);

    long rss = read_vmhwm_kib();
    printf("C single_set_get=%ld single_incr=%ld pipe16=%ld pool8_set_get=%ld rss_kib=%ld\n",
           ops_sg, ops_incr, ops_pipe, ops_pool, rss);
    return 0;
}
