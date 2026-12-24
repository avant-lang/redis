#ifndef _POSIX_C_SOURCE
#define _POSIX_C_SOURCE 200809L
#endif
#include <valkey/valkey.h>
#include <valkey/cluster.h>
#include <errno.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/time.h>
#include <time.h>

static _Thread_local char g_last_err[256];
static _Thread_local int g_last_timed_out = 0;

static void set_err(const char *src) {
    if (!src || !src[0]) src = "unknown valkey/redis error";
    size_t n = strlen(src);
    if (n >= sizeof(g_last_err)) n = sizeof(g_last_err) - 1;
    memcpy(g_last_err, src, n);
    g_last_err[n] = '\0';
}

const char *avant_redis_last_err(void) {
    return g_last_err;
}

int32_t avant_redis_last_timed_out(void) {
    return (int32_t)g_last_timed_out;
}

static struct timeval ms_to_tv(int64_t ms) {
    struct timeval tv;
    if (ms < 0) ms = 0;
    if (ms > 3153600000000LL) ms = 3153600000000LL;
    tv.tv_sec = (time_t)(ms / 1000);
    tv.tv_usec = (suseconds_t)((ms % 1000) * 1000);
    return tv;
}

typedef struct {
    pthread_mutex_t mu;
    valkeyContext *c;
    int64_t timeout_ms;
    int refcount;
    int closed;
} AvantRedisConn;

typedef struct {
    pthread_mutex_t mu;
    pthread_mutex_t op_mu;
    valkeyClusterContext *cc;
    int refcount;
    int closed;
    uint64_t gen;
} AvantRedisCluster;

#define AVANT_REDIS_MAX_CLUSTERS 64
static pthread_mutex_t g_clusters_mu = PTHREAD_MUTEX_INITIALIZER;
static AvantRedisCluster *g_clusters[AVANT_REDIS_MAX_CLUSTERS];
static uint64_t g_cluster_gen = 1;

static AvantRedisConn *conn_wrap(valkeyContext *c) {
    AvantRedisConn *h = (AvantRedisConn *)calloc(1, sizeof(AvantRedisConn));
    if (!h) {
        valkeyFree(c);
        set_err("out of memory allocating connection handle");
        return NULL;
    }
    pthread_mutex_init(&h->mu, NULL);
    h->c = c;
    h->refcount = 1;
    h->closed = 0;
    return h;
}

static valkeyContext *conn_acquire(AvantRedisConn *h) {
    if (!h) return NULL;
    pthread_mutex_lock(&h->mu);
    if (h->closed || !h->c) {
        pthread_mutex_unlock(&h->mu);
        set_err("connection closed");
        return NULL;
    }
    h->refcount += 1;
    valkeyContext *c = h->c;
    pthread_mutex_unlock(&h->mu);
    return c;
}

static void conn_release(AvantRedisConn *h) {
    if (!h) return;
    pthread_mutex_lock(&h->mu);
    h->refcount -= 1;
    int destroy = (h->refcount == 0);
    valkeyContext *c = destroy ? h->c : NULL;
    if (destroy) h->c = NULL;
    pthread_mutex_unlock(&h->mu);
    if (destroy) {
        if (c) valkeyFree(c);
        pthread_mutex_destroy(&h->mu);
        free(h);
    }
}

static int64_t cluster_register(valkeyClusterContext *cc) {
    AvantRedisCluster *h = (AvantRedisCluster *)calloc(1, sizeof(AvantRedisCluster));
    if (!h) {
        valkeyClusterFree(cc);
        set_err("out of memory allocating cluster handle");
        return 0;
    }
    pthread_mutex_init(&h->mu, NULL);
    pthread_mutex_init(&h->op_mu, NULL);
    h->cc = cc;
    h->refcount = 1;
    h->closed = 0;

    pthread_mutex_lock(&g_clusters_mu);
    int64_t id = 0;
    for (int i = 1; i < AVANT_REDIS_MAX_CLUSTERS; i++) {
        if (!g_clusters[i]) {
            h->gen = g_cluster_gen;
            g_cluster_gen = (g_cluster_gen >= ((1ULL << 55) - 1ULL)) ? 1ULL : (g_cluster_gen + 1ULL);
            g_clusters[i] = h;
            id = (int64_t)((h->gen << 8) | (uint64_t)i);
            break;
        }
    }
    pthread_mutex_unlock(&g_clusters_mu);
    if (id == 0) {
        valkeyClusterFree(cc);
        pthread_mutex_destroy(&h->op_mu);
        pthread_mutex_destroy(&h->mu);
        free(h);
        set_err("too many active redis cluster clients");
        return 0;
    }
    return id;
}

static AvantRedisCluster *cluster_acquire(int64_t cluster_id, valkeyClusterContext **out_cc) {
    int slot = (int)(cluster_id & 0xff);
    uint64_t gen = (uint64_t)cluster_id >> 8;
    if (cluster_id <= 0 || slot <= 0 || slot >= AVANT_REDIS_MAX_CLUSTERS || gen == 0) {
        set_err("cluster connection closed");
        return NULL;
    }
    pthread_mutex_lock(&g_clusters_mu);
    AvantRedisCluster *h = g_clusters[slot];
    if (!h || h->gen != gen) {
        pthread_mutex_unlock(&g_clusters_mu);
        set_err("cluster connection closed");
        return NULL;
    }
    pthread_mutex_lock(&h->mu);
    pthread_mutex_unlock(&g_clusters_mu);
    if (h->closed || !h->cc) {
        pthread_mutex_unlock(&h->mu);
        set_err("cluster connection closed");
        return NULL;
    }
    h->refcount += 1;
    *out_cc = h->cc;
    pthread_mutex_unlock(&h->mu);
    pthread_mutex_lock(&h->op_mu);
    return h;
}

static void cluster_release(AvantRedisCluster *h, int unlock_op) {
    if (!h) return;
    if (unlock_op) pthread_mutex_unlock(&h->op_mu);
    pthread_mutex_lock(&h->mu);
    h->refcount -= 1;
    int destroy = (h->refcount == 0);
    valkeyClusterContext *cc = destroy ? h->cc : NULL;
    if (destroy) h->cc = NULL;
    pthread_mutex_unlock(&h->mu);
    if (destroy) {
        if (cc) valkeyClusterFree(cc);
        pthread_mutex_destroy(&h->op_mu);
        pthread_mutex_destroy(&h->mu);
        free(h);
    }
}

/* ---- Standalone Client ---- */

void *avant_redis_connect(const char *host, int32_t port, int64_t timeout_ms) {
    if (timeout_ms < 0) {
        set_err("invalid timeout");
        return NULL;
    }
    if (port < 1 || port > 65535) {
        set_err("invalid port");
        return NULL;
    }
    valkeyContext *c = (timeout_ms > 0)
        ? valkeyConnectWithTimeout(host, (int)port, ms_to_tv(timeout_ms))
        : valkeyConnect(host, (int)port);
    if (!c) {
        set_err("out of memory allocating valkey context");
        return NULL;
    }
    if (c->err) {
        set_err(c->errstr);
        valkeyFree(c);
        return NULL;
    }
    if (timeout_ms > 0) {
        if (valkeySetTimeout(c, ms_to_tv(timeout_ms)) != VALKEY_OK) {
            set_err(c->err ? c->errstr : "set_timeout failed");
            valkeyFree(c);
            return NULL;
        }
    }
    valkeySetPushCallback(c, NULL);
    g_last_err[0] = '\0';
    AvantRedisConn *h = conn_wrap(c);
    if (h) h->timeout_ms = timeout_ms;
    return h;
}

void *avant_redis_connect_unix(const char *path, int64_t timeout_ms) {
    if (timeout_ms < 0) {
        set_err("invalid timeout");
        return NULL;
    }
    valkeyContext *c = (timeout_ms > 0)
        ? valkeyConnectUnixWithTimeout(path, ms_to_tv(timeout_ms))
        : valkeyConnectUnix(path);
    if (!c) {
        set_err("out of memory allocating valkey context");
        return NULL;
    }
    if (c->err) {
        set_err(c->errstr);
        valkeyFree(c);
        return NULL;
    }
    if (timeout_ms > 0) {
        if (valkeySetTimeout(c, ms_to_tv(timeout_ms)) != VALKEY_OK) {
            set_err(c->err ? c->errstr : "set_timeout failed");
            valkeyFree(c);
            return NULL;
        }
    }
    valkeySetPushCallback(c, NULL);
    g_last_err[0] = '\0';
    AvantRedisConn *h = conn_wrap(c);
    if (h) h->timeout_ms = timeout_ms;
    return h;
}

int32_t avant_redis_set_timeout(void *ctx, int64_t timeout_ms) {
    if (!ctx) {
        set_err("connection closed");
        return -1;
    }
    if (timeout_ms < 0) {
        set_err("invalid timeout");
        return -1;
    }
    AvantRedisConn *h = (AvantRedisConn *)ctx;
    valkeyContext *c = conn_acquire(h);
    if (!c) return -1;
    int rc = valkeySetTimeout(c, ms_to_tv(timeout_ms));
    if (rc == VALKEY_OK) {
        pthread_mutex_lock(&h->mu);
        h->timeout_ms = timeout_ms;
        pthread_mutex_unlock(&h->mu);
    } else {
        set_err(c->err ? c->errstr : "set_timeout failed");
    }
    conn_release(h);
    return (int32_t)rc;
}

void avant_redis_free(void *ctx) {
    AvantRedisConn *h = (AvantRedisConn *)ctx;
    if (!h) return;
    pthread_mutex_lock(&h->mu);
    if (h->closed) {
        pthread_mutex_unlock(&h->mu);
        return;
    }
    h->closed = 1;
    pthread_mutex_unlock(&h->mu);
    conn_release(h);
}

#define AVANT_REDIS_STACK_ARGC 16

static int unpack_argv_buf(const uint8_t *pack, int64_t pack_len, int *out_argc,
                           const char **s_argv, size_t *s_lens,
                           const char ***out_argv, size_t **out_lens) {
    if (!pack || pack_len < 4) return -1;
    int32_t argc = 0;
    memcpy(&argc, pack, 4);
    if (argc <= 0) return -1;
    const char **argv;
    size_t *lens;
    if (argc <= AVANT_REDIS_STACK_ARGC) {
        argv = s_argv;
        lens = s_lens;
    } else {
        argv = (const char **)malloc((size_t)argc * sizeof(char *));
        lens = (size_t *)malloc((size_t)argc * sizeof(size_t));
        if (!argv || !lens) {
            free(argv);
            free(lens);
            return -1;
        }
    }
    int64_t off = 4;
    for (int32_t i = 0; i < argc; i++) {
        if (off + 4 > pack_len) {
            if (argv != s_argv) { free(argv); free(lens); }
            return -1;
        }
        int32_t n = 0;
        memcpy(&n, pack + off, 4);
        off += 4;
        if (n < 0 || off + n > pack_len) {
            if (argv != s_argv) { free(argv); free(lens); }
            return -1;
        }
        argv[i] = (const char *)(pack + off);
        lens[i] = (size_t)n;
        off += n;
    }
    *out_argc = (int)argc;
    *out_argv = argv;
    *out_lens = lens;
    return 0;
}

static void *drain_attr_reply(valkeyContext *c, void *reply) {
    int guard = 0;
    while (reply && ((valkeyReply *)reply)->type == VALKEY_REPLY_ATTR && guard++ < 64) {
        freeReplyObject(reply);
        reply = NULL;
        if (valkeyGetReply(c, &reply) != VALKEY_OK) {
            return NULL;
        }
    }
    if (reply && ((valkeyReply *)reply)->type == VALKEY_REPLY_ATTR) {
        freeReplyObject(reply);
        c->err = VALKEY_ERR_PROTOCOL;
        snprintf(c->errstr, sizeof(c->errstr), "too many RESP3 attribute frames");
        return NULL;
    }
    return reply;
}

void *avant_redis_command1(void *ctx, const char *a0, int64_t l0) {
    AvantRedisConn *h = (AvantRedisConn *)ctx;
    valkeyContext *c = conn_acquire(h);
    if (!c) return NULL;
    const char *argv[1] = { a0 };
    size_t lens[1] = { (size_t)l0 };
    void *reply = drain_attr_reply(c, valkeyCommandArgv(c, 1, argv, lens));
    if (!reply) set_err(c->err ? c->errstr : "command failed");
    conn_release(h);
    return reply;
}

void *avant_redis_command2(void *ctx, const char *a0, int64_t l0, const char *a1, int64_t l1) {
    AvantRedisConn *h = (AvantRedisConn *)ctx;
    valkeyContext *c = conn_acquire(h);
    if (!c) return NULL;
    const char *argv[2] = { a0, a1 };
    size_t lens[2] = { (size_t)l0, (size_t)l1 };
    void *reply = drain_attr_reply(c, valkeyCommandArgv(c, 2, argv, lens));
    if (!reply) set_err(c->err ? c->errstr : "command failed");
    conn_release(h);
    return reply;
}

void *avant_redis_command3(void *ctx, const char *a0, int64_t l0, const char *a1, int64_t l1, const char *a2, int64_t l2) {
    AvantRedisConn *h = (AvantRedisConn *)ctx;
    valkeyContext *c = conn_acquire(h);
    if (!c) return NULL;
    const char *argv[3] = { a0, a1, a2 };
    size_t lens[3] = { (size_t)l0, (size_t)l1, (size_t)l2 };
    void *reply = drain_attr_reply(c, valkeyCommandArgv(c, 3, argv, lens));
    if (!reply) set_err(c->err ? c->errstr : "command failed");
    conn_release(h);
    return reply;
}

void *avant_redis_set_bytes(void *ctx, const char *key, int64_t klen, const uint8_t *val, int64_t vlen) {
    if (klen < 0 || vlen < 0 || (klen > 0 && !key) || (vlen > 0 && !val)) {
        set_err("invalid argument");
        return NULL;
    }
    return avant_redis_command3(ctx, "SET", 3, key ? key : "", klen, val ? (const char *)val : "", vlen);
}

void *avant_redis_set_px_bytes(void *ctx, const char *key, int64_t klen, const uint8_t *val, int64_t vlen, int64_t px_ms, int32_t nx) {
    if (klen < 0 || vlen < 0 || px_ms <= 0 || (klen > 0 && !key) || (vlen > 0 && !val)) {
        set_err("invalid set_px_bytes arguments");
        return NULL;
    }
    AvantRedisConn *h = (AvantRedisConn *)ctx;
    valkeyContext *c = conn_acquire(h);
    if (!c) return NULL;
    char pxbuf[32];
    int pxlen = snprintf(pxbuf, sizeof(pxbuf), "%lld", (long long)px_ms);
    const char *argv[6] = { "SET", key ? key : "", val ? (const char *)val : "", "PX", pxbuf, "NX" };
    size_t lens[6] = { 3, (size_t)klen, (size_t)vlen, 2, (size_t)pxlen, 2 };
    int argc = nx ? 6 : 5;
    void *reply = drain_attr_reply(c, valkeyCommandArgv(c, argc, argv, lens));
    if (!reply) set_err(c->err ? c->errstr : "command failed");
    conn_release(h);
    return reply;
}

int32_t avant_redis_append2(void *ctx, const char *a0, int64_t l0, const char *a1, int64_t l1) {
    AvantRedisConn *h = (AvantRedisConn *)ctx;
    valkeyContext *c = conn_acquire(h);
    if (!c) return -1;
    const char *argv[2] = { a0, a1 };
    size_t lens[2] = { (size_t)l0, (size_t)l1 };
    int rc = valkeyAppendCommandArgv(c, 2, argv, lens);
    if (rc != VALKEY_OK) set_err(c->err ? c->errstr : "append command failed");
    conn_release(h);
    return (int32_t)rc;
}

int32_t avant_redis_append3(void *ctx, const char *a0, int64_t l0, const char *a1, int64_t l1, const char *a2, int64_t l2) {
    AvantRedisConn *h = (AvantRedisConn *)ctx;
    valkeyContext *c = conn_acquire(h);
    if (!c) return -1;
    const char *argv[3] = { a0, a1, a2 };
    size_t lens[3] = { (size_t)l0, (size_t)l1, (size_t)l2 };
    int rc = valkeyAppendCommandArgv(c, 3, argv, lens);
    if (rc != VALKEY_OK) set_err(c->err ? c->errstr : "append command failed");
    conn_release(h);
    return (int32_t)rc;
}

void *avant_redis_command_packed(void *ctx, const uint8_t *pack, int64_t pack_len) {
    AvantRedisConn *h = (AvantRedisConn *)ctx;
    valkeyContext *c = conn_acquire(h);
    if (!c) return NULL;
    int argc = 0;
    const char *s_argv[AVANT_REDIS_STACK_ARGC];
    size_t s_lens[AVANT_REDIS_STACK_ARGC];
    const char **argv = NULL;
    size_t *lens = NULL;
    if (unpack_argv_buf(pack, pack_len, &argc, s_argv, s_lens, &argv, &lens) != 0) {
        conn_release(h);
        set_err("invalid command arguments");
        return NULL;
    }
    void *reply = drain_attr_reply(c, valkeyCommandArgv(c, argc, argv, lens));
    if (argv != s_argv) { free(argv); free(lens); }
    if (!reply) set_err(c->err ? c->errstr : "command failed");
    conn_release(h);
    return reply;
}

int32_t avant_redis_append_packed(void *ctx, const uint8_t *pack, int64_t pack_len) {
    AvantRedisConn *h = (AvantRedisConn *)ctx;
    valkeyContext *c = conn_acquire(h);
    if (!c) return -1;
    int argc = 0;
    const char *s_argv[AVANT_REDIS_STACK_ARGC];
    size_t s_lens[AVANT_REDIS_STACK_ARGC];
    const char **argv = NULL;
    size_t *lens = NULL;
    if (unpack_argv_buf(pack, pack_len, &argc, s_argv, s_lens, &argv, &lens) != 0) {
        conn_release(h);
        set_err("invalid command arguments");
        return -1;
    }
    int rc = valkeyAppendCommandArgv(c, argc, argv, lens);
    if (argv != s_argv) { free(argv); free(lens); }
    if (rc != VALKEY_OK) set_err(c->err ? c->errstr : "append command failed");
    conn_release(h);
    return (int32_t)rc;
}

/* Non-blocking variant of drain_attr_reply: only reads already-buffered frames
 * from the reader so non-blocking FFI calls never stall a GC safepoint. */
static void *drain_attr_reply_buffered(valkeyContext *c, void *reply) {
    int drained = 0;
    while (reply && ((valkeyReply *)reply)->type == VALKEY_REPLY_ATTR) {
        freeReplyObject(reply);
        reply = NULL;
        if (++drained > 64) {
            c->err = VALKEY_ERR_PROTOCOL;
            snprintf(c->errstr, sizeof(c->errstr), "too many RESP3 attribute frames");
            set_err(c->errstr);
            return NULL;
        }
        int rc = valkeyGetReplyFromReader(c, &reply);
        if (rc != VALKEY_OK || !reply) {
            return NULL;
        }
    }
    return reply;
}

void *avant_redis_get_reply_buffered(void *ctx) {
    AvantRedisConn *h = (AvantRedisConn *)ctx;
    valkeyContext *c = conn_acquire(h);
    if (!c) return NULL;
    void *reply = NULL;
    int rc = valkeyGetReplyFromReader(c, &reply);
    if (rc == VALKEY_OK && reply != NULL) {
        reply = drain_attr_reply_buffered(c, reply);
    } else if (rc != VALKEY_OK) {
        set_err(c->err ? c->errstr : "get reply failed");
    }
    conn_release(h);
    return rc == VALKEY_OK ? reply : NULL;
}

void *avant_redis_get_reply(void *ctx) {
    AvantRedisConn *h = (AvantRedisConn *)ctx;
    valkeyContext *c = conn_acquire(h);
    if (!c) return NULL;
    void *reply = NULL;
    int rc = valkeyGetReply(c, &reply);
    if (rc == VALKEY_OK) {
        reply = drain_attr_reply(c, reply);
        if (!reply) rc = VALKEY_ERR;
    }
    if (rc != VALKEY_OK) set_err(c->err ? c->errstr : "get reply failed");
    conn_release(h);
    return rc == VALKEY_OK ? reply : NULL;
}

void *avant_redis_get_reply_timeout(void *ctx, int64_t timeout_ms) {
    g_last_timed_out = 0;
    if (timeout_ms < 0) {
        set_err("invalid timeout");
        return NULL;
    }
    AvantRedisConn *h = (AvantRedisConn *)ctx;
    valkeyContext *c = conn_acquire(h);
    if (!c) return NULL;
    pthread_mutex_lock(&h->mu);
    int64_t prev_ms = h->timeout_ms;
    pthread_mutex_unlock(&h->mu);
    int changed_tv = 0;
    if (timeout_ms != prev_ms) {
        if (valkeySetTimeout(c, ms_to_tv(timeout_ms)) != VALKEY_OK) {
            set_err(c->err ? c->errstr : "set timeout failed");
            conn_release(h);
            return NULL;
        }
        changed_tv = 1;
    }
    errno = 0;
    void *reply = NULL;
    int rc = valkeyGetReply(c, &reply);
    if (rc == VALKEY_OK) {
        reply = drain_attr_reply(c, reply);
        if (!reply) rc = VALKEY_ERR;
    }
    if (rc != VALKEY_OK) {
        if (c->err == VALKEY_ERR_IO && (errno == EAGAIN || errno == EWOULDBLOCK || errno == ETIMEDOUT)) {
            g_last_timed_out = 1;
            c->err = 0;
            c->errstr[0] = '\0';
        } else {
            set_err(c->err ? c->errstr : "get reply failed");
        }
    }
    if (changed_tv && !c->err) {
        (void)valkeySetTimeout(c, ms_to_tv(prev_ms));
    }
    conn_release(h);
    return rc == VALKEY_OK ? reply : NULL;
}

/* ---- Cluster Client (thread-safe const class ClusterClient handle) ---- */

int64_t avant_redis_cluster_connect(const char *initial_nodes, int64_t timeout_ms, const char *username, const char *password) {
    if (timeout_ms < 0) {
        set_err("invalid timeout");
        return 0;
    }
    valkeyClusterOptions opts;
    memset(&opts, 0, sizeof(opts));
    opts.initial_nodes = initial_nodes;
    struct timeval tv;
    if (timeout_ms > 0) {
        tv = ms_to_tv(timeout_ms);
        opts.connect_timeout = &tv;
        opts.command_timeout = &tv;
    }
    if (username && username[0]) opts.username = username;
    if (password && password[0]) opts.password = password;

    valkeyClusterContext *cc = valkeyClusterConnectWithOptions(&opts);
    if (!cc) {
        set_err("out of memory allocating valkey cluster context");
        return 0;
    }
    if (cc->err) {
        set_err(cc->errstr);
        valkeyClusterFree(cc);
        return 0;
    }
    g_last_err[0] = '\0';
    return cluster_register(cc);
}

int32_t avant_redis_cluster_is_closed(int64_t cluster_id) {
    int slot = (int)(cluster_id & 0xff);
    uint64_t gen = (uint64_t)cluster_id >> 8;
    if (cluster_id <= 0 || slot <= 0 || slot >= AVANT_REDIS_MAX_CLUSTERS || gen == 0) {
        return 1;
    }
    pthread_mutex_lock(&g_clusters_mu);
    AvantRedisCluster *h = g_clusters[slot];
    int closed = (!h || h->gen != gen || h->closed);
    pthread_mutex_unlock(&g_clusters_mu);
    return closed ? 1 : 0;
}

int32_t avant_redis_cluster_set_timeout(int64_t cluster_id, int64_t timeout_ms) {
    if (timeout_ms < 0) {
        set_err("invalid timeout");
        return -1;
    }
    valkeyClusterContext *cc = NULL;
    AvantRedisCluster *h = cluster_acquire(cluster_id, &cc);
    if (!h) return -1;
    int rc = valkeyClusterSetOptionTimeout(cc, ms_to_tv(timeout_ms));
    if (rc != VALKEY_OK) set_err(cc->errstr);
    cluster_release(h, 1);
    return (int32_t)rc;
}

void avant_redis_cluster_close(int64_t cluster_id) {
    int slot = (int)(cluster_id & 0xff);
    uint64_t gen = (uint64_t)cluster_id >> 8;
    if (cluster_id <= 0 || slot <= 0 || slot >= AVANT_REDIS_MAX_CLUSTERS || gen == 0) return;
    pthread_mutex_lock(&g_clusters_mu);
    AvantRedisCluster *h = g_clusters[slot];
    if (!h || h->gen != gen) {
        pthread_mutex_unlock(&g_clusters_mu);
        return;
    }
    g_clusters[slot] = NULL;
    pthread_mutex_lock(&h->mu);
    h->closed = 1;
    pthread_mutex_unlock(&h->mu);
    pthread_mutex_unlock(&g_clusters_mu);
    cluster_release(h, 0);
}

void *avant_redis_cluster_command_packed(int64_t cluster_id, const uint8_t *pack, int64_t pack_len) {
    valkeyClusterContext *cc = NULL;
    AvantRedisCluster *h = cluster_acquire(cluster_id, &cc);
    if (!h) return NULL;
    int argc = 0;
    const char *s_argv[AVANT_REDIS_STACK_ARGC];
    size_t s_lens[AVANT_REDIS_STACK_ARGC];
    const char **argv = NULL;
    size_t *lens = NULL;
    if (unpack_argv_buf(pack, pack_len, &argc, s_argv, s_lens, &argv, &lens) != 0) {
        cluster_release(h, 1);
        set_err("invalid command arguments");
        return NULL;
    }
    void *reply = valkeyClusterCommandArgv(cc, argc, argv, lens);
    if (argv != s_argv) { free(argv); free(lens); }
    if (!reply) set_err(cc->err ? cc->errstr : "cluster command failed");
    cluster_release(h, 1);
    return reply;
}

int32_t avant_redis_cluster_update_slotmap(int64_t cluster_id) {
    valkeyClusterContext *cc = NULL;
    AvantRedisCluster *h = cluster_acquire(cluster_id, &cc);
    if (!h) return -1;
    int rc = valkeyClusterUpdateSlotmap(cc);
    if (rc != VALKEY_OK) set_err(cc->err ? cc->errstr : "cluster update_slotmap failed");
    cluster_release(h, 1);
    return (int32_t)rc;
}

/* ---- Reply Accessors (RESP2 + RESP3) ---- */

int32_t avant_redis_reply_type(void *r) {
    return r ? (int32_t)((valkeyReply *)r)->type : 0;
}

int64_t avant_redis_reply_int(void *r) {
    return r ? (int64_t)((valkeyReply *)r)->integer : 0;
}

double avant_redis_reply_dval(void *r) {
    return r ? ((valkeyReply *)r)->dval : 0.0;
}

const uint8_t *avant_redis_reply_str(void *r) {
    if (!r) return (const uint8_t *)"";
    const char *s = ((valkeyReply *)r)->str;
    return s ? (const uint8_t *)s : (const uint8_t *)"";
}

int64_t avant_redis_reply_len(void *r) {
    return r ? (int64_t)((valkeyReply *)r)->len : 0;
}

int64_t avant_redis_reply_elements(void *r) {
    return r ? (int64_t)((valkeyReply *)r)->elements : 0;
}

void *avant_redis_reply_element(void *r, int64_t idx) {
    if (!r) return NULL;
    valkeyReply *rr = (valkeyReply *)r;
    if (idx < 0 || (size_t)idx >= rr->elements) return NULL;
    return rr->element[idx];
}

void avant_redis_reply_free(void *r) {
    if (r) freeReplyObject(r);
}


/* ---- Thread-Safe Connection Pool (const class Pool handle) ---- */

#define AVANT_REDIS_MAX_POOLS 64

typedef struct {
    pthread_mutex_t mu;
    pthread_cond_t cv;
    char host[256];
    char username[128];
    char password[256];
    int32_t port;
    int32_t db;
    int32_t proto_ver;
    int64_t timeout_ms;
    int32_t max_conns;
    int32_t idle_count;
    int32_t active_count;
    int32_t waiters;
    int32_t closed;
    uint64_t gen;
    valkeyContext **idle;
} AvantRedisPool;

static pthread_mutex_t g_pools_mu = PTHREAD_MUTEX_INITIALIZER;
static AvantRedisPool *g_pools[AVANT_REDIS_MAX_POOLS];
static uint64_t g_pool_gen = 1;

static int pool_run_init_cmd(valkeyContext *c, int argc, const char **argv, const size_t *lens) {
    valkeyReply *r = (valkeyReply *)drain_attr_reply(c, valkeyCommandArgv(c, argc, argv, lens));
    if (!r) {
        set_err(c->err ? c->errstr : "pool connection init failed");
        return -1;
    }
    if (r->type == VALKEY_REPLY_ERROR) {
        set_err(r->str ? r->str : "pool connection init error");
        freeReplyObject(r);
        return -1;
    }
    freeReplyObject(r);
    return 0;
}

static valkeyContext *pool_dial(AvantRedisPool *p) {
    valkeyContext *c = (p->timeout_ms > 0)
        ? valkeyConnectWithTimeout(p->host, (int)p->port, ms_to_tv(p->timeout_ms))
        : valkeyConnect(p->host, (int)p->port);
    if (!c) {
        set_err("out of memory allocating valkey context");
        return NULL;
    }
    if (c->err) {
        set_err(c->errstr);
        valkeyFree(c);
        return NULL;
    }
    if (p->timeout_ms > 0) {
        if (valkeySetTimeout(c, ms_to_tv(p->timeout_ms)) != VALKEY_OK) {
            set_err(c->err ? c->errstr : "set_timeout failed");
            valkeyFree(c);
            return NULL;
        }
    }
    valkeySetPushCallback(c, NULL);

    if (p->proto_ver == 3) {
        if (p->password[0]) {
            const char *u = p->username[0] ? p->username : "default";
            const char *argv[5] = {"HELLO", "3", "AUTH", u, p->password};
            size_t lens[5] = {5, 1, 4, strlen(u), strlen(p->password)};
            if (pool_run_init_cmd(c, 5, argv, lens) != 0) {
                valkeyFree(c);
                return NULL;
            }
        } else {
            const char *argv[2] = {"HELLO", "3"};
            size_t lens[2] = {5, 1};
            if (pool_run_init_cmd(c, 2, argv, lens) != 0) {
                valkeyFree(c);
                return NULL;
            }
        }
    } else if (p->password[0]) {
        if (p->username[0]) {
            const char *argv[3] = {"AUTH", p->username, p->password};
            size_t lens[3] = {4, strlen(p->username), strlen(p->password)};
            if (pool_run_init_cmd(c, 3, argv, lens) != 0) {
                valkeyFree(c);
                return NULL;
            }
        } else {
            const char *argv[2] = {"AUTH", p->password};
            size_t lens[2] = {4, strlen(p->password)};
            if (pool_run_init_cmd(c, 2, argv, lens) != 0) {
                valkeyFree(c);
                return NULL;
            }
        }
    }
    if (p->db > 0) {
        char db_buf[32];
        int n = snprintf(db_buf, sizeof(db_buf), "%d", (int)p->db);
        const char *argv[2] = {"SELECT", db_buf};
        size_t lens[2] = {6, (size_t)n};
        if (pool_run_init_cmd(c, 2, argv, lens) != 0) {
            valkeyFree(c);
            return NULL;
        }
    }
    return c;
}

int64_t avant_redis_pool_new(const char *host, int32_t port, int64_t timeout_ms, int32_t max_conns,
                             const char *username, const char *password, int32_t db, int32_t proto_ver) {
    if (!host || !host[0] || port < 1 || port > 65535 || max_conns <= 0 || timeout_ms < 0 ||
        db < 0 || (proto_ver != 2 && proto_ver != 3)) {
        set_err("invalid pool configuration");
        return 0;
    }
    size_t hlen = strlen(host);
    size_t ulen = username ? strlen(username) : 0;
    size_t plen = password ? strlen(password) : 0;
    if (hlen >= 256) {
        set_err("redis host name too long");
        return 0;
    }
    if (ulen >= 128 || plen >= 256) {
        set_err("redis credentials too long");
        return 0;
    }
    AvantRedisPool *p = (AvantRedisPool *)calloc(1, sizeof(AvantRedisPool));
    if (!p) {
        set_err("out of memory allocating redis pool");
        return 0;
    }
    pthread_mutex_init(&p->mu, NULL);
    pthread_condattr_t cv_attr;
    pthread_condattr_init(&cv_attr);
    pthread_condattr_setclock(&cv_attr, CLOCK_MONOTONIC);
    pthread_cond_init(&p->cv, &cv_attr);
    pthread_condattr_destroy(&cv_attr);
    memcpy(p->host, host, hlen + 1);
    if (ulen > 0) memcpy(p->username, username, ulen + 1);
    if (plen > 0) memcpy(p->password, password, plen + 1);
    p->port = port;
    p->db = db;
    p->proto_ver = proto_ver;
    p->timeout_ms = timeout_ms;
    p->max_conns = max_conns;
    p->idle = (valkeyContext **)calloc((size_t)max_conns, sizeof(valkeyContext *));
    if (!p->idle) {
        pthread_cond_destroy(&p->cv);
        pthread_mutex_destroy(&p->mu);
        free(p);
        set_err("out of memory allocating redis pool slots");
        return 0;
    }
    valkeyContext *initial = pool_dial(p);
    if (!initial) {
        free(p->idle);
        pthread_cond_destroy(&p->cv);
        pthread_mutex_destroy(&p->mu);
        free(p);
        return 0;
    }
    p->idle[0] = initial;
    p->idle_count = 1;

    pthread_mutex_lock(&g_pools_mu);
    int64_t slot = 0;
    for (int i = 1; i < AVANT_REDIS_MAX_POOLS; i++) {
        if (!g_pools[i]) {
            p->gen = g_pool_gen++;
            g_pools[i] = p;
            slot = (int64_t)((p->gen << 8) | (uint64_t)i);
            break;
        }
    }
    pthread_mutex_unlock(&g_pools_mu);
    if (slot == 0) {
        valkeyFree(initial);
        free(p->idle);
        pthread_cond_destroy(&p->cv);
        pthread_mutex_destroy(&p->mu);
        free(p);
        set_err("too many active redis pools");
        return 0;
    }
    g_last_err[0] = '\0';
    return slot;
}

void avant_redis_pool_close(int64_t pool_id) {
    if (pool_id <= 0) return;
    int slot = (int)(pool_id & 0xff);
    uint64_t gen = (uint64_t)pool_id >> 8;
    if (slot <= 0 || slot >= AVANT_REDIS_MAX_POOLS || gen == 0) return;
    pthread_mutex_lock(&g_pools_mu);
    AvantRedisPool *p = g_pools[slot];
    if (!p || p->gen != gen) {
        pthread_mutex_unlock(&g_pools_mu);
        return;
    }
    g_pools[slot] = NULL;
    pthread_mutex_unlock(&g_pools_mu);

    pthread_mutex_lock(&p->mu);
    p->closed = 1;
    for (int32_t i = 0; i < p->idle_count; i++) {
        if (p->idle[i]) valkeyFree(p->idle[i]);
    }
    p->idle_count = 0;
    pthread_cond_broadcast(&p->cv);
    while (p->active_count > 0 || p->waiters > 0) {
        pthread_cond_wait(&p->cv, &p->mu);
    }
    pthread_mutex_unlock(&p->mu);

    free(p->idle);
    pthread_cond_destroy(&p->cv);
    pthread_mutex_destroy(&p->mu);
    free(p);
}

static int pool_checkout(int64_t pool_id, AvantRedisPool **out_p, valkeyContext **out_c, int *out_from_idle) {
    int slot = (int)(pool_id & 0xff);
    uint64_t gen = (uint64_t)pool_id >> 8;
    if (pool_id <= 0 || slot <= 0 || slot >= AVANT_REDIS_MAX_POOLS || gen == 0) {
        set_err("pool closed");
        return -1;
    }
    pthread_mutex_lock(&g_pools_mu);
    AvantRedisPool *p = g_pools[slot];
    if (!p || p->gen != gen) {
        pthread_mutex_unlock(&g_pools_mu);
        set_err("pool closed");
        return -1;
    }
    pthread_mutex_lock(&p->mu);
    pthread_mutex_unlock(&g_pools_mu);

    struct timespec deadline;
    int has_deadline = (p->timeout_ms > 0);
    if (has_deadline) {
        clock_gettime(CLOCK_MONOTONIC, &deadline);
        int64_t ms = p->timeout_ms;
        if (ms > 3153600000000LL) ms = 3153600000000LL;
        deadline.tv_sec += (time_t)(ms / 1000);
        deadline.tv_nsec += (long)((ms % 1000) * 1000000L);
        if (deadline.tv_nsec >= 1000000000L) {
            deadline.tv_sec += 1;
            deadline.tv_nsec -= 1000000000L;
        }
    }

    valkeyContext *c = NULL;
    while (!p->closed) {
        if (p->idle_count > 0) {
            c = p->idle[--p->idle_count];
            p->active_count++;
            break;
        }
        if (p->active_count < p->max_conns) {
            p->active_count++;
            break;
        }
        p->waiters++;
        int wait_rc = 0;
        if (has_deadline) {
            wait_rc = pthread_cond_timedwait(&p->cv, &p->mu, &deadline);
        } else {
            pthread_cond_wait(&p->cv, &p->mu);
        }
        p->waiters--;
        if (wait_rc == ETIMEDOUT) {
            if (p->closed && p->active_count == 0 && p->waiters == 0) {
                pthread_cond_broadcast(&p->cv);
            }
            pthread_mutex_unlock(&p->mu);
            set_err("pool acquire timeout");
            return -1;
        }
    }
    if (p->closed) {
        if (p->active_count == 0 && p->waiters == 0) {
            pthread_cond_broadcast(&p->cv);
        }
        pthread_mutex_unlock(&p->mu);
        set_err("pool closed");
        return -1;
    }
    pthread_mutex_unlock(&p->mu);

    *out_p = p;
    *out_from_idle = (c != NULL);
    *out_c = c ? c : pool_dial(p);
    return 0;
}

static void pool_checkin(AvantRedisPool *p, valkeyContext *c) {
    pthread_mutex_lock(&p->mu);
    p->active_count--;
    if (c) {
        if (p->closed || p->idle_count >= p->max_conns) {
            valkeyFree(c);
        } else {
            p->idle[p->idle_count++] = c;
        }
    }
    if (p->closed) {
        pthread_cond_broadcast(&p->cv);
    } else {
        pthread_cond_signal(&p->cv);
    }
    pthread_mutex_unlock(&p->mu);
}

static void *pool_exec_argv(int64_t pool_id, int argc, const char **argv, const size_t *lens) {
    AvantRedisPool *p = NULL;
    valkeyContext *c = NULL;
    int from_idle = 0;
    if (pool_checkout(pool_id, &p, &c, &from_idle) != 0) {
        return NULL;
    }
    void *reply = NULL;
    if (c) {
        errno = 0;
        reply = drain_attr_reply(c, valkeyCommandArgv(c, argc, argv, lens));
        if (!reply && c->err && from_idle &&
            (c->err == VALKEY_ERR_EOF ||
             (c->err == VALKEY_ERR_IO && (errno == ECONNRESET || errno == EPIPE)))) {
            valkeyFree(c);
            c = pool_dial(p);
            if (c) {
                reply = drain_attr_reply(c, valkeyCommandArgv(c, argc, argv, lens));
            }
        }
        if (!reply && c) {
            set_err(c->err ? c->errstr : "command failed");
            valkeyFree(c);
            c = NULL;
        }
    }
    pool_checkin(p, c);
    return reply;
}

void *avant_redis_pool_command1(int64_t pool_id, const char *a0, int64_t l0) {
    const char *argv[1] = {a0};
    size_t lens[1] = {(size_t)l0};
    return pool_exec_argv(pool_id, 1, argv, lens);
}

void *avant_redis_pool_command2(int64_t pool_id, const char *a0, int64_t l0, const char *a1, int64_t l1) {
    const char *argv[2] = {a0, a1};
    size_t lens[2] = {(size_t)l0, (size_t)l1};
    return pool_exec_argv(pool_id, 2, argv, lens);
}

void *avant_redis_pool_command3(int64_t pool_id, const char *a0, int64_t l0, const char *a1, int64_t l1,
                                const char *a2, int64_t l2) {
    const char *argv[3] = {a0, a1, a2};
    size_t lens[3] = {(size_t)l0, (size_t)l1, (size_t)l2};
    return pool_exec_argv(pool_id, 3, argv, lens);
}

void *avant_redis_pool_set_bytes(int64_t pool_id, const char *key, int64_t klen, const uint8_t *val, int64_t vlen) {
    if (klen < 0 || vlen < 0 || (klen > 0 && !key) || (vlen > 0 && !val)) {
        set_err("invalid argument");
        return NULL;
    }
    const char *argv[3] = {"SET", key ? key : "", val ? (const char *)val : ""};
    size_t lens[3] = {3, (size_t)klen, (size_t)vlen};
    return pool_exec_argv(pool_id, 3, argv, lens);
}

void *avant_redis_pool_set_px_bytes(int64_t pool_id, const char *key, int64_t klen, const uint8_t *val, int64_t vlen,
                                    int64_t px_ms, int32_t nx) {
    if (klen < 0 || vlen < 0 || px_ms <= 0 || (klen > 0 && !key) || (vlen > 0 && !val)) {
        set_err("invalid set_px_bytes arguments");
        return NULL;
    }
    char pxbuf[32];
    int pxlen = snprintf(pxbuf, sizeof(pxbuf), "%lld", (long long)px_ms);
    const char *argv[6] = {"SET", key ? key : "", val ? (const char *)val : "", "PX", pxbuf, "NX"};
    size_t lens[6] = {3, (size_t)klen, (size_t)vlen, 2, (size_t)pxlen, 2};
    return pool_exec_argv(pool_id, nx ? 6 : 5, argv, lens);
}

void *avant_redis_cluster_get(int64_t cluster_id, const char *key, int64_t klen) {
    if (klen < 0 || (klen > 0 && !key)) {
        set_err("invalid argument");
        return NULL;
    }
    valkeyClusterContext *cc = NULL;
    AvantRedisCluster *h = cluster_acquire(cluster_id, &cc);
    if (!h) return NULL;
    const char *argv[2] = {"GET", key ? key : ""};
    size_t lens[2] = {3, (size_t)klen};
    void *reply = valkeyClusterCommandArgv(cc, 2, argv, lens);
    if (!reply) set_err(cc->err ? cc->errstr : "cluster command failed");
    cluster_release(h, 1);
    return reply;
}

void *avant_redis_cluster_set_bytes(int64_t cluster_id, const char *key, int64_t klen, const uint8_t *val, int64_t vlen) {
    if (klen < 0 || vlen < 0 || (klen > 0 && !key) || (vlen > 0 && !val)) {
        set_err("invalid argument");
        return NULL;
    }
    valkeyClusterContext *cc = NULL;
    AvantRedisCluster *h = cluster_acquire(cluster_id, &cc);
    if (!h) return NULL;
    const char *argv[3] = {"SET", key ? key : "", val ? (const char *)val : ""};
    size_t lens[3] = {3, (size_t)klen, (size_t)vlen};
    void *reply = valkeyClusterCommandArgv(cc, 3, argv, lens);
    if (!reply) set_err(cc->err ? cc->errstr : "cluster command failed");
    cluster_release(h, 1);
    return reply;
}

void *avant_redis_cluster_set_px_bytes(int64_t cluster_id, const char *key, int64_t klen, const uint8_t *val, int64_t vlen,
                                       int64_t px_ms, int32_t nx) {
    if (klen < 0 || vlen < 0 || px_ms <= 0 || (klen > 0 && !key) || (vlen > 0 && !val)) {
        set_err("invalid set_px_bytes arguments");
        return NULL;
    }
    valkeyClusterContext *cc = NULL;
    AvantRedisCluster *h = cluster_acquire(cluster_id, &cc);
    if (!h) return NULL;
    char pxbuf[32];
    int pxlen = snprintf(pxbuf, sizeof(pxbuf), "%lld", (long long)px_ms);
    const char *argv[6] = {"SET", key ? key : "", val ? (const char *)val : "", "PX", pxbuf, "NX"};
    size_t lens[6] = {3, (size_t)klen, (size_t)vlen, 2, (size_t)pxlen, 2};
    void *reply = valkeyClusterCommandArgv(cc, nx ? 6 : 5, argv, lens);
    if (!reply) set_err(cc->err ? cc->errstr : "cluster command failed");
    cluster_release(h, 1);
    return reply;
}

void *avant_redis_pool_command_packed(int64_t pool_id, const uint8_t *pack, int64_t pack_len) {
    int argc = 0;
    const char *s_argv[AVANT_REDIS_STACK_ARGC];
    size_t s_lens[AVANT_REDIS_STACK_ARGC];
    const char **argv = NULL;
    size_t *lens = NULL;
    if (unpack_argv_buf(pack, pack_len, &argc, s_argv, s_lens, &argv, &lens) != 0) {
        set_err("invalid command arguments");
        return NULL;
    }
    void *reply = pool_exec_argv(pool_id, argc, argv, lens);
    if (argv != s_argv) { free(argv); free(lens); }
    return reply;
}

typedef struct {
    int32_t count;
    void **replies;
} AvantRedisBatch;

void *avant_redis_pool_pipeline_packed(int64_t pool_id, const uint8_t *pack, int64_t pack_len) {
    if (!pack || pack_len < 4) {
        set_err("empty pipeline");
        return NULL;
    }
    int32_t ncmds = 0;
    memcpy(&ncmds, pack, 4);
    if (ncmds <= 0) {
        set_err("empty pipeline");
        return NULL;
    }
    AvantRedisPool *p = NULL;
    valkeyContext *c = NULL;
    int from_idle = 0;
    if (pool_checkout(pool_id, &p, &c, &from_idle) != 0) {
        return NULL;
    }
    if (!c) {
        pool_checkin(p, NULL);
        return NULL;
    }
    int64_t off = 4;
    for (int32_t i = 0; i < ncmds; i++) {
        if (off + 4 > pack_len) {
            set_err("invalid pipeline batch");
            valkeyFree(c);
            pool_checkin(p, NULL);
            return NULL;
        }
        int32_t cmd_len = 0;
        memcpy(&cmd_len, pack + off, 4);
        off += 4;
        if (cmd_len < 4 || off + cmd_len > pack_len) {
            set_err("invalid pipeline batch");
            valkeyFree(c);
            pool_checkin(p, NULL);
            return NULL;
        }
        int argc = 0;
        const char *s_argv[AVANT_REDIS_STACK_ARGC];
        size_t s_lens[AVANT_REDIS_STACK_ARGC];
        const char **argv = NULL;
        size_t *lens = NULL;
        if (unpack_argv_buf(pack + off, cmd_len, &argc, s_argv, s_lens, &argv, &lens) != 0) {
            set_err("invalid command arguments");
            valkeyFree(c);
            pool_checkin(p, NULL);
            return NULL;
        }
        int rc = valkeyAppendCommandArgv(c, argc, argv, lens);
        if (argv != s_argv) { free(argv); free(lens); }
        if (rc != VALKEY_OK) {
            set_err(c->err ? c->errstr : "pipeline append failed");
            valkeyFree(c);
            pool_checkin(p, NULL);
            return NULL;
        }
        off += cmd_len;
    }
    AvantRedisBatch *batch = (AvantRedisBatch *)calloc(1, sizeof(AvantRedisBatch));
    if (!batch) {
        set_err("out of memory allocating pipeline batch");
        valkeyFree(c);
        pool_checkin(p, NULL);
        return NULL;
    }
    batch->replies = (void **)calloc((size_t)ncmds, sizeof(void *));
    if (!batch->replies) {
        free(batch);
        set_err("out of memory allocating pipeline replies");
        valkeyFree(c);
        pool_checkin(p, NULL);
        return NULL;
    }
    for (int32_t i = 0; i < ncmds; i++) {
        void *reply = NULL;
        int rc = valkeyGetReplyFromReader(c, &reply);
        if (rc == VALKEY_OK && reply != NULL) {
            reply = drain_attr_reply_buffered(c, reply);
        }
        if (!reply && rc == VALKEY_OK && !c->err) {
            rc = valkeyGetReply(c, &reply);
            if (rc == VALKEY_OK) {
                reply = drain_attr_reply(c, reply);
                if (!reply) rc = VALKEY_ERR;
            }
        }
        if (rc != VALKEY_OK || !reply) {
            set_err(c->err ? c->errstr : "pipeline get reply failed");
            for (int32_t j = 0; j < batch->count; j++) {
                if (batch->replies[j]) freeReplyObject(batch->replies[j]);
            }
            free(batch->replies);
            free(batch);
            valkeyFree(c);
            pool_checkin(p, NULL);
            return NULL;
        }
        batch->replies[batch->count++] = reply;
    }
    pool_checkin(p, c);
    return batch;
}

int32_t avant_redis_batch_len(void *b) {
    return b ? ((AvantRedisBatch *)b)->count : 0;
}

void *avant_redis_batch_get(void *b, int64_t idx) {
    if (!b) return NULL;
    AvantRedisBatch *batch = (AvantRedisBatch *)b;
    if (idx < 0 || idx >= batch->count) return NULL;
    return batch->replies[idx];
}

void *avant_redis_cluster_pipeline_packed(int64_t cluster_id, const uint8_t *pack, int64_t pack_len) {
    if (!pack || pack_len < 4) {
        set_err("empty pipeline");
        return NULL;
    }
    int32_t ncmds = 0;
    memcpy(&ncmds, pack, 4);
    if (ncmds <= 0) {
        set_err("empty pipeline");
        return NULL;
    }
    valkeyClusterContext *cc = NULL;
    AvantRedisCluster *h = cluster_acquire(cluster_id, &cc);
    if (!h) return NULL;

    int64_t off = 4;
    for (int32_t i = 0; i < ncmds; i++) {
        if (off + 4 > pack_len) {
            set_err("invalid pipeline batch");
            valkeyClusterReset(cc);
            cluster_release(h, 1);
            return NULL;
        }
        int32_t cmd_len = 0;
        memcpy(&cmd_len, pack + off, 4);
        off += 4;
        if (cmd_len < 4 || off + cmd_len > pack_len) {
            set_err("invalid pipeline batch");
            valkeyClusterReset(cc);
            cluster_release(h, 1);
            return NULL;
        }
        int argc = 0;
        const char *s_argv[AVANT_REDIS_STACK_ARGC];
        size_t s_lens[AVANT_REDIS_STACK_ARGC];
        const char **argv = NULL;
        size_t *lens = NULL;
        if (unpack_argv_buf(pack + off, cmd_len, &argc, s_argv, s_lens, &argv, &lens) != 0) {
            set_err("invalid command arguments");
            valkeyClusterReset(cc);
            cluster_release(h, 1);
            return NULL;
        }
        int rc = valkeyClusterAppendCommandArgv(cc, argc, argv, lens);
        if (argv != s_argv) { free(argv); free(lens); }
        if (rc != VALKEY_OK) {
            set_err(cc->err ? cc->errstr : "cluster append command failed");
            valkeyClusterReset(cc);
            cluster_release(h, 1);
            return NULL;
        }
        off += cmd_len;
    }

    AvantRedisBatch *batch = (AvantRedisBatch *)calloc(1, sizeof(AvantRedisBatch));
    if (!batch) {
        set_err("out of memory allocating pipeline batch");
        valkeyClusterReset(cc);
        cluster_release(h, 1);
        return NULL;
    }
    batch->replies = (void **)calloc((size_t)ncmds, sizeof(void *));
    if (!batch->replies) {
        free(batch);
        set_err("out of memory allocating pipeline replies");
        valkeyClusterReset(cc);
        cluster_release(h, 1);
        return NULL;
    }
    for (int32_t i = 0; i < ncmds; i++) {
        void *reply = NULL;
        int rc = valkeyClusterGetReply(cc, &reply);
        if (rc != VALKEY_OK || !reply) {
            set_err(cc->err ? cc->errstr : "cluster get reply failed");
            for (int32_t j = 0; j < batch->count; j++) {
                if (batch->replies[j]) freeReplyObject(batch->replies[j]);
            }
            free(batch->replies);
            free(batch);
            valkeyClusterReset(cc);
            cluster_release(h, 1);
            return NULL;
        }
        batch->replies[batch->count++] = reply;
    }
    valkeyClusterReset(cc);
    cluster_release(h, 1);
    return batch;
}

void avant_redis_batch_free(void *b) {
    if (!b) return;
    AvantRedisBatch *batch = (AvantRedisBatch *)b;
    for (int32_t i = 0; i < batch->count; i++) {
        if (batch->replies[i]) freeReplyObject(batch->replies[i]);
    }
    free(batch->replies);
    free(batch);
}
