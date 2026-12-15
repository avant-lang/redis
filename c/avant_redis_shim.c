#ifndef _POSIX_C_SOURCE
#define _POSIX_C_SOURCE 200809L
#endif
#include <valkey/valkey.h>
#include <valkey/cluster.h>
#include <errno.h>
#include <pthread.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/time.h>
#include <time.h>

static _Thread_local char g_last_err[256];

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
    int refcount;
    int closed;
} AvantRedisConn;

typedef struct {
    pthread_mutex_t mu;
    valkeyClusterContext *cc;
    int refcount;
    int closed;
} AvantRedisCluster;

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

static AvantRedisCluster *cluster_wrap(valkeyClusterContext *cc) {
    AvantRedisCluster *h = (AvantRedisCluster *)calloc(1, sizeof(AvantRedisCluster));
    if (!h) {
        valkeyClusterFree(cc);
        set_err("out of memory allocating cluster handle");
        return NULL;
    }
    pthread_mutex_init(&h->mu, NULL);
    h->cc = cc;
    h->refcount = 1;
    h->closed = 0;
    return h;
}

static valkeyClusterContext *cluster_acquire(AvantRedisCluster *h) {
    if (!h) return NULL;
    pthread_mutex_lock(&h->mu);
    if (h->closed || !h->cc) {
        pthread_mutex_unlock(&h->mu);
        set_err("cluster connection closed");
        return NULL;
    }
    h->refcount += 1;
    valkeyClusterContext *cc = h->cc;
    pthread_mutex_unlock(&h->mu);
    return cc;
}

static void cluster_release(AvantRedisCluster *h) {
    if (!h) return;
    pthread_mutex_lock(&h->mu);
    h->refcount -= 1;
    int destroy = (h->refcount == 0);
    valkeyClusterContext *cc = destroy ? h->cc : NULL;
    if (destroy) h->cc = NULL;
    pthread_mutex_unlock(&h->mu);
    if (destroy) {
        if (cc) valkeyClusterFree(cc);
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
    return conn_wrap(c);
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
    return conn_wrap(c);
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
    if (rc != VALKEY_OK) set_err(c->err ? c->errstr : "set_timeout failed");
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

const char *avant_redis_errstr(void *ctx) {
    if (!ctx) return "connection closed";
    AvantRedisConn *h = (AvantRedisConn *)ctx;
    valkeyContext *c = conn_acquire(h);
    if (!c) return g_last_err;
    if (c->err) set_err(c->errstr);
    conn_release(h);
    return g_last_err;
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

void *avant_redis_get_reply_buffered(void *ctx) {
    AvantRedisConn *h = (AvantRedisConn *)ctx;
    valkeyContext *c = conn_acquire(h);
    if (!c) return NULL;
    void *reply = NULL;
    int rc = valkeyGetReplyFromReader(c, &reply);
    if (rc == VALKEY_OK && reply != NULL) {
        reply = drain_attr_reply(c, reply);
        if (!reply) rc = VALKEY_ERR;
    }
    if (rc != VALKEY_OK) set_err(c->err ? c->errstr : "get reply failed");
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

/* ---- Cluster Client ---- */

void *avant_redis_cluster_connect(const char *initial_nodes, int64_t timeout_ms, const char *username, const char *password) {
    if (timeout_ms < 0) {
        set_err("invalid timeout");
        return NULL;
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
        return NULL;
    }
    if (cc->err) {
        set_err(cc->errstr);
        valkeyClusterFree(cc);
        return NULL;
    }
    g_last_err[0] = '\0';
    return cluster_wrap(cc);
}

int32_t avant_redis_cluster_set_timeout(void *ctx, int64_t timeout_ms) {
    if (!ctx) {
        set_err("cluster connection closed");
        return -1;
    }
    if (timeout_ms < 0) {
        set_err("invalid timeout");
        return -1;
    }
    AvantRedisCluster *h = (AvantRedisCluster *)ctx;
    valkeyClusterContext *cc = cluster_acquire(h);
    if (!cc) return -1;
    int rc = valkeyClusterSetOptionTimeout(cc, ms_to_tv(timeout_ms));
    if (rc != VALKEY_OK) set_err(cc->errstr);
    cluster_release(h);
    return (int32_t)rc;
}

void avant_redis_cluster_free(void *ctx) {
    AvantRedisCluster *h = (AvantRedisCluster *)ctx;
    if (!h) return;
    pthread_mutex_lock(&h->mu);
    if (h->closed) {
        pthread_mutex_unlock(&h->mu);
        return;
    }
    h->closed = 1;
    pthread_mutex_unlock(&h->mu);
    cluster_release(h);
}

const char *avant_redis_cluster_errstr(void *ctx) {
    if (!ctx) return "cluster connection closed";
    AvantRedisCluster *h = (AvantRedisCluster *)ctx;
    valkeyClusterContext *cc = cluster_acquire(h);
    if (!cc) return g_last_err;
    if (cc->err) set_err(cc->errstr);
    cluster_release(h);
    return g_last_err;
}

void *avant_redis_cluster_command_packed(void *ctx, const uint8_t *pack, int64_t pack_len) {
    AvantRedisCluster *h = (AvantRedisCluster *)ctx;
    valkeyClusterContext *cc = cluster_acquire(h);
    if (!cc) return NULL;
    int argc = 0;
    const char *s_argv[AVANT_REDIS_STACK_ARGC];
    size_t s_lens[AVANT_REDIS_STACK_ARGC];
    const char **argv = NULL;
    size_t *lens = NULL;
    if (unpack_argv_buf(pack, pack_len, &argc, s_argv, s_lens, &argv, &lens) != 0) {
        cluster_release(h);
        set_err("invalid command arguments");
        return NULL;
    }
    void *reply = valkeyClusterCommandArgv(cc, argc, argv, lens);
    if (argv != s_argv) { free(argv); free(lens); }
    if (!reply) set_err(cc->err ? cc->errstr : "cluster command failed");
    cluster_release(h);
    return reply;
}

int32_t avant_redis_cluster_append_packed(void *ctx, const uint8_t *pack, int64_t pack_len) {
    AvantRedisCluster *h = (AvantRedisCluster *)ctx;
    valkeyClusterContext *cc = cluster_acquire(h);
    if (!cc) return -1;
    int argc = 0;
    const char *s_argv[AVANT_REDIS_STACK_ARGC];
    size_t s_lens[AVANT_REDIS_STACK_ARGC];
    const char **argv = NULL;
    size_t *lens = NULL;
    if (unpack_argv_buf(pack, pack_len, &argc, s_argv, s_lens, &argv, &lens) != 0) {
        cluster_release(h);
        set_err("invalid command arguments");
        return -1;
    }
    int rc = valkeyClusterAppendCommandArgv(cc, argc, argv, lens);
    if (argv != s_argv) { free(argv); free(lens); }
    if (rc != VALKEY_OK) set_err(cc->err ? cc->errstr : "cluster append command failed");
    cluster_release(h);
    return (int32_t)rc;
}

void *avant_redis_cluster_get_reply(void *ctx) {
    AvantRedisCluster *h = (AvantRedisCluster *)ctx;
    valkeyClusterContext *cc = cluster_acquire(h);
    if (!cc) return NULL;
    void *reply = NULL;
    int rc = valkeyClusterGetReply(cc, &reply);
    if (rc != VALKEY_OK) set_err(cc->err ? cc->errstr : "cluster get reply failed");
    cluster_release(h);
    return rc == VALKEY_OK ? reply : NULL;
}

void avant_redis_cluster_reset(void *ctx) {
    AvantRedisCluster *h = (AvantRedisCluster *)ctx;
    valkeyClusterContext *cc = cluster_acquire(h);
    if (!cc) return;
    valkeyClusterReset(cc);
    cluster_release(h);
}

int32_t avant_redis_cluster_update_slotmap(void *ctx) {
    if (!ctx) {
        set_err("cluster connection closed");
        return -1;
    }
    AvantRedisCluster *h = (AvantRedisCluster *)ctx;
    valkeyClusterContext *cc = cluster_acquire(h);
    if (!cc) return -1;
    int rc = valkeyClusterUpdateSlotmap(cc);
    if (rc != VALKEY_OK) set_err(cc->err ? cc->errstr : "cluster update_slotmap failed");
    cluster_release(h);
    return (int32_t)rc;
}

int32_t avant_redis_cluster_slot_by_key(const char *key) {
    if (!key) return 0;
    return (int32_t)valkeyClusterGetSlotByKey((char *)key);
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
    int32_t port;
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
    return c;
}

int64_t avant_redis_pool_new(const char *host, int32_t port, int64_t timeout_ms, int32_t max_conns) {
    if (!host || !host[0] || port < 1 || port > 65535 || max_conns <= 0 || timeout_ms < 0) {
        set_err("invalid pool configuration");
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
    size_t hlen = strlen(host);
    if (hlen >= sizeof(p->host)) {
        pthread_cond_destroy(&p->cv);
        pthread_mutex_destroy(&p->mu);
        free(p);
        set_err("redis host name too long");
        return 0;
    }
    memcpy(p->host, host, hlen + 1);
    p->port = port;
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

void *avant_redis_pool_command_packed(int64_t pool_id, const uint8_t *pack, int64_t pack_len) {
    int slot = (int)(pool_id & 0xff);
    uint64_t gen = (uint64_t)pool_id >> 8;
    if (pool_id <= 0 || slot <= 0 || slot >= AVANT_REDIS_MAX_POOLS || gen == 0) {
        set_err("pool closed");
        return NULL;
    }
    int argc = 0;
    const char *s_argv[AVANT_REDIS_STACK_ARGC];
    size_t s_lens[AVANT_REDIS_STACK_ARGC];
    const char **argv = NULL;
    size_t *lens = NULL;
    if (unpack_argv_buf(pack, pack_len, &argc, s_argv, s_lens, &argv, &lens) != 0) {
        set_err("invalid command arguments");
        return NULL;
    }

    pthread_mutex_lock(&g_pools_mu);
    AvantRedisPool *p = g_pools[slot];
    if (!p || p->gen != gen) {
        pthread_mutex_unlock(&g_pools_mu);
        if (argv != s_argv) { free(argv); free(lens); }
        set_err("pool closed");
        return NULL;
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
            if (argv != s_argv) { free(argv); free(lens); }
            set_err("pool acquire timeout");
            return NULL;
        }
    }
    if (p->closed) {
        if (p->active_count == 0 && p->waiters == 0) {
            pthread_cond_broadcast(&p->cv);
        }
        pthread_mutex_unlock(&p->mu);
        if (argv != s_argv) { free(argv); free(lens); }
        set_err("pool closed");
        return NULL;
    }
    pthread_mutex_unlock(&p->mu);

    int from_idle = (c != NULL);
    if (!c) {
        c = pool_dial(p);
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
        if (!reply && c && c->err) {
            set_err(c->errstr);
            valkeyFree(c);
            c = NULL;
        }
    }
    if (argv != s_argv) { free(argv); free(lens); }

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

    return reply;
}
