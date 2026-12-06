#include <valkey/valkey.h>
#include <valkey/cluster.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/time.h>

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
    tv.tv_sec = (time_t)(ms / 1000);
    tv.tv_usec = (suseconds_t)((ms % 1000) * 1000);
    return tv;
}

/* ---- Standalone Client ---- */

void *avant_redis_connect(const char *host, int32_t port, int64_t timeout_ms) {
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
    valkeySetPushCallback(c, NULL);
    g_last_err[0] = '\0';
    return c;
}

void *avant_redis_connect_unix(const char *path, int64_t timeout_ms) {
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
    valkeySetPushCallback(c, NULL);
    g_last_err[0] = '\0';
    return c;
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
    int rc = valkeySetTimeout((valkeyContext *)ctx, ms_to_tv(timeout_ms));
    if (rc != VALKEY_OK) set_err(((valkeyContext *)ctx)->errstr);
    return (int32_t)rc;
}

void avant_redis_free(void *ctx) {
    if (ctx) valkeyFree((valkeyContext *)ctx);
}

const char *avant_redis_errstr(void *ctx) {
    if (!ctx) return "connection closed";
    valkeyContext *c = (valkeyContext *)ctx;
    return c->err ? c->errstr : g_last_err;
}

static int unpack_argv(const uint8_t *pack, int64_t pack_len, int *out_argc, const char ***out_argv, size_t **out_lens) {
    if (!pack || pack_len < 4) return -1;
    int32_t argc = 0;
    memcpy(&argc, pack, 4);
    if (argc <= 0) return -1;
    const char **argv = (const char **)malloc((size_t)argc * sizeof(char *));
    size_t *lens = (size_t *)malloc((size_t)argc * sizeof(size_t));
    if (!argv || !lens) {
        free(argv);
        free(lens);
        return -1;
    }
    int64_t off = 4;
    for (int32_t i = 0; i < argc; i++) {
        if (off + 4 > pack_len) {
            free(argv);
            free(lens);
            return -1;
        }
        int32_t n = 0;
        memcpy(&n, pack + off, 4);
        off += 4;
        if (n < 0 || off + n > pack_len) {
            free(argv);
            free(lens);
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

void *avant_redis_command_packed(void *ctx, const uint8_t *pack, int64_t pack_len) {
    if (!ctx) return NULL;
    int argc = 0;
    const char **argv = NULL;
    size_t *lens = NULL;
    if (unpack_argv(pack, pack_len, &argc, &argv, &lens) != 0) return NULL;
    void *reply = valkeyCommandArgv((valkeyContext *)ctx, argc, argv, lens);
    free(argv);
    free(lens);
    return reply;
}

int32_t avant_redis_append_packed(void *ctx, const uint8_t *pack, int64_t pack_len) {
    if (!ctx) return -1;
    int argc = 0;
    const char **argv = NULL;
    size_t *lens = NULL;
    if (unpack_argv(pack, pack_len, &argc, &argv, &lens) != 0) return -1;
    int rc = valkeyAppendCommandArgv((valkeyContext *)ctx, argc, argv, lens);
    free(argv);
    free(lens);
    return (int32_t)rc;
}

void *avant_redis_get_reply(void *ctx) {
    if (!ctx) return NULL;
    void *reply = NULL;
    if (valkeyGetReply((valkeyContext *)ctx, &reply) != VALKEY_OK) return NULL;
    return reply;
}

/* ---- Cluster Client ---- */

void *avant_redis_cluster_connect(const char *initial_nodes, int64_t timeout_ms, const char *username, const char *password) {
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
    return cc;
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
    int rc = valkeyClusterSetOptionTimeout((valkeyClusterContext *)ctx, ms_to_tv(timeout_ms));
    if (rc != VALKEY_OK) set_err(((valkeyClusterContext *)ctx)->errstr);
    return (int32_t)rc;
}

void avant_redis_cluster_free(void *ctx) {
    if (ctx) valkeyClusterFree((valkeyClusterContext *)ctx);
}

const char *avant_redis_cluster_errstr(void *ctx) {
    if (!ctx) return "cluster connection closed";
    valkeyClusterContext *cc = (valkeyClusterContext *)ctx;
    return cc->err ? cc->errstr : g_last_err;
}

void *avant_redis_cluster_command_packed(void *ctx, const uint8_t *pack, int64_t pack_len) {
    if (!ctx) return NULL;
    int argc = 0;
    const char **argv = NULL;
    size_t *lens = NULL;
    if (unpack_argv(pack, pack_len, &argc, &argv, &lens) != 0) return NULL;
    void *reply = valkeyClusterCommandArgv((valkeyClusterContext *)ctx, argc, argv, lens);
    free(argv);
    free(lens);
    return reply;
}

int32_t avant_redis_cluster_append_packed(void *ctx, const uint8_t *pack, int64_t pack_len) {
    if (!ctx) return -1;
    int argc = 0;
    const char **argv = NULL;
    size_t *lens = NULL;
    if (unpack_argv(pack, pack_len, &argc, &argv, &lens) != 0) return -1;
    int rc = valkeyClusterAppendCommandArgv((valkeyClusterContext *)ctx, argc, argv, lens);
    free(argv);
    free(lens);
    return (int32_t)rc;
}

void *avant_redis_cluster_get_reply(void *ctx) {
    if (!ctx) return NULL;
    void *reply = NULL;
    if (valkeyClusterGetReply((valkeyClusterContext *)ctx, &reply) != VALKEY_OK) return NULL;
    return reply;
}

void avant_redis_cluster_reset(void *ctx) {
    if (ctx) valkeyClusterReset((valkeyClusterContext *)ctx);
}

int32_t avant_redis_cluster_update_slotmap(void *ctx) {
    if (!ctx) {
        set_err("cluster connection closed");
        return -1;
    }
    int rc = valkeyClusterUpdateSlotmap((valkeyClusterContext *)ctx);
    if (rc != VALKEY_OK) set_err(((valkeyClusterContext *)ctx)->errstr);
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
    return r ? (const uint8_t *)((valkeyReply *)r)->str : NULL;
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
