#include <hiredis/hiredis.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/time.h>

static _Thread_local char g_last_err[256];

static void set_err(const char *src) {
    if (!src || !src[0]) src = "unknown redis error";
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

void *avant_redis_connect(const char *host, int32_t port, int64_t timeout_ms) {
    redisContext *c = (timeout_ms > 0)
        ? redisConnectWithTimeout(host, (int)port, ms_to_tv(timeout_ms))
        : redisConnect(host, (int)port);
    if (!c) {
        set_err("out of memory allocating redis context");
        return NULL;
    }
    if (c->err) {
        set_err(c->errstr);
        redisFree(c);
        return NULL;
    }
    g_last_err[0] = '\0';
    return c;
}

void *avant_redis_connect_unix(const char *path, int64_t timeout_ms) {
    redisContext *c = (timeout_ms > 0)
        ? redisConnectUnixWithTimeout(path, ms_to_tv(timeout_ms))
        : redisConnectUnix(path);
    if (!c) {
        set_err("out of memory allocating redis context");
        return NULL;
    }
    if (c->err) {
        set_err(c->errstr);
        redisFree(c);
        return NULL;
    }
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
    int rc = redisSetTimeout((redisContext *)ctx, ms_to_tv(timeout_ms));
    if (rc != REDIS_OK) set_err(((redisContext *)ctx)->errstr);
    return (int32_t)rc;
}

void avant_redis_free(void *ctx) {
    if (ctx) redisFree((redisContext *)ctx);
}

const char *avant_redis_errstr(void *ctx) {
    if (!ctx) return "connection closed";
    redisContext *c = (redisContext *)ctx;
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
    void *reply = redisCommandArgv((redisContext *)ctx, argc, argv, lens);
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
    int rc = redisAppendCommandArgv((redisContext *)ctx, argc, argv, lens);
    free(argv);
    free(lens);
    return (int32_t)rc;
}

void *avant_redis_get_reply(void *ctx) {
    if (!ctx) return NULL;
    void *reply = NULL;
    if (redisGetReply((redisContext *)ctx, &reply) != REDIS_OK) return NULL;
    return reply;
}

int32_t avant_redis_reply_type(void *r) {
    return r ? (int32_t)((redisReply *)r)->type : 0;
}

int64_t avant_redis_reply_int(void *r) {
    return r ? (int64_t)((redisReply *)r)->integer : 0;
}

const uint8_t *avant_redis_reply_str(void *r) {
    return r ? (const uint8_t *)((redisReply *)r)->str : NULL;
}

int64_t avant_redis_reply_len(void *r) {
    return r ? (int64_t)((redisReply *)r)->len : 0;
}

int64_t avant_redis_reply_elements(void *r) {
    return r ? (int64_t)((redisReply *)r)->elements : 0;
}

void *avant_redis_reply_element(void *r, int64_t idx) {
    if (!r) return NULL;
    redisReply *rr = (redisReply *)r;
    if (idx < 0 || (size_t)idx >= rr->elements) return NULL;
    return rr->element[idx];
}

void avant_redis_reply_free(void *r) {
    if (r) freeReplyObject(r);
}
