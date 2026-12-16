// Test client for the `ucx` fabric provider of valkey-large-object.
//
// It exposes two buffers to the server over UCX, stores one with BLOB.RDMA_SET (the server pulls
// it), reads it back into the other with BLOB.RDMA_GET (the server pushes it), and compares.
//
//   ucx_client [-h host] [-p port] [-s object-bytes] [-n iterations] [-k key-prefix]
//   ucx_client -a      print a valid UCP worker address as hex and exit
//
// The loop that waits for each reply also progresses the UCX worker. On real RDMA the NIC serves
// the transfer by itself; on TCP or shared memory UCX emulates RMA in software and the target has
// to progress for the bytes to move.

#include <errno.h>
#include <hiredis/hiredis.h>
#include <poll.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <ucp/api/ucp.h>
#include <unistd.h>

static void die(const char *what, ucs_status_t status) {
    fprintf(stderr, "FAIL %s: %s\n", what, ucs_status_string(status));
    exit(1);
}

static double now(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec + ts.tv_nsec / 1e9;
}

static char *to_hex(const void *data, size_t length) {
    static const char digits[] = "0123456789abcdef";
    const unsigned char *bytes = data;
    char *hex = malloc(length * 2 + 1);
    for (size_t i = 0; i < length; i++) {
        hex[2 * i] = digits[bytes[i] >> 4];
        hex[2 * i + 1] = digits[bytes[i] & 15];
    }
    hex[length * 2] = 0;
    return hex;
}

// CRC32C (Castagnoli), bitwise; fine for a test client.
static uint32_t crc32c(const unsigned char *data, size_t length) {
    uint32_t crc = 0xFFFFFFFFu;
    for (size_t i = 0; i < length; i++) {
        crc ^= data[i];
        for (int bit = 0; bit < 8; bit++) crc = (crc >> 1) ^ (0x82F63B78u & -(crc & 1));
    }
    return ~crc;
}

// Send one command and progress the UCX worker until its reply arrives.
static redisReply *command(redisContext *redis, ucp_worker_h worker, const char *format, ...) {
    va_list arguments;
    va_start(arguments, format);
    redisvAppendCommand(redis, format, arguments);
    va_end(arguments);

    int done = 0;
    while (!done) {
        if (redisBufferWrite(redis, &done) != REDIS_OK) {
            fprintf(stderr, "FAIL write: %s\n", redis->errstr);
            exit(1);
        }
    }
    void *reply = NULL;
    for (;;) {
        while (ucp_worker_progress(worker)) {}
        struct pollfd pfd = {.fd = redis->fd, .events = POLLIN};
        if (poll(&pfd, 1, 0) > 0) {
            if (redisBufferRead(redis) != REDIS_OK) {
                fprintf(stderr, "FAIL read: %s\n", redis->errstr);
                exit(1);
            }
        }
        if (redisGetReplyFromReader(redis, &reply) != REDIS_OK) {
            fprintf(stderr, "FAIL parse: %s\n", redis->errstr);
            exit(1);
        }
        if (reply != NULL) return reply;
    }
}

static void expect_ok(redisReply *reply, const char *what) {
    if (reply->type == REDIS_REPLY_ERROR) {
        fprintf(stderr, "FAIL %s: %s\n", what, reply->str);
        exit(1);
    }
}

int main(int argc, char **argv) {
    const char *host = "127.0.0.1", *prefix = "ucx-test";
    int port = 6379, iterations = 5;
    size_t size = 64u << 20;
    int option;
    int print_address = 0;
    while ((option = getopt(argc, argv, "h:p:s:n:k:a")) != -1) {
        if (option == 'a') print_address = 1;
        if (option == 'h') host = optarg;
        else if (option == 'p') port = atoi(optarg);
        else if (option == 's') size = strtoull(optarg, NULL, 10);
        else if (option == 'n') iterations = atoi(optarg);
        else if (option == 'k') prefix = optarg;
    }

    // UCX: context with RMA, one worker, two registered buffers.
    ucp_config_t *config;
    ucs_status_t status = ucp_config_read(NULL, NULL, &config);
    if (status != UCS_OK) die("ucp_config_read", status);
    ucp_params_t params = {.field_mask = UCP_PARAM_FIELD_FEATURES, .features = UCP_FEATURE_RMA};
    ucp_context_h context;
    status = ucp_init(&params, config, &context);
    ucp_config_release(config);
    if (status != UCS_OK) die("ucp_init", status);

    ucp_worker_params_t worker_params = {.field_mask = UCP_WORKER_PARAM_FIELD_THREAD_MODE,
                                         .thread_mode = UCS_THREAD_MODE_SINGLE};
    ucp_worker_h worker;
    status = ucp_worker_create(context, &worker_params, &worker);
    if (status != UCS_OK) die("ucp_worker_create", status);
    ucp_address_t *address;
    size_t address_length;
    status = ucp_worker_get_address(worker, &address, &address_length);
    if (status != UCS_OK) die("ucp_worker_get_address", status);
    if (print_address) { // -a: print this worker's address as hex and exit
        char *text = to_hex(address, address_length);
        puts(text);
        return 0;
    }

    unsigned char *buffers[2];
    ucp_mem_h handles[2];
    long long ids[2];
    for (int i = 0; i < 2; i++) {
        if (posix_memalign((void **)&buffers[i], 4096, size) != 0) return 1;
        memset(buffers[i], 0, size);
        ucp_mem_map_params_t map = {.field_mask = UCP_MEM_MAP_PARAM_FIELD_ADDRESS |
                                                  UCP_MEM_MAP_PARAM_FIELD_LENGTH,
                                    .address = buffers[i],
                                    .length = size};
        status = ucp_mem_map(context, &map, &handles[i]);
        if (status != UCS_OK) die("ucp_mem_map", status);
    }

    struct timeval timeout = {5, 0};
    redisContext *redis = redisConnectWithTimeout(host, port, timeout);
    if (redis == NULL || redis->err) {
        fprintf(stderr, "FAIL connect %s:%d: %s\n", host, port, redis ? redis->errstr : "oom");
        return 1;
    }

    // Session: exchange worker addresses, then hand over one remote key per buffer.
    char *hex = to_hex(address, address_length);
    redisReply *reply = command(redis, worker, "BLOB.RDMA_HELLO %s", hex);
    expect_ok(reply, "BLOB.RDMA_HELLO");
    printf("hello: client address %zu bytes, server returned %zu address(es)\n", address_length,
           reply->elements);
    freeReplyObject(reply);
    free(hex);

    for (int i = 0; i < 2; i++) {
        void *packed;
        size_t packed_length;
        status = ucp_rkey_pack(context, handles[i], &packed, &packed_length);
        if (status != UCS_OK) die("ucp_rkey_pack", status);
        hex = to_hex(packed, packed_length);
        reply = command(redis, worker, "BLOB.RDMA_REGISTER %s", hex);
        expect_ok(reply, "BLOB.RDMA_REGISTER");
        ids[i] = reply->integer;
        printf("register: buffer %d, packed rkey %zu bytes, id %lld\n", i, packed_length, ids[i]);
        freeReplyObject(reply);
        free(hex);
        ucp_rkey_buffer_release(packed);
    }

    int failures = 0;
    double set_seconds = 0, get_seconds = 0;
    for (int iteration = 0; iteration < iterations; iteration++) {
        unsigned seed = 1234u + iteration;
        for (size_t i = 0; i < size; i++) {
            seed = seed * 1103515245u + 12345u;
            buffers[0][i] = (unsigned char)(seed >> 16);
        }
        memset(buffers[1], 0, size);
        uint32_t crc = crc32c(buffers[0], size);
        char key[128];
        snprintf(key, sizeof(key), "%s-%d", prefix, iteration);

        double start = now();
        reply = command(redis, worker, "BLOB.RDMA_SET %s %llu CRC %u %lld %llu %llu", key,
                        (unsigned long long)size, crc, ids[0],
                        (unsigned long long)(uintptr_t)buffers[0], (unsigned long long)size);
        double set_time = now() - start;
        expect_ok(reply, "BLOB.RDMA_SET");
        freeReplyObject(reply);

        start = now();
        reply = command(redis, worker, "BLOB.RDMA_GET %s %lld %llu %llu", key, ids[1],
                        (unsigned long long)(uintptr_t)buffers[1], (unsigned long long)size);
        double get_time = now() - start;
        expect_ok(reply, "BLOB.RDMA_GET");
        freeReplyObject(reply);

        int same = memcmp(buffers[0], buffers[1], size) == 0;
        if (!same) failures++;
        if (iteration > 0 || iterations == 1) {
            set_seconds += set_time;
            get_seconds += get_time;
        }
        printf("iteration %d: set %.2f ms, get %.2f ms, data %s\n", iteration, set_time * 1e3,
               get_time * 1e3, same ? "match" : "MISMATCH");
    }
    int timed = iterations > 1 ? iterations - 1 : 1;
    double megabytes = size / 1048576.0;
    printf("object %.1f MiB: set %.0f MiB/s, get %.0f MiB/s (first iteration excluded)\n",
           megabytes, megabytes * timed / set_seconds, megabytes * timed / get_seconds);

    // A wrong CRC must be rejected, and an unknown rkey id must fail cleanly.
    reply = command(redis, worker, "BLOB.RDMA_SET %s-badcrc %llu CRC %u %lld %llu %llu", prefix,
                    (unsigned long long)size, 1u, ids[0], (unsigned long long)(uintptr_t)buffers[0],
                    (unsigned long long)size);
    printf("bad crc: %s\n", reply->type == REDIS_REPLY_ERROR ? reply->str : "ACCEPTED (wrong)");
    if (reply->type != REDIS_REPLY_ERROR) failures++;
    freeReplyObject(reply);
    reply = command(redis, worker, "BLOB.RDMA_GET %s-0 %d %llu %llu", prefix, 99,
                    (unsigned long long)(uintptr_t)buffers[1], (unsigned long long)size);
    printf("unknown rkey id: %s\n", reply->type == REDIS_REPLY_ERROR ? reply->str : "ACCEPTED (wrong)");
    if (reply->type != REDIS_REPLY_ERROR) failures++;
    freeReplyObject(reply);
    // Argument checks that need a live session.
    const char *refused[][2] = {
        {"BLOB.RDMA_HELLO 0000000000000000000000000000000000000000", "second hello"},
        {"BLOB.RDMA_REGISTER zz", "register bad hex"},
        {"BLOB.RDMA_UNREGISTER x", "unregister bad id"},
    };
    for (size_t i = 0; i < sizeof(refused) / sizeof(refused[0]); i++) {
        reply = command(redis, worker, refused[i][0]);
        printf("%s: %s\n", refused[i][1],
               reply->type == REDIS_REPLY_ERROR ? reply->str : "ACCEPTED (wrong)");
        if (reply->type != REDIS_REPLY_ERROR) failures++;
        freeReplyObject(reply);
    }
    reply = command(redis, worker, "BLOB.RDMA_UNREGISTER %d", 9999);
    printf("unregister unknown id: %lld\n", reply->integer);
    if (reply->type != REDIS_REPLY_INTEGER || reply->integer != 0) failures++;
    freeReplyObject(reply);
    reply = command(redis, worker, "BLOB.RDMA_UNREGISTER %lld", ids[1]);
    printf("unregister id %lld: %lld\n", ids[1], reply->integer);
    if (reply->integer != 1) failures++;
    freeReplyObject(reply);

    redisFree(redis);
    for (int i = 0; i < 2; i++) ucp_mem_unmap(context, handles[i]);
    ucp_worker_release_address(worker, address);
    ucp_worker_destroy(worker);
    ucp_cleanup(context);
    printf(failures ? "RESULT: FAIL (%d)\n" : "RESULT: PASS\n", failures);
    return failures ? 1 : 0;
}
