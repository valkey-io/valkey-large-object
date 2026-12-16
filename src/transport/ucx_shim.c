// Thin C shim over UCP for the `ucx` fabric provider. Every function here is called from the
// single UCX service thread (see `ucx.rs`), so the worker runs in UCS_THREAD_MODE_SINGLE.
//
// The server is always the RMA initiator, as on the libfabric path:
//   BLOB.RDMA_SET -> ucp_get_nbx (pull the client's bytes into a pool segment)
//   BLOB.RDMA_GET -> ucp_put_nbx + ucp_ep_flush_nbx (push, then wait for remote completion)

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <ucp/api/ucp.h>

typedef void (*vlo_done_cb)(void *ctx, int status);

struct vlo_ucx {
    ucp_context_h context;
    ucp_worker_h worker;
    ucp_address_t *address;
    size_t address_len;
};

struct vlo_op {
    vlo_done_cb cb;
    void *ctx;
    ucp_ep_h ep;
    int flush; // put: flush the endpoint before reporting completion
};

const char *vlo_ucx_strerror(int status) { return ucs_status_string((ucs_status_t)status); }

int vlo_ucx_start(struct vlo_ucx **out) {
    struct vlo_ucx *u = calloc(1, sizeof(*u));
    if (u == NULL) return (int)UCS_ERR_NO_MEMORY;

    ucp_config_t *config = NULL;
    ucs_status_t status = ucp_config_read(NULL, NULL, &config);
    if (status != UCS_OK) goto fail;

    ucp_params_t params;
    memset(&params, 0, sizeof(params));
    params.field_mask = UCP_PARAM_FIELD_FEATURES;
    params.features = UCP_FEATURE_RMA;
    status = ucp_init(&params, config, &u->context);
    ucp_config_release(config);
    if (status != UCS_OK) goto fail;

    ucp_worker_params_t worker_params;
    memset(&worker_params, 0, sizeof(worker_params));
    worker_params.field_mask = UCP_WORKER_PARAM_FIELD_THREAD_MODE;
    worker_params.thread_mode = UCS_THREAD_MODE_SINGLE;
    status = ucp_worker_create(u->context, &worker_params, &u->worker);
    if (status != UCS_OK) {
        ucp_cleanup(u->context);
        goto fail;
    }

    status = ucp_worker_get_address(u->worker, &u->address, &u->address_len);
    if (status != UCS_OK) {
        ucp_worker_destroy(u->worker);
        ucp_cleanup(u->context);
        goto fail;
    }
    *out = u;
    return 0;
fail:
    free(u);
    return (int)status;
}

void vlo_ucx_stop(struct vlo_ucx *u) {
    ucp_worker_release_address(u->worker, u->address);
    ucp_worker_destroy(u->worker);
    ucp_cleanup(u->context);
    free(u);
}

const uint8_t *vlo_ucx_address(struct vlo_ucx *u, size_t *len) {
    *len = u->address_len;
    return (const uint8_t *)u->address;
}

unsigned vlo_ucx_progress(struct vlo_ucx *u) { return ucp_worker_progress(u->worker); }

// A dead peer fails its outstanding requests through their own callbacks; nothing to do here.
static void vlo_err_cb(void *arg, ucp_ep_h ep, ucs_status_t status) {
    (void)arg;
    (void)ep;
    (void)status;
}

int vlo_ucx_ep_create(struct vlo_ucx *u, const uint8_t *address, void **ep_out) {
    ucp_ep_params_t params;
    memset(&params, 0, sizeof(params));
    params.field_mask = UCP_EP_PARAM_FIELD_REMOTE_ADDRESS | UCP_EP_PARAM_FIELD_ERR_HANDLING_MODE |
                        UCP_EP_PARAM_FIELD_ERR_HANDLER;
    params.address = (const ucp_address_t *)address;
    params.err_mode = UCP_ERR_HANDLING_MODE_PEER;
    params.err_handler.cb = vlo_err_cb;
    params.err_handler.arg = NULL;
    ucp_ep_h ep = NULL;
    ucs_status_t status = ucp_ep_create(u->worker, &params, &ep);
    if (status != UCS_OK) return (int)status;
    *ep_out = ep;
    return 0;
}

void vlo_ucx_ep_close(void *ep) {
    ucp_request_param_t param;
    memset(&param, 0, sizeof(param));
    param.op_attr_mask = UCP_OP_ATTR_FIELD_FLAGS;
    param.flags = UCP_EP_CLOSE_FLAG_FORCE;
    ucs_status_ptr_t request = ucp_ep_close_nbx((ucp_ep_h)ep, &param);
    if (UCS_PTR_IS_PTR(request)) ucp_request_free(request);
}

int vlo_ucx_rkey_unpack(void *ep, const uint8_t *packed, void **rkey_out) {
    ucp_rkey_h rkey = NULL;
    ucs_status_t status = ucp_ep_rkey_unpack((ucp_ep_h)ep, packed, &rkey);
    if (status != UCS_OK) return (int)status;
    *rkey_out = rkey;
    return 0;
}

void vlo_ucx_rkey_destroy(void *rkey) { ucp_rkey_destroy((ucp_rkey_h)rkey); }

int vlo_ucx_mem_map(struct vlo_ucx *u, void *address, size_t length, void **memh_out) {
    ucp_mem_map_params_t params;
    memset(&params, 0, sizeof(params));
    params.field_mask = UCP_MEM_MAP_PARAM_FIELD_ADDRESS | UCP_MEM_MAP_PARAM_FIELD_LENGTH;
    params.address = address;
    params.length = length;
    ucp_mem_h memh = NULL;
    ucs_status_t status = ucp_mem_map(u->context, &params, &memh);
    if (status != UCS_OK) return (int)status;
    *memh_out = memh;
    return 0;
}

void vlo_ucx_mem_unmap(struct vlo_ucx *u, void *memh) { ucp_mem_unmap(u->context, (ucp_mem_h)memh); }

static void vlo_finish(struct vlo_op *op, ucs_status_t status) {
    op->cb(op->ctx, (int)status);
    free(op);
}

static void vlo_send_cb(void *request, ucs_status_t status, void *user_data);

// Returns 1 when the flush finished inline, 0 when `vlo_send_cb` will run later, <0 on error.
static int vlo_start_flush(struct vlo_op *op) {
    ucp_request_param_t param;
    memset(&param, 0, sizeof(param));
    param.op_attr_mask = UCP_OP_ATTR_FIELD_CALLBACK | UCP_OP_ATTR_FIELD_USER_DATA;
    param.cb.send = vlo_send_cb;
    param.user_data = op;
    op->flush = 0;
    ucs_status_ptr_t request = ucp_ep_flush_nbx(op->ep, &param);
    if (request == NULL) return 1;
    if (UCS_PTR_IS_ERR(request)) return (int)UCS_PTR_STATUS(request);
    return 0;
}

static void vlo_send_cb(void *request, ucs_status_t status, void *user_data) {
    struct vlo_op *op = user_data;
    ucp_request_free(request);
    if (status == UCS_OK && op->flush) {
        int rc = vlo_start_flush(op);
        if (rc == 0) return;
        vlo_finish(op, rc == 1 ? UCS_OK : (ucs_status_t)rc);
        return;
    }
    vlo_finish(op, status);
}

// Both return 1 when the operation completed inline (no callback), 0 when `cb` will be called
// from a later `vlo_ucx_progress`, and a negative ucs_status_t on failure (no callback).
static int vlo_rma(int is_put, void *ep, void *rkey, void *local, size_t length,
                   uint64_t remote_address, void *memh, vlo_done_cb cb, void *ctx) {
    struct vlo_op *op = malloc(sizeof(*op));
    if (op == NULL) return (int)UCS_ERR_NO_MEMORY;
    op->cb = cb;
    op->ctx = ctx;
    op->ep = (ucp_ep_h)ep;
    op->flush = is_put;

    ucp_request_param_t param;
    memset(&param, 0, sizeof(param));
    param.op_attr_mask = UCP_OP_ATTR_FIELD_CALLBACK | UCP_OP_ATTR_FIELD_USER_DATA;
    param.cb.send = vlo_send_cb;
    param.user_data = op;
    if (memh != NULL) {
        param.op_attr_mask |= UCP_OP_ATTR_FIELD_MEMH;
        param.memh = (ucp_mem_h)memh;
    }
    ucs_status_ptr_t request =
        is_put ? ucp_put_nbx(op->ep, local, length, remote_address, (ucp_rkey_h)rkey, &param)
               : ucp_get_nbx(op->ep, local, length, remote_address, (ucp_rkey_h)rkey, &param);
    if (UCS_PTR_IS_ERR(request)) {
        free(op);
        return (int)UCS_PTR_STATUS(request);
    }
    if (request != NULL) return 0;
    int rc = is_put ? vlo_start_flush(op) : 1;
    if (rc != 0) free(op);
    return rc;
}

int vlo_ucx_get(void *ep, void *rkey, void *local, size_t length, uint64_t remote_address,
                void *memh, vlo_done_cb cb, void *ctx) {
    return vlo_rma(0, ep, rkey, local, length, remote_address, memh, cb, ctx);
}

int vlo_ucx_put(void *ep, void *rkey, const void *local, size_t length, uint64_t remote_address,
                void *memh, vlo_done_cb cb, void *ctx) {
    return vlo_rma(1, ep, rkey, (void *)local, length, remote_address, memh, cb, ctx);
}
