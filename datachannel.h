
#ifndef DATACHANNEL_H
#define DATACHANNEL_H

#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include <rtc/rtc.h>

#include "error_code.h"
#include "queue.h"
#include "handler_task.h"

typedef enum {
    DC_FLAG_NONE                = 0,
    DC_FLAG_INIT_DONE           = (1 << 0),
    DC_FLAG_SIGNAL_CONNECTED    = (1 << 1),
    DC_FLAG_GATHERING_DONE      = (1 << 2),
    DC_FLAG_DC_OPEN             = (1 << 3),
    DC_FLAG_DC_CLOSED           = (1 << 4),
    DC_FLAG_NEED_RECONNECT      = (1 << 5),
    DC_FLAG_NEED_CLEANUP        = (1 << 6),
    DC_FLAG_TX_AVAILABLE        = (1 << 7),
    DC_FLAG_SEND_SDP            = (1 << 8)
} dc_flag_t ;


// dc_role_t / ROLE_CALLER / ROLE_CALLEE 已移到 queue.h (共用，避免 include 循環)

typedef struct {
    rtcConfiguration config;

    int peer_id; //mos_id
    rtcState peer_state;
    rtcGatheringState ga_state;
    int dc_id;

    uint32_t flags;
    volatile int  running;

    queue_msg_t msg;

    handler_ctx_t *h_ptr;
    dc_role_t role;

} peer_ctx_t;


int dc_init(handler_ctx_t *h_ptr, peer_ctx_t *ctx);
int dc_create_peer(peer_ctx_t *ctx);
int dc_setup_callback(peer_ctx_t *ctx);
int dc_create_channels(peer_ctx_t *ctx, const char *label);
int dc_wait_channels(peer_ctx_t *ctx);
int dc_send_sdp(peer_ctx_t *ctx, const char *type_opt);

int dc_send_adapter(void *user_data, queue_msg_t *msg);
int dc_control_adapter(void *user_data, dc_ctrl_op_t op, queue_msg_t *msg);

// DataChannel open 後，把 app 文字直接走 tunnel 送出 (取代原本走 mqtt)
int dc_send_text(peer_ctx_t *ctx, const char *text);




#endif






