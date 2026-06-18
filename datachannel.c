#include "datachannel.h"
#include "error_code.h"
#include "handler_task.h"
#include "queue.h"
#include <string.h>

// peerConnection
//        |
//        |---------new pc 1
//        |             |
//        |             |---------new dc (A)
//        |             |---------new dc (B)
//        |
//        |---------new pc 2


// ./testTunnel A
//      -- Caller
//      -- Create peerConnection
//      -- Create DataChannel
//      -- Create offer
//
// ./testTunnel B
//      -- Callee
//      -- Create peerConnection
//      -- Wait DataChannel
//      -- 收到 offer 後 create answer


static char *ice_servers[] = {"stun:stun.l.google.com:19302"}; // "74.125.250.129",//google stun server

// ---------------------- callback ----------------------------
void rtc_logger_cb(rtcLogLevel level, const char *msg) {

    switch (level) {

        case RTC_LOG_INFO:
            printf("[INFO] %s\n", msg);
            break;

        case RTC_LOG_ERROR:
            fprintf(stderr, "[ERROR] %s\n", msg);
            break;

        case RTC_LOG_WARNING:
            printf("[WAR] %s\n", msg);
            break;

        case RTC_LOG_DEBUG:
            printf("[DBUG] %s\n", msg);
            break;
    }
}

//rtcDescriptionCallbackFunc cb
void on_local_description(int pc, const char *sdp, const char *type, void *user_ptr) {

    printf("[DC] Local Description\n");
    printf("[DC] type=%s, sdp=%s\n", type, sdp);

    peer_ctx_t *ctx = (peer_ctx_t *)user_ptr;
    if (!ctx || !ctx->running) {
        return;
    }


    queue_msg_t msg = {0};

    // 丟給task處理
    if (strcmp(type, "offer") == 0) {
        msg.hr.type = MSG_TYPE_MQTT;
        msg.hr.cmd = MSG_CMD_SDP_OFFER;


    }
    msg.hr.type = MSG_TYPE_MQTT;



    ctx->flags |= DC_FLAG_SEND_SDP;
    // 這裡要自己透過 WebSocket 送給 Signal Server(轉送sdp與ice candidate)
    // callback盡可能設置flag讓monitor task 去做傳送...
    // 經了解libdatechannel也有提供websocket API可以使用，但它與libwebsocket差異在：
    // 1. 提供 create->callback->send 已經把邏輯包好可使用
    // 2. 缺點在於很多細節不可自己控制，像是conn state/write buff/poll/event loop/header等等
    // 在signal server這層邏輯會是自己控，故建議還是用libwebsocket較適合也較彈性

}

// rtcCandidateCallbackFunc cb
void on_local_candidate(int pc, const char *cand, const char *mid, void *user_ptr) {

    printf("[DC] Local Candidate mid=%s\n");
    printf("[DC] mid=%s, cand=%s\n", mid, cand);

}

// rtcStateChangeCallbackFunc
// RTC_CONNECTING, RTC_CONNECTED, RTC_DISCONNECTED, RTC_FAILED, RTC_CLOSED.
void on_state_change(int pc, rtcState state, void *user_ptr) {

   peer_ctx_t *ctx = (peer_ctx_t *)user_ptr;
   if (!ctx || !ctx->running) {
       return;
   }

   ctx->peer_state = state;

   switch (ctx->peer_state) {
        case RTC_CONNECTED:
            printf("[DC] (id=%d) peer state: CONNECTED\n", ctx->peer_id);
           ctx->flags |= DC_FLAG_SIGNAL_CONNECTED;
           break;
        case RTC_DISCONNECTED:
           printf("[DC] (id=%d) peer state: DISCONNECTED\n", ctx->peer_id);
           ctx->flags |= DC_FLAG_NEED_CLEANUP;
           break;
        case RTC_FAILED:
           printf("[DC] (id=%d) peer state: FAILED\n", ctx->peer_id);
           ctx->flags |= DC_FLAG_NEED_RECONNECT;
           // 通知主程式重連
           break;
        case RTC_CLOSED:
           printf("[DC] (id=%d) peer state: CLOSED\n", ctx->peer_id);
           ctx->flags |= DC_FLAG_NEED_CLEANUP;
           // 通知主程式清資源
           break;
        default:
           printf("[DC] (id=%d) peer state: UNKNOWN\n", ctx->peer_id);
           break;
   }
}

// rtcSetGatheringStateChangeCallback
// RTC_GATHERING_INPROGRESS or RTC_GATHERING_COMPLETE
void on_gathering_state_change(int pc, rtcGatheringState state, void *user_ptr) {

    peer_ctx_t *ctx = (peer_ctx_t *)user_ptr;
    if (!ctx || !ctx->running) {
        return;
    }

    ctx->ga_state = state;

    switch (ctx->ga_state) {
        case RTC_GATHERING_INPROGRESS:
            printf("[DC] (id=%d) gathering: INPROGRESS\n", ctx->peer_id);
            break;
        case RTC_GATHERING_COMPLETE:
            printf("[DC] (id=%d) gathering: COMPLETE\n", ctx->peer_id);
            ctx->flags |= DC_FLAG_GATHERING_DONE;
            break;
        default:
            printf("[DC] (id=%d) gathering UNKNOWN\n", ctx->peer_id);
            break;
    }
}


// rtcCreateDataChannel cb
void on_dc_open(int id, void *user_ptr) {

    peer_ctx_t *ctx = (peer_ctx_t *)user_ptr;
    if (!ctx || !ctx->running) {
        return;
    }
    ctx->flags |= DC_FLAG_DC_OPEN;
    printf("===== DataChannel Ready =====\n");
}


// rtcMessageCallbackFunc cb
void on_dc_message(int id, const char *message, int size, void *user_ptr) {

    printf("[DC] recv=%s\n", message);
    printf("[DC] len=%d\n", size);

}


void on_dc_closed(int id, void *user_ptr) {

    peer_ctx_t *ctx = (peer_ctx_t *)user_ptr;
    if (!ctx || !ctx->running) {
        return;
    }
    ctx->flags |= DC_FLAG_DC_CLOSED;
    ctx->flags |= DC_FLAG_NEED_CLEANUP;
    printf("===== DataChannel Close =====\n");

}

// rtcBufferedAmountLowCallbackFunc
void on_dc_buffer_low(int id, void *user_ptr) {

    peer_ctx_t *ctx = (peer_ctx_t *)user_ptr;
    if (!ctx || !ctx->running) {
        return;
    }
    ctx->flags |= DC_FLAG_TX_AVAILABLE;
    printf("[DC] Buffer has enough space to transmit packets....\n");
}


void on_datachannel(int pc, int dc, void *user_ptr) {

    peer_ctx_t *ctx = (peer_ctx_t *)user_ptr;
    if (!ctx || !ctx->running) {
        printf("%s() ERROR !!!\n", __func__);
        return;
    }
    ctx->dc_id = dc;

    rtcSetUserPointer(ctx->dc_id, ctx);

    rtcSetOpenCallback(ctx->dc_id, on_dc_open);
    rtcSetClosedCallback(ctx->dc_id, on_dc_closed);
    rtcSetMessageCallback(ctx->dc_id, on_dc_message);
    rtcSetBufferedAmountLowCallback(ctx->dc_id, on_dc_buffer_low);

    char label[64];
    int ret = rtcGetDataChannelLabel(ctx->dc_id, label, sizeof(label));
    // 之後如果有多channel 可以再去by label 儲存對應的 dc_id


}

// ---------------------- wrapper ----------------------------
int dc_init(handler_ctx_t *h_ptr, peer_ctx_t *ctx) {

    if (!h_ptr || !ctx) {
        return DC_ERR_INVALID;
    }

    memset(ctx, 0, sizeof(*ctx));
    ctx->config.iceServers = ice_servers;
    // 加入一筆 stun server 資料
    ctx->config.iceServersCount = 1;
    ctx->h_ptr = h_ptr;
    ctx->running = 1;

    //rtcInitLogger(RTC_LOG_VERBOSE, rtc_logger_cb);
    return DC_SUCCESS;
}


int dc_create_peer(peer_ctx_t *ctx) {

    if (!ctx) {
        return DC_ERR_INVALID;
    }

    ctx->peer_id = rtcCreatePeerConnection(&ctx->config);
    if (ctx->peer_id < 0) {
        return DC_ERR_PEER_CONNCETION;
    }

    rtcSetUserPointer(ctx->peer_id, ctx);
    return DC_SUCCESS;
}


int dc_setup_callback(peer_ctx_t *ctx) {

    if (!ctx) {
        return DC_ERR_INVALID;
    }

    // 當本地 SDP 完成時觸發
    rtcSetLocalDescriptionCallback(ctx->peer_id, on_local_description);

    // 當本地 ICE candidate 產生時觸發
    rtcSetLocalCandidateCallback(ctx->peer_id, on_local_candidate);

    // 回報 peerConnection 狀態
    rtcSetStateChangeCallback(ctx->peer_id, on_state_change);

    // 回報 ICE candidate gathering 狀態
    rtcSetGatheringStateChangeCallback(ctx->peer_id, on_gathering_state_change);

    return DC_SUCCESS;
}


// A 建立channel，則B  wait_cahnnels 拿 dc_id
int dc_create_channels(peer_ctx_t *ctx,  const char *label) {

    if (!ctx) {
        return DC_ERR_INVALID;
    }

    ctx->dc_id = rtcCreateDataChannel(ctx->peer_id, label);
    if (ctx->dc_id < 0) {
        printf("[DC] DataChannel Create failed !!\n");
        return DC_ERR_DATACHANNEL;
    }

    rtcSetUserPointer(ctx->dc_id, ctx);

    rtcSetOpenCallback(ctx->dc_id, on_dc_open);
    rtcSetClosedCallback(ctx->dc_id, on_dc_closed);
    rtcSetMessageCallback(ctx->dc_id, on_dc_message);
    rtcSetBufferedAmountLowCallback(ctx->dc_id, on_dc_buffer_low);

    return DC_SUCCESS;
}



int dc_wait_channels(peer_ctx_t *ctx) {

    if (!ctx) {
        return DC_ERR_INVALID;
    }

    rtcSetDataChannelCallback(ctx->peer_id, on_datachannel);
    return DC_SUCCESS;
}

// type (optional): offer, answer, pranswer, or rollback or (NULL for autodetection).
int dc_send_sdp(peer_ctx_t *ctx, const char *type_opt) {

    if (!ctx) {
        return DC_ERR_INVALID;
    }
    return rtcSetLocalDescription(ctx->peer_id, type_opt);
}

int dc_send_adapter(void *user_data, queue_msg_t *msg) {

    peer_ctx_t *dc_ctx = (peer_ctx_t *)user_data;
    if (!dc_ctx || !msg || !msg->payload) {
        return DC_ERR_INVALID;
    }

    int *to = &msg->hr.dc_ctr.to_dcid;
    uint32_t *len = &msg->hr.payload_len;
    if (!to || *len == 0) {
        return DC_ERR_INVALID;
    }
    *len += sizeof(msg->hr);

    return rtcSendMessage(*to, (const char*)msg->payload, *len);
}


