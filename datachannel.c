#include "datachannel.h"
#include "error_code.h"
#include "handler_task.h"
#include "queue.h"
#include <rtc/rtc.h>
#include <stdio.h>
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

    // 本地 SDP 產生了，要往外送。但 DC 不知道對方 topic，所以只帶 pc 當關聯鍵，
    // 丟到 handler 的 rx_queue，由 handler 用 pc_id 反查 peer table 找出 topic 再路由。
    size_t sdp_len = strlen(sdp);
    queue_msg_t msg = {0};
    msg.hr.type = MSG_TYPE_TASK;
    msg.hr.src = MSG_SRC_LOCAL_DC;          // 本地產生 -> 往外送
    msg.hr.dc_ctr.pc_id = pc;               // 關聯鍵 (handler 靠它找 topic)
    msg.hr.dc_ctr.dc_id = ctx->dc_id;
    msg.hr.payload_len = (uint32_t)sdp_len;

    if (strcmp(type, "offer") == 0) {
        msg.hr.cmd = MSG_CMD_SDP_OFFER;
    } else if (strcmp(type, "answer") == 0) {
        msg.hr.cmd = MSG_CMD_SDP_ANSWER;
    } else {
        return; // pranswer/rollback 不處理
    }

    msg.payload = malloc(sdp_len + 1);      // 由 rx_task 接手 (move) 或釋放
    if (!msg.payload) {
        return;
    }
    memcpy(msg.payload, sdp, sdp_len + 1);

    handler_put_rx(ctx->h_ptr, &msg);
}

// rtcCandidateCallbackFunc cb
void on_local_candidate(int pc, const char *cand, const char *mid, void *user_ptr) {

    printf("[DC] Local Candidate mid=%s, cand=%s\n", mid, cand);

    peer_ctx_t *ctx = (peer_ctx_t *)user_ptr;
    if (!ctx || !ctx->running || !cand) {
        return;
    }

    // 跟 SDP 同樣的 pattern：trickle ICE，本地 candidate 帶 pc 丟給 handler 路由到對端 topic。
    size_t cand_len = strlen(cand);
    queue_msg_t msg = {0};
    msg.hr.type = MSG_TYPE_TASK;
    msg.hr.cmd = MSG_CMD_ICE_CANDIDATE;
    msg.hr.src = MSG_SRC_LOCAL_DC;
    msg.hr.dc_ctr.pc_id = pc;
    msg.hr.payload_len = (uint32_t)cand_len;
    if (mid) {
        snprintf(msg.hr.dc_ctr.cand_mid, sizeof(msg.hr.dc_ctr.cand_mid), "%s", mid);
    }

    msg.payload = malloc(cand_len + 1);
    if (!msg.payload) {
        return;
    }
    memcpy(msg.payload, cand, cand_len + 1);

    handler_put_rx(ctx->h_ptr, &msg);
}


// 通知 handler「這個 pc 對應的 peer 已斷線」，handler 會釋放 peer table 那一列，
// 之後使用者按 p2p 就能重新協商 (見 on_state_change)。
// 注意：一定要用 callback 傳進來的「實際 pc」，不能用 ctx->peer_id —— RESET 會改寫 ctx->peer_id，
// 舊 pc 的關閉回呼若用 ctx->peer_id 會誤報成新 pc，把剛建立的新 session 給釋放掉 (race)。
static void dc_notify_peer_down(peer_ctx_t *ctx, int pc) {
    if (!ctx || !ctx->h_ptr || pc <= 0) {
        return;
    }
    queue_msg_t msg = {0};
    msg.hr.type = MSG_TYPE_TASK;
    msg.hr.cmd  = MSG_CMD_PEER_DOWN;
    msg.hr.src  = MSG_SRC_LOCAL_DC;
    msg.hr.dc_ctr.pc_id = pc;             // 用實際關閉的 pc 讓 handler 反查是哪個 peer
    handler_put_rx(ctx->h_ptr, &msg);
}

static void dc_print_selected_pair(int pc) {

    char local[1024] = {0};
    char remote[1024] = {0};

    // 注意：libdatachannel 的字串 getter 回傳「寫入的位元組數」(>0 成功)，不是 0=成功。
    // 只有負值才是錯誤碼 (RTC_ERR_*：-1 invalid / -2 failure / -3 not_avail / -4 too_small)。
    // 所以之前看到的 rc=83 其實是「成功、寫了 83 bytes」，被 rc==0 的判斷擋掉了。
    // 另外：candidate pair 只有在 CONNECTED 之後才選得出來；gathering 剛 COMPLETE 時
    // 通常還沒選定，會回 -3 (RTC_ERR_NOT_AVAIL)，屬正常，不是 bug。
    int rc = rtcGetSelectedCandidatePair(pc, local, sizeof(local), remote, sizeof(remote));

    if (rc > 0) {
        printf("[DC] selected pair (rc=%d bytes)\n", rc);
        printf("[DC] local  candidate: %s\n", local);
        printf("[DC] remote candidate: %s\n", remote);
    } else if (rc == RTC_ERR_NOT_AVAIL) {
        printf("[DC] selected pair not available yet (rc=%d, 尚未選定，CONNECTED 後才有)\n", rc);
    } else {
        printf("[DC] get selected pair error rc=%d\n", rc);
    }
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
            dc_print_selected_pair(pc);
            break;
        case RTC_DISCONNECTED:
           printf("[DC] (id=%d) peer state: DISCONNECTED\n", ctx->peer_id);
           ctx->flags &= ~DC_FLAG_DC_OPEN;
           ctx->flags |= DC_FLAG_NEED_CLEANUP;
           break;
        case RTC_FAILED:
           printf("[DC] (pc=%d) peer state: FAILED\n", pc);
           ctx->flags &= ~DC_FLAG_DC_OPEN;
           ctx->flags |= DC_FLAG_NEED_RECONNECT;
           printf("!!! 連線失敗，如要重連請下 p2p !!!\n");
           dc_notify_peer_down(ctx, pc);   // 用實際 pc，釋放 handler peer table 讓 p2p 能重連
           break;
        case RTC_CLOSED:
           printf("[DC] (pc=%d) peer state: CLOSED\n", pc);
           ctx->flags &= ~DC_FLAG_DC_OPEN;
           ctx->flags |= DC_FLAG_NEED_CLEANUP;
           dc_notify_peer_down(ctx, pc);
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
            dc_print_selected_pair(pc);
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

    // libdatachannel：binary 訊息 size>=0；字串訊息 size 可能為負(以 null 結尾)。
    // 用 %.*s + 實際長度，binary/string 都安全，不依賴 null 結尾。
    if (size < 0) {
        size = (int)strlen(message);
    }
    printf("[DC][tunnel] recv (%d bytes): %.*s\n", size, size, message);
}


void on_dc_closed(int id, void *user_ptr) {

    peer_ctx_t *ctx = (peer_ctx_t *)user_ptr;
    if (!ctx || !ctx->running) {
        return;
    }
    ctx->flags &= ~DC_FLAG_DC_OPEN;     // 清掉 open，main 會自動改回走 mqtt
    ctx->flags |= DC_FLAG_DC_CLOSED;
    ctx->flags |= DC_FLAG_NEED_CLEANUP;
    printf("===== DataChannel Close =====\n");
    printf("!!! dc 已斷線，如要重連請下 p2p !!!\n");
    // 此處只印警訊；handler peer table 的釋放交給 on_state_change(CLOSED/FAILED)，
    // 因為那裡才有正確的 pc 可對應 (on_dc_closed 只拿得到 dc id)。
    // 即使這裡不釋放也沒關係：下次 p2p 的 handler_user_connect 會強制清掉舊 row 再重連。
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


// 把一個 pc 該掛的 callback 全部掛上 (setup 與 RESET 共用，role-independent)。
// on_datachannel 兩邊都掛：caller 自己建 channel 不會觸發它，callee 才會，所以安全。
static void dc_arm_pc(peer_ctx_t *ctx) {
    rtcSetUserPointer(ctx->peer_id, ctx);
    rtcSetLocalDescriptionCallback(ctx->peer_id, on_local_description);
    rtcSetLocalCandidateCallback(ctx->peer_id, on_local_candidate);
    rtcSetStateChangeCallback(ctx->peer_id, on_state_change);
    rtcSetGatheringStateChangeCallback(ctx->peer_id, on_gathering_state_change);
    rtcSetDataChannelCallback(ctx->peer_id, on_datachannel);
}

int dc_setup_callback(peer_ctx_t *ctx) {

    if (!ctx) {
        return DC_ERR_INVALID;
    }

    dc_arm_pc(ctx);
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

    printf("%s() \n", __func__);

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
    printf("%s() sdp type: %s\n", __func__, type_opt);
    return rtcSetLocalDescription(ctx->peer_id, type_opt);
}

int dc_send_adapter(void *user_data, queue_msg_t *msg) {

    peer_ctx_t *dc_ctx = (peer_ctx_t *)user_data;
    if (!dc_ctx || !msg || !msg->payload) {
        return DC_ERR_INVALID;
    }

    int dc_id = msg->hr.dc_ctr.dc_id;
    uint32_t len = msg->hr.payload_len;
    if (dc_id <= 0 || len == 0) {
        return DC_ERR_INVALID;
    }

    return rtcSendMessage(dc_id, (const char*)msg->payload, (int)len);
}


// handler 唯一驅動 DC 動作的入口。pc 一律以 msg->hr.dc_ctr.pc_id 為準；
// 目前單一連線階段若 handler 還沒拿到 pc_id (=0)，fallback 用 peer->peer_id (main 建立的那個 pc)，
// 並把實際用到的 pc_id/dc_id 回填到 msg，讓 handler 寫進 peer table。多連線時改成由 pc_id 查 ctx 即可。
int dc_control_adapter(void *user_data, dc_ctrl_op_t op, queue_msg_t *msg) {

    peer_ctx_t *peer = (peer_ctx_t *)user_data;
    if (!peer || op == DC_CTRL_NONE || !msg) {
        return DC_ERR_INVALID;
    }

    int pc = (msg->hr.dc_ctr.pc_id > 0) ? msg->hr.dc_ctr.pc_id : peer->peer_id;
    int rc = DC_SUCCESS;

    switch (op) {
        case DC_CTRL_RESET:
            // 砍掉舊 pc、建一個全新的乾淨 pc。reconnect 與每次開新 session 都走這，
            // 確保不帶上一輪的殘留狀態 (closed/failed 的 pc 無法再協商)。
            if (peer->peer_id > 0) {
                rtcDeletePeerConnection(peer->peer_id);  // 連同其上的 datachannel 一起收掉
            }
            peer->dc_id = 0;
            peer->flags = 0;
            peer->peer_state = 0;
            peer->ga_state = 0;
            dc_create_peer(peer);          // 產生新的 peer_id
            dc_arm_pc(peer);               // 重新掛 callback (含 on_datachannel)
            msg->hr.dc_ctr.pc_id = peer->peer_id;   // 回報新 pc_id 給 handler 記錄
            printf("[DC] reset peer connection, new pc=%d\n", peer->peer_id);
            break;

        case DC_CTRL_CREATE_OFFER:
            // caller: 只建 datachannel，先把 pc_id/dc_id 回報給 handler 記錄，之後才送 offer
            dc_create_channels(peer, "p2p");
            msg->hr.dc_ctr.pc_id = peer->peer_id;
            msg->hr.dc_ctr.dc_id = peer->dc_id;
            break;

        case DC_CTRL_SEND_OFFER:
            // caller: 觸發本地 offer (會非同步回呼 on_local_description)
            rc = rtcSetLocalDescription(pc, "offer");
            break;

        case DC_CTRL_APPLY_OFFER:
            // callee: 套用對端 offer，回報 pc_id 給 handler；尚未產生 answer
            if (!msg->payload) return DC_ERR_INVALID;
            rc = rtcSetRemoteDescription(pc, (const char *)msg->payload, "offer");
            msg->hr.dc_ctr.pc_id = peer->peer_id;
            break;

        case DC_CTRL_SEND_ANSWER:
            // callee: 觸發本地 answer (會非同步回呼 on_local_description)
            rc = rtcSetLocalDescription(pc, "answer");
            break;

        case DC_CTRL_APPLY_ANSWER:
            // caller: 套用對端 answer
            if (!msg->payload) return DC_ERR_INVALID;
            rc = rtcSetRemoteDescription(pc, (const char *)msg->payload, "answer");
            break;

        case DC_CTRL_ADD_CANDIDATE:
            // both: 加入對端 ICE candidate
            if (!msg->payload) return DC_ERR_INVALID;
            rc = rtcAddRemoteCandidate(pc, (const char *)msg->payload, msg->hr.dc_ctr.cand_mid);
            break;

        default:
            return DC_ERR_INVALID;
    }

    return rc;
}


// DataChannel open 後，把使用者輸入的文字直接走 tunnel 送 (取代 mqtt)。
// 以 binary 送 (size=strlen)，對端 on_dc_message 用 %.*s 印出，不依賴 null 結尾。
int dc_send_text(peer_ctx_t *ctx, const char *text) {

    if (!ctx || !text) {
        return DC_ERR_INVALID;
    }
    if (!(ctx->flags & DC_FLAG_DC_OPEN) || ctx->dc_id <= 0) {
        printf("[DC] channel not open, 無法走 tunnel 送\n");
        return DC_ERR_DATACHANNEL;
    }

    int rc = rtcSendMessage(ctx->dc_id, text, (int)strlen(text));
    if (rc < 0) {
        printf("[DC] tunnel send failed rc=%d\n", rc);
        return DC_ERR_DATACHANNEL;
    }
    printf("[DC][tunnel] sent (%zu bytes)\n", strlen(text));
    return DC_SUCCESS;
}
