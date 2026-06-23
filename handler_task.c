

#include <mosquitto.h>
#include <pthread.h>
#include <stdio.h>
#include <stdint.h>
#include <string.h>
#include <stdlib.h>
#include <unistd.h>
#include "handler_task.h"
#include "queue.h"
#include "error_code.h"


int handler_task_init(handler_ctx_t *h) {

    if (!h) {
        return HANDLER_ERR_INVALID;
    }
    memset(h, 0, sizeof(*h));
    memset(h->peers, 0, sizeof(handler_peer_info) * MAX_PEERS);

    //queue
    queue_init(&h->tx_queue);
    queue_init(&h->rx_queue);

    //control
    h->running = 1;

    //mutex
    pthread_mutex_init(&h->peer_mutex, NULL);

    return HANDLER_SUCCESS;
}

void handler_task_stop(handler_ctx_t *h) {

    if (h) {

        h->running = 0;

        // 先喚醒可能卡在 queue_pop cond wait 的兩條 thread，再 join，避免關不掉。
        // (queue_pop 仍會在 count==0 時續等，shutdown 完整化屬 TODO；test 程式以 Ctrl-C 為主)
        pthread_cond_broadcast(&h->rx_queue.cond);
        pthread_cond_broadcast(&h->tx_queue.cond);

        pthread_join(h->rx_tid, NULL);
        pthread_join(h->tx_tid, NULL);
    }
}


static void handler_msg_reassembly(const char *new_payload, const uint32_t new_payload_len, queue_msg_t *src, queue_type_t type, queue_cmd_t cmd) {

    if (!new_payload || !src->payload || new_payload_len == 0) {
        return;
    }

    uint8_t *payload_ptr = malloc(new_payload_len + 1);
    if (!payload_ptr) {
        return;
    }

    memset(payload_ptr, 0, new_payload_len + 1);
    memcpy(payload_ptr, new_payload, new_payload_len);

    free(src->payload);

    src->payload = payload_ptr;
    src->payload_capacity = new_payload_len + 1;
    src->hr.type = type;
    src->hr.cmd = cmd;
    src->hr.payload_len = new_payload_len;

    return;
}


// 用 topic 找 peer row，找不到回 -1
static int handler_peer_find_by_topic(handler_ctx_t *h, const char *topic) {

    if (!h || !topic) {
        return -1;
    }

    pthread_mutex_lock(&h->peer_mutex);
    for (int idx = 0; idx < MAX_PEERS; idx++) {
        if (h->peers[idx].used && strcmp(h->peers[idx].peer_topic, topic) == 0) {
            pthread_mutex_unlock(&h->peer_mutex);
            return idx;
        }
    }
    pthread_mutex_unlock(&h->peer_mutex);
    return -1;
}

// 用 pc_id 找 peer row（DC callback 回來時把 pc 對回 topic 的關鍵）
static int handler_peer_find_by_pc(handler_ctx_t *h, int pc_id) {

    if (!h || pc_id <= 0) {
        return -1;
    }

    pthread_mutex_lock(&h->peer_mutex);
    for (int idx = 0; idx < MAX_PEERS; idx++) {
        if (h->peers[idx].used && h->peers[idx].pc_id == pc_id) {
            pthread_mutex_unlock(&h->peer_mutex);
            return idx;
        }
    }
    pthread_mutex_unlock(&h->peer_mutex);
    return -1;
}

// 清掉指定 topic 的 peer row（強制重啟 session 用：negotiating 歸零）
static void handler_peer_remove_by_topic(handler_ctx_t *h, const char *topic) {

    if (!h || !topic) {
        return;
    }
    pthread_mutex_lock(&h->peer_mutex);
    for (int idx = 0; idx < MAX_PEERS; idx++) {
        if (h->peers[idx].used && strcmp(h->peers[idx].peer_topic, topic) == 0) {
            memset(&h->peers[idx], 0, sizeof(h->peers[idx]));
        }
    }
    pthread_mutex_unlock(&h->peer_mutex);
}

// 找不到就配一個新 row（find-or-add），回 idx；表滿回 -1
static int handler_peer_add(handler_ctx_t *h, const char *topic, int role) {

    if (!h || !topic) {
        return -1;
    }

    pthread_mutex_lock(&h->peer_mutex);
    for (int idx = 0; idx < MAX_PEERS; idx++) {
        if (h->peers[idx].used && strcmp(h->peers[idx].peer_topic, topic) == 0) {
            pthread_mutex_unlock(&h->peer_mutex);
            return idx;
        }
    }
    for (int idx = 0; idx < MAX_PEERS; idx++) {
        if (!h->peers[idx].used) {
            memset(&h->peers[idx], 0, sizeof(h->peers[idx]));
            h->peers[idx].used = true;
            h->peers[idx].role = role;
            snprintf(h->peers[idx].peer_topic, sizeof(h->peers[idx].peer_topic), "%s", topic);
            pthread_mutex_unlock(&h->peer_mutex);
            return idx;
        }
    }
    pthread_mutex_unlock(&h->peer_mutex);
    return -1;
}

// 組一筆要往對端送的 signaling 訊息並丟到 tx_queue。
// from = 本機 self_topic（對端會用它 find_by_topic 反查），to = 對方 topic。
// payload 採 move 語意：呼叫端把自己的 payload 指標交出去後設 NULL，由 tx_task 釋放。
static void handler_route_out(handler_ctx_t *h, const char *to_topic, queue_cmd_t cmd,
                              queue_msg_t *src) {

    queue_msg_t out = {0};
    out.hr.type = MSG_TYPE_TASK;
    out.hr.cmd  = cmd;
    out.hr.src  = MSG_SRC_REMOTE;   // 對端收到時會被 mqtt 端標成 REMOTE；此處僅表「對外」
    snprintf(out.hr.mq_ctr.from_topic, sizeof(out.hr.mq_ctr.from_topic), "%s", h->self_topic);
    snprintf(out.hr.mq_ctr.to_topic,   sizeof(out.hr.mq_ctr.to_topic),   "%s", to_topic);
    out.hr.dc_ctr = src->hr.dc_ctr;          // 帶上 cand_mid 等資訊
    out.hr.payload_len = src->hr.payload_len;
    out.payload = src->payload;              // move
    src->payload = NULL;

    queue_push(&h->tx_queue, &out);
}


// 呼叫 DC 控制動作的小包裝：帶入/帶回 pc_id。回傳 DC 回填後的 pc_id。
static int handler_dc_ctrl(handler_ctx_t *h, dc_ctrl_op_t op, int pc_id,
                           uint8_t *payload, uint32_t payload_len, const char *cand_mid) {

    if (!h->dc_ctrl_cb) {
        return -1;
    }

    queue_msg_t ctrl = {0};
    ctrl.hr.dc_ctr.pc_id = pc_id;          // 已知就帶；未知(0)讓 DC 用它建立的那個 pc
    ctrl.hr.payload_len = payload_len;
    ctrl.payload = payload;                 // 借用，不轉移所有權，不在此 free
    if (cand_mid) {
        snprintf(ctrl.hr.dc_ctr.cand_mid, sizeof(ctrl.hr.dc_ctr.cand_mid), "%s", cand_mid);
    }

    h->dc_ctrl_cb(h->dc_ctrl_user, op, &ctrl);
    return ctrl.hr.dc_ctr.pc_id;            // DC 回填的 pc_id
}


// glare 仲裁：兩邊同時下 p2p 時，誰當 caller 要有「確定性規則」。
// 規則：self_topic 字典序「較小」者當 caller(發 offer)，較大者當 callee(等 offer)。
// 這樣不論誰先下 p2p、或兩邊同時下，最後都只會由同一邊發出唯一一份 offer，不會雙向打架。
static int handler_is_caller(handler_ctx_t *h, const char *peer_topic) {
    return strcmp(h->self_topic, peer_topic) < 0;
}

// 開始(或重啟)一個 session：先把本地 pc 重置成乾淨的，caller 再發 offer、callee 等 offer。
// negotiating 旗標保證同一個 session 只會啟動一次 (glare / 重複 REQUEST+ACCEPT 都安全)。
static void handler_begin_session(handler_ctx_t *h, int idx) {

    if (h->peers[idx].negotiating) {
        // 已在協商中(或已連線)，重複觸發直接忽略 —— 這就是 glare 的卡控點
        return;
    }
    h->peers[idx].negotiating = 1;
    h->peers[idx].peer_state = PEER_STATE_ACCEPTED;

    int is_caller = handler_is_caller(h, h->peers[idx].peer_topic);
    h->peers[idx].role = is_caller ? ROLE_CALLER : ROLE_CALLEE;

    // 兩邊都先 RESET 一個乾淨 pc（reconnect 後舊 pc 已不可用，這步是重連能成功的關鍵）
    int pc = handler_dc_ctrl(h, DC_CTRL_RESET, 0, NULL, 0, NULL);
    h->peers[idx].pc_id = pc;

    if (is_caller) {
        printf("[H] begin session with %s : I am CALLER, send offer\n", h->peers[idx].peer_topic);
        pc = handler_dc_ctrl(h, DC_CTRL_CREATE_OFFER, h->peers[idx].pc_id, NULL, 0, NULL);
        h->peers[idx].pc_id = pc;
        handler_dc_ctrl(h, DC_CTRL_SEND_OFFER, h->peers[idx].pc_id, NULL, 0, NULL);
    } else {
        printf("[H] begin session with %s : I am CALLEE, wait offer\n", h->peers[idx].peer_topic);
    }
}

// 使用者按 p2p：強制(重)連。先清掉本地對該 peer 的舊狀態(讓 negotiating 歸零)，再送 REQUEST。
// 這樣即使上一條連線還沒被偵測為斷線，再下一次 p2p 也能重新協商；不依賴斷線偵測時間。
int handler_user_connect(handler_ctx_t *h, const char *peer_topic) {

    if (!h || !peer_topic) {
        return HANDLER_ERR_INVALID;
    }
    handler_peer_remove_by_topic(h, peer_topic);

    queue_msg_t empty = {0};
    handler_route_out(h, peer_topic, MSG_CMD_REQUEST, &empty);
    printf("[H] user p2p -> REQUEST to %s\n", peer_topic);
    return HANDLER_SUCCESS;
}

// 負責處理註冊/狀態/流程判斷 —— 整個 signaling 狀態機的核心。
// 唯一規則：topic <-> pc_id 的對應只在這裡（peer table）建立與查詢。
// 用 src 區分「本地 DC 產生要往外送」與「對端送來要套用到本地 pc」。
void *handler_rx_task(void *arg) {

    handler_ctx_t *h = (handler_ctx_t *)arg;
    if (!h) {
        return NULL;
    }

    while (h->running) {

        queue_msg_t msg;
        int res = queue_pop(&h->rx_queue, &msg);
        if (res < 0) {
            break;
        }
        if (msg.hr.type != MSG_TYPE_TASK) {
            free(msg.payload);
            continue;
        }

        const char *from = msg.hr.mq_ctr.from_topic;
        queue_cmd_t cmd  = msg.hr.cmd;
        queue_src_t src  = msg.hr.src;

        switch (cmd) {

        case MSG_CMD_REQUEST: {
            // 對端要(重)連 p2p。REQUEST 視為「明確重啟」訊號：先清掉本地對它的舊 row 確保乾淨，
            // 再登記配對、回 ACCEPT，依 glare 仲裁決定誰發 offer。
            // 安全性：對端送出時一定是「先 REQUEST 後 ACCEPT」(同 publisher 同 topic，MQTT 保序)，
            // 所以本地會先收到 REQUEST 才收到 ACCEPT，begin_session 只會啟動一次，不會雙發 offer。
            handler_peer_remove_by_topic(h, from);
            int caller = handler_is_caller(h, from);
            int idx = handler_peer_add(h, from, caller ? ROLE_CALLER : ROLE_CALLEE);
            if (idx < 0) {
                printf("[H] peer table full, req from %s\n", from);
                break;
            }
            printf("[H] REQUEST from %s -> peer[%d] paired, reply ACCEPT\n", from, idx);

            queue_msg_t empty = {0};
            handler_route_out(h, h->peers[idx].peer_topic, MSG_CMD_ACCEPT, &empty);

            // 仲裁後若我是 caller 就會在這裡發 offer；是 callee 就只是等。重複觸發被 negotiating 擋掉。
            handler_begin_session(h, idx);
            break;
        }

        case MSG_CMD_ACCEPT: {
            // 收到對端 ACCEPT，配對成立。同樣交給 begin_session 依仲裁決定發 offer 或等。
            int caller = handler_is_caller(h, from);
            int idx = handler_peer_add(h, from, caller ? ROLE_CALLER : ROLE_CALLEE);
            if (idx < 0) {
                printf("[H] peer table full, acc from %s\n", from);
                break;
            }
            printf("[H] ACCEPT from %s -> peer[%d] paired\n", from, idx);
            handler_begin_session(h, idx);
            break;
        }

        case MSG_CMD_SDP_OFFER: {
            if (src == MSG_SRC_LOCAL_DC) {
                // 本地產生的 offer -> 用 pc_id 反查 topic 往外送
                int idx = handler_peer_find_by_pc(h, msg.hr.dc_ctr.pc_id);
                if (idx < 0) {
                    printf("[H] offer: pc_id=%d not in table\n", msg.hr.dc_ctr.pc_id);
                    break;
                }
                printf("[H] local OFFER (pc=%d) -> %s\n", msg.hr.dc_ctr.pc_id, h->peers[idx].peer_topic);
                handler_route_out(h, h->peers[idx].peer_topic, MSG_CMD_SDP_OFFER, &msg);
            } else {
                // 對端送來的 offer -> 套用到本地 pc，再產生 answer。我是 callee。
                int idx = handler_peer_find_by_topic(h, from);
                if (idx < 0) {
                    printf("[H] remote offer from unknown %s\n", from);
                    break;
                }
                printf("[H] remote OFFER from %s -> apply+answer\n", from);
                int pc = handler_dc_ctrl(h, DC_CTRL_APPLY_OFFER, h->peers[idx].pc_id,
                                         msg.payload, msg.hr.payload_len, NULL);
                h->peers[idx].pc_id = pc;
                handler_dc_ctrl(h, DC_CTRL_SEND_ANSWER, h->peers[idx].pc_id, NULL, 0, NULL);
            }
            break;
        }

        case MSG_CMD_SDP_ANSWER: {
            if (src == MSG_SRC_LOCAL_DC) {
                // 本地產生的 answer -> 反查 topic 往外送
                int idx = handler_peer_find_by_pc(h, msg.hr.dc_ctr.pc_id);
                if (idx < 0) {
                    printf("[H] answer: pc_id=%d not in table\n", msg.hr.dc_ctr.pc_id);
                    break;
                }
                printf("[H] local ANSWER (pc=%d) -> %s\n", msg.hr.dc_ctr.pc_id, h->peers[idx].peer_topic);
                handler_route_out(h, h->peers[idx].peer_topic, MSG_CMD_SDP_ANSWER, &msg);
            } else {
                // 對端送來的 answer -> 套用到本地 pc。我是 caller。
                int idx = handler_peer_find_by_topic(h, from);
                if (idx < 0) { printf("[H] remote answer from unknown %s\n", from); break; }
                printf("[H] remote ANSWER from %s -> apply\n", from);
                handler_dc_ctrl(h, DC_CTRL_APPLY_ANSWER, h->peers[idx].pc_id,
                                msg.payload, msg.hr.payload_len, NULL);
                h->peers[idx].peer_state = PEER_STATE_SDP_DONE;
            }
            break;
        }

        case MSG_CMD_ICE_CANDIDATE: {
            if (src == MSG_SRC_LOCAL_DC) {
                int idx = handler_peer_find_by_pc(h, msg.hr.dc_ctr.pc_id);
                if (idx < 0) break;
                handler_route_out(h, h->peers[idx].peer_topic, MSG_CMD_ICE_CANDIDATE, &msg);
            } else {
                int idx = handler_peer_find_by_topic(h, from);
                if (idx < 0) break;
                handler_dc_ctrl(h, DC_CTRL_ADD_CANDIDATE, h->peers[idx].pc_id,
                                msg.payload, msg.hr.payload_len, msg.hr.dc_ctr.cand_mid);
            }
            break;
        }

        case MSG_CMD_PEER_DOWN: {
            // DC 斷線/失敗通知 (來自 on_dc_closed / on_state_change)。釋放該 peer row，
            // negotiating 歸零，使用者按 p2p 即可重新協商。
            int idx = handler_peer_find_by_pc(h, msg.hr.dc_ctr.pc_id);
            if (idx >= 0) {
                printf("[H] PEER_DOWN pc=%d -> free peer[%d] %s (按 p2p 可重連)\n",
                       msg.hr.dc_ctr.pc_id, idx, h->peers[idx].peer_topic);
                pthread_mutex_lock(&h->peer_mutex);
                memset(&h->peers[idx], 0, sizeof(h->peers[idx]));  // used=false, negotiating=0
                pthread_mutex_unlock(&h->peer_mutex);
            }
            break;
        }

        default:
            break;
        }

        // handler_route_out 用 move 語意把 payload 交給 tx_queue 時會把 msg.payload 設 NULL，
        // 這裡 free(NULL) 安全；其餘情況 (套用到 DC / 控制訊息) 在此釋放。
        free(msg.payload);
        msg.payload = NULL;
    }
    return NULL;
}

// 負責送出：tx_queue 裡都是已定址 (to_topic 已填) 的對外訊息，純粹丟給 mqtt 送。
void *handler_tx_task(void *arg) {

    handler_ctx_t *h = arg;
    if (!h) {
        return NULL;
    }

    while (h->running) {

        queue_msg_t msg;
        int res = queue_pop(&h->tx_queue, &msg);
        if (res < 0) {
            break;
        }

        if (msg.hr.type == MSG_TYPE_TASK && h->mq_send_cb) {
            printf("[H][TX] cmd=%d to=%s (len=%u)\n",
                   msg.hr.cmd, msg.hr.mq_ctr.to_topic, msg.hr.payload_len);
            h->mq_send_cb(h->mq_user, &msg);
        }

        free(msg.payload);
        msg.payload = NULL;
    }
    return NULL;
}

int handler_task_start(handler_ctx_t *h) {

    if (!h) {
        return HANDLER_ERR_INVALID;
    }

    // pthread_create 成功回 0；任一條失敗即視為錯誤
    if (pthread_create(&h->rx_tid, NULL, handler_rx_task, h) != 0) {
        return HANDLER_ERR_CREATE_THREAD;
    }
    if (pthread_create(&h->tx_tid, NULL, handler_tx_task, h) != 0) {
        return HANDLER_ERR_CREATE_THREAD;
    }
    return HANDLER_SUCCESS;
}


int handler_put_rx(handler_ctx_t *h_ptr, queue_msg_t *in) {

    if (!h_ptr || !in) {
        return HANDLER_ERR_INVALID;
    }

    return queue_push(&h_ptr->rx_queue, in);
}


int handler_put_tx(handler_ctx_t *h_ptr, queue_msg_t *in) {

    if (!h_ptr || !in) {
        return -1;
    }

    return queue_push(&h_ptr->tx_queue, in);
}


int handler_register_mqtt_sender(handler_ctx_t *h, handler_send_cb cb, void *user_data) {

    if (!h || !cb) {
        return HANDLER_ERR_INVALID;
    }

    h->mq_send_cb = cb;
    h->mq_user = user_data;

    return HANDLER_SUCCESS;
}


int handler_register_datachannel_sender(handler_ctx_t *h, handler_send_cb cb, void *user_data) {

    if (!h || !cb) {
        return HANDLER_ERR_INVALID;
    }

    h->dc_send_cb = cb;
    h->dc_user = user_data;

    return HANDLER_SUCCESS;
}


int handler_register_datachannel_control(handler_ctx_t *h, handler_dc_ctrl_cb cb, void *user_data) {

    if (!h || !cb) {
        return HANDLER_ERR_INVALID;
    }

    h->dc_ctrl_cb = cb;
    h->dc_ctrl_user = user_data;

    return HANDLER_SUCCESS;
}
