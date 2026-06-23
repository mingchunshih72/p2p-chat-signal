#ifndef HANDLER_TASK_H
#define HANDLER_TASK_H

#include "queue.h"
#include <pthread.h>

#define MAX_PEERS 8

typedef int (*handler_send_cb)(void *user_data, queue_msg_t *msg);
// op: 明確的控制動作 (見 queue.h dc_ctrl_op_t)；msg: 進出參數 (帶 pc_id/payload，DC 也會把 pc_id/dc_id 回填)
typedef int (*handler_dc_ctrl_cb)(void *user_data, dc_ctrl_op_t op, queue_msg_t *msg);

typedef enum {
    PEER_STATE_REGISTERED,
    PEER_STATE_ACCEPTED,
    PEER_STATE_SDP_DONE,
    PEER_STATE_DC_OPEN
} peer_state_t;

typedef struct {
    bool used;
    int role;                 // 本地對此 peer 的角色 (ROLE_CALLER / ROLE_CALLEE)
    char peer_topic[128];     // 對方 MQTT topic (signaling 定址用)

    int pc_id;                // 對應的 peerConnection id (DC 世界的關聯鍵)；offer/answer 前由 DC 回填
    int dc_id;                // 對應的 dataChannel id (tunnel 傳輸用)

    int negotiating;          // 1=此 session 已開始協商；glare 防呆用 (重複 REQUEST/ACCEPT 不重啟)

    time_t last;
    uint32_t peer_state;
} handler_peer_info;


typedef struct {

    queue_t rx_queue;
    queue_t tx_queue;
    pthread_t rx_tid;
    pthread_t tx_tid;

    volatile int running;

    handler_send_cb mq_send_cb;
    void *mq_user;
    handler_send_cb dc_send_cb;
    void *dc_user;
    handler_dc_ctrl_cb dc_ctrl_cb;
    void *dc_ctrl_user;

    handler_peer_info peers[MAX_PEERS];

    pthread_mutex_t peer_mutex;

    char self_topic[128];   // 本機自己的 MQTT topic；往外送 signaling 時填在 from_topic 給對端反查

} handler_ctx_t;


// 初始化
int handler_task_init(handler_ctx_t *h);


// 停止handler
void handler_task_stop(handler_ctx_t *h);


// 啟動
int handler_task_start(handler_ctx_t *h);


// 開放給外部使用的API (傳訊息到handler msg control)
int handler_put_rx(handler_ctx_t *h_ptr, queue_msg_t *in);
int handler_put_tx(handler_ctx_t *h_ptr, queue_msg_t *in);

// 使用者按 p2p 時呼叫：強制(重)連到 peer_topic。會先清掉本地對該 peer 的舊 session 狀態，
// 再送出 REQUEST。這讓「斷線後下 p2p 重連」可靠，且不依賴(可能很慢的)斷線偵測。
int handler_user_connect(handler_ctx_t *h, const char *peer_topic);


// 註冊 Send Fun (For mqtt_signal & datachannel Module使用）
int handler_register_mqtt_sender(handler_ctx_t *h, handler_send_cb cb, void *user_data);
int handler_register_datachannel_sender(handler_ctx_t *h, handler_send_cb cb, void *user_data);
int handler_register_datachannel_control(handler_ctx_t *h, handler_dc_ctrl_cb cb, void *user_data);



#endif // !HANDLER_TASK_H
