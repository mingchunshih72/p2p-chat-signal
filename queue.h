#ifndef QUEUE_H
#define QUEUE_H

#include <mosquitto.h>
#include <pthread.h>
#include <bits/pthreadtypes.h>
#include <rtc/rtc.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>


#define QUEUE_RING_LIMIT 32

typedef enum {
    MSG_TYPE_MQTT,
    MSG_TYPE_TUNNEL,
    MSG_TYPE_TASK,

    MSG_TYPE_NONE
} queue_type_t;


// 角色定義放在共用 header，handler / datachannel 兩邊都看得到 (避免 include 循環)
typedef enum {
    ROLE_CALLER = 1,
    ROLE_CALLEE = 2
} dc_role_t;

typedef enum {
    MSG_CMD_NONE = 0,

    MSG_CMD_REQUEST,
    MSG_CMD_ACCEPT,
    MSG_CMD_REJECT,

    MSG_CMD_SDP_OFFER,
    MSG_CMD_SDP_ANSWER,
    MSG_CMD_ICE_CANDIDATE,

    MSG_CMD_PEER_DOWN   // DC 斷線/失敗時由 DC callback 通知 handler 釋放該 peer (用 pc_id 對應)
} queue_cmd_t;


// 一筆訊息的「來源」。這是解耦 DC 與 MQTT 的關鍵：
//   - 同一個 cmd (例如 SDP_OFFER) 在「本地 DC 產生要往外送」與「對端透過 MQTT 送來要套用」
//     兩種情境意義完全相反，靠 src 來區分，handler 才知道該往外路由還是往 DC 套用。
typedef enum {
    MSG_SRC_NONE = 0,
    MSG_SRC_REMOTE,     // 從 MQTT 進來 (對端送來的 signaling) -> 要套用到本地 pc
    MSG_SRC_LOCAL_DC,   // 從本地 DC callback 進來 (offer/answer/candidate) -> 要往外送
    MSG_SRC_LOCAL_APP   // 從本地 app/REPL 進來 (例如使用者按 p2p)
} queue_src_t;


// handler -> DC 的控制動作 (明確 opcode，避免用 cmd 去硬猜方向)。
// 拆成兩步 (CREATE/APPLY 先回報 pc_id 給 handler 記錄，SEND 才觸發 SDP) 是為了避免
// libdatachannel 在 rtcSetLocalDescription 內同步回呼 on_local_description 時，
// handler 還沒把 pc_id 寫進 peer table 而查不到 topic 的競態。
typedef enum {
    DC_CTRL_NONE = 0,
    DC_CTRL_RESET,          // both : 砍掉舊 pc 重建一個乾淨的 (reconnect/開新 session 用)；回報新 pc_id
    DC_CTRL_CREATE_OFFER,   // caller: rtcCreateDataChannel；回報 pc_id/dc_id (不觸發 SDP)
    DC_CTRL_SEND_OFFER,     // caller: rtcSetLocalDescription(pc,"offer")
    DC_CTRL_APPLY_OFFER,    // callee: rtcSetRemoteDescription(pc,sdp,"offer")；回報 pc_id
    DC_CTRL_SEND_ANSWER,    // callee: rtcSetLocalDescription(pc,"answer")
    DC_CTRL_APPLY_ANSWER,   // caller: rtcSetRemoteDescription(pc,sdp,"answer")
    DC_CTRL_ADD_CANDIDATE   // both : rtcAddRemoteCandidate(pc,cand,mid)
} dc_ctrl_op_t;


// recording info about tunnel
// pc_id 是跨 DC/MQTT 兩個世界的「關聯主鍵」：一個 pc(peerConnection) = 一個 peer = 一個 topic。
// DC callback 一定帶 pc，handler 用 pc_id 反查 peer table 找出該往哪個 topic 送；
// DC 模組本身完全不需要、也不應該知道 topic。
typedef struct {
    int pc_id;            // peerConnection id (關聯主鍵)
    int dc_id;            // dataChannel id (tunnel 資料傳輸用)
    char cand_mid[32];    // ICE candidate 的 mid (trickle 用)
} datachannel_control_t;

// recording info about mqtt
typedef struct {
    char from_topic[128];
    char to_topic[128];
} mqtt_control_t;



typedef struct {
    queue_cmd_t cmd;
    queue_type_t type;
    queue_src_t src;       // 訊息來源 (REMOTE / LOCAL_DC / LOCAL_APP)，rx_task 靠它分流
    uint32_t start;
    uint32_t payload_len;

    datachannel_control_t dc_ctr;
    mqtt_control_t mq_ctr;
} queue_header_t;


// by one msg
typedef struct {
    queue_header_t hr;
    uint32_t payload_capacity;
    uint8_t *payload;
} queue_msg_t;


// for module use
typedef struct {

    queue_msg_t ring[QUEUE_RING_LIMIT];

    int head;
    int tail;
    int count;

    pthread_mutex_t mutex;
    pthread_cond_t cond;

} queue_t;


int queue_init(queue_t *q);
void queue_deinit(queue_t *q);
int queue_push(queue_t *q, const queue_msg_t *input);
int queue_pop(queue_t *q, queue_msg_t *output);



#endif // !QUEUE_H
