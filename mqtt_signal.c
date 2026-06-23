#include "mqtt_signal.h"
#include "error_code.h"
#include "queue.h"
#include <mosquitto.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/socket.h>
#include <arpa/inet.h>



#include "handler_task.h"

// publish 組包 [header][data] 等於完整一包payload
// on_mqtt_message 拆包


// -------------------------- callback --------------------------------
void on_mqtt_connect(struct mosquitto *mosq, void *user_ptr, int rc) {

    mqtt_t *ctx = (mqtt_t *)user_ptr;
    if (!ctx) {
        return;
    }

    if (rc != 0) {
        printf("[MQTT] connect failed rc: %d\n", rc);
        return;
    }
    ctx->flags |= MQTT_FLAG_CONNECTED;

    mqtt_signal_subscribe_topic(ctx, ctx->subscribe_topic);

    struct sockaddr_in local_addr;
    socklen_t len = sizeof(local_addr);

    int fd = mosquitto_socket(ctx->mosq);
    if (fd < 0) {
        return;
    }

    getsockname(fd, (struct sockaddr *)&local_addr, &len);
    printf("[MQTT] local ip=%s, port=%d\n", inet_ntoa(local_addr.sin_addr), ntohs(local_addr.sin_port));
}


void on_mqtt_subscribe(struct mosquitto *mosq, void *user_ptr, int mid, int qos_count, const int *granted_qos) {

    mqtt_t *ctx = (mqtt_t *)user_ptr;
    if (!ctx) {
        return;
    }
    ctx->subscribe_count ++;
    printf("]MQTT subscribe ack mid=%d\n", mid);
}


static int mqtt_handler_control(handler_ctx_t *h_ctx, queue_msg_t *msg) {

    if (!h_ctx || !msg) {
        return MQTT_ERR_INVALID;
    }

    queue_type_t *type = &msg->hr.type;
    queue_cmd_t *cmd = &msg->hr.cmd;
    if (*type == MSG_TYPE_NONE) {
        printf("[MQTT] Recv Payload=%.*s\n", msg->hr.payload_len, msg->payload);
        return 0;
    } else if (*type == MSG_TYPE_TASK) {

        if (*cmd == MSG_CMD_REQUEST) {
            printf("Register, From %s\n", msg->hr.mq_ctr.from_topic);
        } else if (*cmd == MSG_CMD_ACCEPT) {
            printf("Accept, From %s\n", msg->hr.mq_ctr.from_topic);
        } else if (*cmd == MSG_CMD_SDP_OFFER) {
            printf("Offer, From %s\n", msg->hr.mq_ctr.from_topic);
        } else if (*cmd == MSG_CMD_SDP_ANSWER) {
            printf("Answer, From %s\n", msg->hr.mq_ctr.from_topic);
        }
        handler_put_rx(h_ctx, msg);
    }
    return 0;
}


void on_mqtt_message(struct mosquitto *mosq, void *user_ptr, const struct mosquitto_message *msg) {

    mqtt_t *ctx = (mqtt_t *)user_ptr;
    if (!ctx) {
        return;
    }

    if (msg->payloadlen > MQTT_MAX_PAYLOAD_SIZE) {
        printf("payload too large: %d\n", msg->payloadlen);
        return;
    }

    // 拆包
    queue_msg_t tmp_msg = {0};
    queue_header_t *h = &tmp_msg.hr;
    memcpy(h, msg->payload, sizeof(*h));
    h->src = MSG_SRC_REMOTE;   // 從 MQTT 進來的一律標成 REMOTE，handler 才知道要「套用」而非「往外送」

    //printf("[MQTT] recv from=%s\n", h->mq_ctr.from_topic);
    //printf("[MQTT] recv to=%s\n", h->mq_ctr.to_topic);
    //printf("[MQTT] recv type=%d. cmd=%d\n", h->type, h->cmd);

    tmp_msg.payload_capacity = h->payload_len;
    char *payload = (char *)msg->payload + sizeof(*h);

    tmp_msg.payload = malloc(tmp_msg.payload_capacity + 1);
    if (!tmp_msg.payload) {
        return;
    }

    memcpy(tmp_msg.payload, payload, h->payload_len);
    tmp_msg.payload[h->payload_len] = '\0';

    mqtt_handler_control(ctx->h_ptr, &tmp_msg);


}

// -------------------------- wrapper ---------------------------------
int mqtt_signal_init(handler_ctx_t *h_ptr, mqtt_t *ctx, const char *sub_topic, const char *mos_id) {

    if (!h_ptr || !ctx || !sub_topic || !mos_id) {
        return MQTT_ERR_INVALID;
    }

    memset(ctx, 0, sizeof(*ctx));

    snprintf(ctx->cfg.broker_host, sizeof(ctx->cfg.broker_host), "%s", "broker.emqx.io");
    ctx->cfg.broker_port = 1883;
    ctx->cfg.keepalive = 60;
    ctx->h_ptr = h_ptr;


    snprintf(ctx->mos_id, sizeof(ctx->mos_id), "%s", mos_id);
    //printf("[MQTT] id=%s\n", ctx->mos_id);
    snprintf(ctx->subscribe_topic, sizeof(ctx->subscribe_topic), "%s", sub_topic);
    //printf("[MQTT] sub=%s\n", ctx->subscribe_topic);

    mosquitto_lib_init();

    // ture: 離線刪除整個session，不保留訊息
    ctx->mosq = mosquitto_new(ctx->mos_id, true, ctx);
    if (!ctx->mosq) {
        return MQTT_ERR_CREATE_CLIENT_FAILED;
    }

    ctx->flags |= MQTT_FLAG_INIT_DONE;

    return MQTT_SUCCESS;
}


int mqtt_signal_connect(mqtt_t *ctx) {

    if (!ctx || !ctx->mosq) {
        return MQTT_ERR_INVALID;
    }

    // mqtt 送CONNECT --> broker 時觸發
    mosquitto_connect_callback_set(ctx->mosq, on_mqtt_connect);

    // broker 回CONNACK (接受連線)時觸發
    mosquitto_subscribe_callback_set(ctx->mosq, on_mqtt_subscribe);

    // 收到broker訊息時觸發
    mosquitto_message_callback_set(ctx->mosq, on_mqtt_message);

    return mosquitto_connect(ctx->mosq, ctx->cfg.broker_host, ctx->cfg.broker_port, ctx->cfg.keepalive);
}


int mqtt_signal_publish_msg(mqtt_t *ctx, const char *topic, const void* payload, int payloadlen, queue_type_t type, queue_cmd_t cmd) {

    if (!ctx || !topic || !ctx->mosq || !payload || payloadlen <= 0) {
        return MQTT_ERR_INVALID;
    }

    if (payloadlen > MQTT_MAX_PAYLOAD_SIZE) {
        printf("payload too large....(< 16k)\n");
        return MQTT_ERR_INVALID;
    }


    char tmp[2048] = {0};
    queue_header_t hr;
    memset(&hr, 0, sizeof(hr));   // 清掉未用欄位 (src/dc_ctr...)，避免送出 garbage
    hr.payload_len = payloadlen;
    hr.type = type;
    hr.cmd = cmd;
    snprintf(hr.mq_ctr.from_topic, sizeof(hr.mq_ctr.from_topic), "%s", ctx->subscribe_topic);
    snprintf(hr.mq_ctr.to_topic, sizeof(hr.mq_ctr.to_topic), "%s", topic);

    memcpy(tmp, &hr, sizeof(hr));
    memcpy(tmp + sizeof(hr), payload, payloadlen);

    // for check
    printf("[MQTT] Pub total_len=%u, type=%d\n", hr.payload_len, hr.type);

    int rc = mosquitto_publish(ctx->mosq, NULL, topic, sizeof(hr) + payloadlen, tmp, 0, false);
    if (rc != MOSQ_ERR_SUCCESS) {
        printf("[MQTT] Publish failed, rc=%s\n", mosquitto_strerror(rc));
        return MQTT_ERR_PUBLISH_FAILED;
    }
    return MQTT_SUCCESS;
}


void mqtt_signal_loop_start(mqtt_t *ctx) {

    if (!ctx->mosq) {
        return;
    }

    mosquitto_loop_start(ctx->mosq);
}


int mqtt_send_adapter(void *user_data, queue_msg_t *msg) {

    mqtt_t *mq_ctx = (mqtt_t *)user_data;
    if (!mq_ctx || !msg) {
        return MQTT_ERR_INVALID;
    }

    // 控制訊息 (REQUEST/ACCEPT) 可能沒有 payload，只送 header；有 payload 才一起帶 (SDP/ICE)
    uint32_t pl = (msg->payload) ? msg->hr.payload_len : 0;
    uint32_t total_len = sizeof(msg->hr) + pl;
    uint8_t *packet = malloc(total_len);
    if (!packet) {
        return MQTT_ERR_INVALID;
    }

    memcpy(packet, &msg->hr, sizeof(msg->hr));
    if (pl > 0) {
        char *pack_ptr = (char *)packet + sizeof(msg->hr);
        memcpy(pack_ptr, msg->payload, pl);
    }

    char *to = msg->hr.mq_ctr.to_topic;

    int pu_rc = mosquitto_publish(mq_ctx->mosq, NULL, to, total_len, packet, 0, false);
    if (pu_rc != 0) {
        printf("%s() Failed....\n", __func__);
        return MQTT_ERR_PUBLISH_FAILED;
    }
    free(packet);

    return MQTT_SUCCESS;
}


int mqtt_signal_subscribe_topic(mqtt_t *ctx, const char *topic) {

    if (!ctx || !topic || !ctx->mosq) {
        return MQTT_ERR_INVALID;
    }

    int mid = 0;
    int res = mosquitto_subscribe(ctx->mosq, &mid, topic, 0);
    if (res != MOSQ_ERR_SUCCESS) {
        printf("[MQTT] subscribe failed : %s\n", mosquitto_strerror(res));
        return MQTT_ERR_SUBSCRIBE_FAILED;
    } else if (res == MOSQ_ERR_SUCCESS) {
        printf("[MQTT] subscribe success, topic=%s, mid=%d\n", topic, mid);
    }

    return MQTT_SUCCESS;
}

/**************** 斷線重連/斷線處理機制  （這部份尚未實做）**************/



