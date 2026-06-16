#include "mqtt_signal.h"
#include "error_code.h"
#include "queue.h"
#include <mosquitto.h>
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include "handler_task.h"


// 1. register device id
// 2. transfer SDP (offer/anwser)
// 3. transfer candidat

// Caller  --> MQTT(signal server) <-- Callee
// Only responsible for forwarding message

// 每個client只訂閱自己的inbox，要傳給誰就publish到誰的inbox
// Topic :
//      p2p/{device_id}/in


#define MQTT_MAX_PAYLOAD_SIZE (16*1024)
#define MQTT_MAX_TOPIC_SIZE 128

// -------------------------- callback --------------------------------
void on_mqtt_connect(struct mosquitto *mosq, void *user_ptr, int rc) {

    mqtt_t *ctx = (mqtt_t *)user_ptr;
    if (!ctx || !mosq) {
        return;
    }

    if (rc != 0) {
        printf("[MQTT] connect failed rc: %d\n", rc);
        return;
    }

    int res = mosquitto_subscribe(ctx->mosq, NULL, ctx->subscribe_topic, 0);
    if (res != MOSQ_ERR_SUCCESS) {
        printf("[MQTT] subscribe failed : %s\n", mosquitto_strerror(res));
    } else if (res == MOSQ_ERR_SUCCESS) {
        printf("[MQTT] subscribe success\n");
        ctx->flags |= MQTT_FLAG_ONLINE;
    }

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
    ctx->flags |= MQTT_FLAG_CONNECTED;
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

    queue_msg_t tmp_msg = {0};
    queue_header_t *h = &tmp_msg.hr;
    memcpy(h, msg->payload, sizeof(*h));

    char *payload = (char * )msg->payload + sizeof(*h);
    tmp_msg.payload = malloc(h->payload_len + 1);
    if (!tmp_msg.payload) {
        return;
    }
    memcpy(tmp_msg.payload, payload, h->payload_len);
    tmp_msg.payload[h->payload_len] = '\0';

    // 這邊要將資料push出去
    printf("[MQTT] recv from=%s\n", h->from_topic);
    printf("[MQTT] recv to=%s\n", h->to_topic);
    printf("[MQTT] recv type=%d. cmd=%d\n", h->type, h->cmd);
    printf("[MQTT] recv payload: %s\n", tmp_msg.payload);

    if (h->cmd == MSG_CMD_REGISTER) {
        handler_put_rx(&tmp_msg);
    }

}

// -------------------------- wrapper ---------------------------------
int mqtt_signal_init(mqtt_t *ctx, const char *subscribe_topic, const char *mos_id) {

    if (!ctx || !subscribe_topic || !mos_id) {
        return MQTT_ERR_INVALID;
    }

    memset(ctx, 0, sizeof(*ctx));

    snprintf(ctx->cfg.broker_host, sizeof(ctx->cfg.broker_host), "%s", "broker.emqx.io");
    ctx->cfg.broker_port = 1883;
    ctx->cfg.keepalive = 60;

    snprintf(ctx->mos_id, sizeof(ctx->mos_id), "%s", mos_id);
    snprintf(ctx->subscribe_topic, sizeof(ctx->subscribe_topic), "%s", subscribe_topic);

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


int mqtt_signal_publish_msg(mqtt_t *ctx, int role, const char *topic, const void* payload, int payloadlen) {

    if (!ctx || !topic || !ctx->mosq || !payload || payloadlen <= 0) {
        return MQTT_ERR_INVALID;
    }

    if (payloadlen > MQTT_MAX_PAYLOAD_SIZE) {
        printf("payload too large....(< 16k)\n");
        return MQTT_ERR_INVALID;
    }


    char tmp[2048] = {0};
    queue_header_t hr;
    hr.type = MSG_TYPE_MQTT;

    if (!role) {
        hr.cmd = MSG_CMD_NONE;
    } else {
        hr.cmd = MSG_CMD_REGISTER;
    }

    hr.payload_len = payloadlen;
    snprintf(hr.from_topic, sizeof(hr.from_topic), "%s", ctx->subscribe_topic);
    snprintf(hr.to_topic, sizeof(hr.to_topic), "%s", topic);

    memcpy(tmp, &hr, sizeof(hr));
    memcpy(tmp + sizeof(hr), payload, payloadlen);

    // for check
    printf("[MQTT] Pub total_len=%zu, header_len=%zu, payload_len=%d\n", sizeof(hr) + payloadlen, sizeof(hr), payloadlen);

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


int main(int argc, char *argv[]) {

    mqtt_t mqtt;

    char id[64] = {0};
    char sub[MQTT_MAX_TOPIC_SIZE] = {0};
    char pub[MQTT_MAX_TOPIC_SIZE] = {0};
    snprintf(id, sizeof(id), "%s", argv[1]);

    if (strcmp(id, "A") == 0) {
        snprintf(sub, sizeof(sub), "mqtt/%s/in", argv[1]);
        snprintf(pub, sizeof(pub), "mqtt/%s/in", "B");
    } else if (strcmp(id, "B") == 0) {
        snprintf(sub, sizeof(sub), "mqtt/%s/in", argv[1]);
        snprintf(pub, sizeof(pub), "mqtt/%s/in", "A");
    } else {
        printf("Parameter Error!!\n");
        return MQTT_ERR_INVALID;
    }

    mqtt_signal_init(&mqtt, sub, id);

    // for check
    printf("[MQTT] id  = %s\n", mqtt.mos_id);
    printf("[MQTT] sub = %s\n", mqtt.subscribe_topic);


    mqtt_signal_connect(&mqtt);

    mqtt_signal_loop_start(&mqtt);

    while (1) {

        char buff[1024] = {0};

        printf("> ");
        if (fgets(buff, sizeof(buff), stdin) == NULL) {
            break;
        }

        if (strcmp("p2p", buff) == 0) {
            mqtt_signal_publish_msg(&mqtt, 1, "p2p/datachannel", buff, strlen(buff));
        }

        mqtt_signal_publish_msg(&mqtt, 0, pub, buff, strlen(buff));
    }

    return MQTT_SUCCESS;
}
