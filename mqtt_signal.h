#ifndef MQTT_SIGNAL_H
#define MQTT_SIGNAL_H


#include <mosquitto.h>
#include <pthread.h>
#include <bits/pthreadtypes.h>
#include <rtc/rtc.h>
#include <stdbool.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include <stdlib.h>
#include "handler_task.h"
#include "queue.h"



#define MQTT_MAX_PAYLOAD_SIZE (16*1024)
#define MQTT_MAX_TOPIC_SIZE 128



typedef enum {
    MQTT_FLAG_NONE        = 0,
    MQTT_FLAG_INIT_DONE   = (1 << 0),
    MQTT_FLAG_CONNECTED   = (1 << 1),
    MQTT_FLAG_RECONNECT   = (1 << 2),
    MQTT_FLAG_DISCONNECTED= (1 << 3)

} mqtt_flags_t;


typedef struct {
    char broker_host[128];
    int broker_port;
    int keepalive;
} mqtt_config_t;

typedef struct {

    mqtt_config_t cfg;

    char mos_id[64];
    struct mosquitto *mosq;

    char subscribe_topic[MQTT_MAX_TOPIC_SIZE];
    int subscribe_count;

    uint8_t flags;

    handler_ctx_t *h_ptr;

    bool return_req;

} mqtt_t;


int mqtt_signal_init(handler_ctx_t *h_ptr, mqtt_t *ctx, const char *sub_topic, const char *mos_id);

// 訂閱
int mqtt_signal_subscribe_topic(mqtt_t *ctx, const char *topic);


// 註冊callback(connect/subscribe/recv_msg)
// 連線到broker
// 成功後 訂閱topic
int mqtt_signal_connect(mqtt_t *ctx);


// 發送資料
int mqtt_signal_publish_msg(mqtt_t *ctx, const char *topic, const void* payload, int payloadlen, queue_type_t type, queue_cmd_t cmd);


// 啟動loop
void mqtt_signal_loop_start(mqtt_t *ctx);



// 給handler使用send功能
int mqtt_send_adapter(void *user_data, queue_msg_t *msg);

#endif // !MQTT_SIGNAL_H
