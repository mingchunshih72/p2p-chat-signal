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
#include "queue.h"


typedef enum {
    MQTT_FLAG_NONE        = 0,
    MQTT_FLAG_INIT_DONE   = (1 << 0),
    MQTT_FLAG_CONNECTED   = (1 << 1),
    MQTT_FLAG_ONLINE      = (1 << 2),
    MQTT_FLAG_RECONNECT   = (1 << 3),
    MQTT_FLAG_DISCONNECTED= (1 << 4)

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
    char subscribe_topic[128];
    char publish_topic[128];

    uint8_t flags;

} mqtt_t;

// id = topic name
// publish topic = p2p/<id>/in
// subscribe topic = p2p/<id>/out
int mqtt_signal_init(mqtt_t *ctx, const char *subscribe_topic, const char *mos_id);


// 註冊callback(connect/subscribe/recv_msg)
// 連線到broker
// 成功後 訂閱topic
int mqtt_signal_connect(mqtt_t *ctx);


// 發送資料
int mqtt_signal_publish_msg(mqtt_t *ctx, int role, const char *topic, const void* payload, int payloadlen);


// 啟動loop
void mqtt_signal_loop_start(mqtt_t *ctx);

#endif // !MQTT_SIGNAL_H
