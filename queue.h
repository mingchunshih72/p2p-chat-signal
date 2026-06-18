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

typedef enum {
    MSG_CMD_NONE,
    MSG_CMD_REQUEST,
    MSG_CMD_REGISTER,
    MSG_CMD_SDP_OFFER,
    MSG_CMD_SDP_ANWSER,
    MSG_CMD_ICE_CANDIDATE
} queue_cmd_t;


// recording info about tunnel
typedef struct {
    int from_dcid;
    int to_dcid;
} datachannel_control_t;

// recording info about mqtt
typedef struct {
    char from_topic[128];
    char to_topic[128];
} mqtt_control_t;


// 目前先暫時做單一條連線，之後在用peer table維護
typedef struct {
    char my_id[64];
    char peer_id[64];
} temp_id;


typedef struct {
    queue_cmd_t cmd;
    queue_type_t type;
    uint32_t start;
    uint32_t payload_len;

    temp_id tmp_id;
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
