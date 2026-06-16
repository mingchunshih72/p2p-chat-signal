

#include <pthread.h>
#include <stdio.h>
#include <stdint.h>
#include <string.h>
#include <stdlib.h>
#include <unistd.h>
#include "handler_task.h"
#include "mqtt_signal.h"
#include "queue.h"
#include "error_code.h"

static handler_ctx_t handler;


int handler_task_init(handler_ctx_t *h) {

    if (!h) {
        return HANDLER_ERR_INVALID;
    }
    memset(h, 0, sizeof(*h));

    //mqtt (topic=p2p/datachannel)
    mqtt_signal_init(h->mqtt, "p2p/datachannel", "handler_dc");
    mqtt_signal_connect(h->mqtt);
    if (!h->mqtt->mosq) {
        return -2;
    }
    mqtt_signal_loop_start(h->mqtt);

    //queue
    queue_init(&h->tx_queue);
    queue_init(&h->rx_queue);


    //control
    h->running = 1;

    return HANDLER_SUCCESS;
}

void handler_task_stop(handler_ctx_t *h) {

    if (h) {

        h->running = 0;

        pthread_join(h->rx_tid, NULL);
        pthread_join(h->tx_tid, NULL);

        pthread_cond_broadcast(&h->rx_queue.cond);
        pthread_cond_broadcast(&h->tx_queue.cond);
    }
}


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

        if (msg.hr.type == MSG_TYPE_MQTT) {
            if (msg.hr.cmd == MSG_CMD_REGISTER){
                // p2p/datachannel 收到訊息，代表說要申請用p2p通道連線（REGISTER)
                // 將資訊（src/dst) 傳給tx_task去處理
                queue_push(&h->tx_queue, &msg);
            }
        }

    }
    return NULL;
}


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



    }
}

int handler_task_start(handler_ctx_t *h) {

    if (!h) {
        return HANDLER_ERR_INVALID;
    }

    int res = 0;
    res = pthread_create(&h->rx_tid, NULL, handler_rx_task, h);
    res = pthread_create(&h->tx_tid, NULL, handler_tx_task, h);

    if (!res) {
        return HANDLER_ERR_CREATE_THREAD;
    }
    return HANDLER_SUCCESS;
}


int handler_put_rx(queue_msg_t *in) {

    if (!in) {
        return -1;
    }

    if (queue_push(&handler.rx_queue, in) < 0) {
        return -2;
    }

    return 0;
}

int handler_put_tx(queue_msg_t *in) {

    if (!in) {
        return -1;
    }

    if (queue_push(&handler.tx_queue, in) < 0) {
        return -2;
    }
    return 0;
}

int handler_get_rx(queue_msg_t *out) {

    if (!out) {
        return -1;
    }

    if (queue_pop(&handler.rx_queue, out) < 0) {
        return -2;
    }
    printf("[RX] type=%d, cmd=%d\n", out->hr.type, out->hr.cmd);
    printf("[RX] payload=%.*s\n", out->hr.payload_len, out->payload);

    return 0;
}

int handler_get_tx(queue_msg_t *out) {

    if (!out) {
        return -1;
    }

    if (queue_pop(&handler.tx_queue, out) < 0) {
        return -2;
    }
    printf("[TX] type=%d, cmd=%d\n", out->hr.type, out->hr.cmd);
    printf("[TX] payload=%.*s\n", out->hr.payload_len, out->payload);

    return 0;
}

