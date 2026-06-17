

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

        if (msg.hr.type == MSG_TYPE_TASK) {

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
        // for check

        if (msg.hr.type == MSG_TYPE_TASK) {

            if (h->mq_send_cb && msg.hr.cmd == MSG_CMD_REGISTER) {
                // 先測試對方是否可收到
                // 改寫payload
                char *req = "P2P Connection Request ";
                uint32_t new_len = snprintf(NULL, 0, "%s From %s", req, msg.hr.mq_ctr.from_topic);
                if (new_len > msg.hr.payload_len) {

                    free(msg.payload);
                    msg.payload = malloc(new_len + 1);

                    if (msg.payload) {
                        msg.payload_capacity = new_len;
                    }
                }

                memset(msg.payload, 0, msg.payload_capacity);
                snprintf((char *)msg.payload, new_len + 1, "%s From %s", req, msg.hr.mq_ctr.from_topic);

                msg.hr.payload_len = new_len;
                msg.hr.type = MSG_TYPE_MQTT;

                printf("[TX] %s\n", msg.payload);

                h->mq_send_cb(h->mq_user, &msg);

                h->registered = true;
            }
        }


        // 收到Tunnel


        free(msg.payload);
        msg.payload = NULL;

    }
    return NULL;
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
