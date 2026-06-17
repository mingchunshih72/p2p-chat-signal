#ifndef HANDLER_TASK_H
#define HANDLER_TASK_H

#include "queue.h"
#include <pthread.h>


typedef int (*handler_send_cb)(void *user_data, queue_msg_t *msg);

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

    bool registered;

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


// 註冊 Send Fun (For mqtt_signal & datachannel Module使用）
int handler_register_mqtt_sender(handler_ctx_t *h, handler_send_cb cb, void *user_data);
int handler_register_datachannel_sender(handler_ctx_t *h, handler_send_cb cb, void *user_data);



#endif // !HANDLER_TASK_H
