#ifndef HANDLER_TASK_H
#define HANDLER_TASK_H

#include "mqtt_signal.h"
#include "queue.h"
#include <pthread.h>
#include "datachannel.h"



typedef struct {
    mqtt_t *mqtt;
    peer_ctx_t *peer;

    queue_t rx_queue;
    queue_t tx_queue;
    pthread_t rx_tid;
    pthread_t tx_tid;

    volatile int running;
} handler_ctx_t;



int handler_task_init(handler_ctx_t *h);

void handler_task_stop(handler_ctx_t *h);


int handler_task_start(handler_ctx_t *h);
int handler_put_rx(queue_msg_t *in);
int handler_put_tx(queue_msg_t *in);


#endif // !HANDLER_TASK_H
