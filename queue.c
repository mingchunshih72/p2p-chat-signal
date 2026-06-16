#include "queue.h"
#include "error_code.h"


//int queue_create(queue_type_t type) {
//
//    if (type >= MSG_TYPE_NONE) {
//        return QUEUE_ERR_INVALID;
//    }
//
//}


int queue_init(queue_t *q) {

    if (!q) {
        return QUEUE_ERR_INVALID;
    }
    memset(q, 0, sizeof(*q));
    pthread_mutex_init(&q->mutex, NULL);
    pthread_cond_init(&q->cond, NULL);

    return QUEUE_SUCCESS;
}

void queue_deinit(queue_t *q) {

    if (q) {
        pthread_mutex_destroy(&q->mutex);
        pthread_cond_destroy(&q->cond);
    }
}

int queue_push(queue_t *q, const queue_msg_t *input) {

    if (!q || !input) {
        return QUEUE_ERR_INVALID;
    }

    pthread_mutex_lock(&q->mutex);
    if (q->count >= QUEUE_RING_LIMIT) {
        pthread_mutex_unlock(&q->mutex);
        return QUEUE_ERR_EXCEED_LIMIT;
    }

    q->ring[q->tail] = *input;
    q->tail = (q->tail + 1) % QUEUE_RING_LIMIT;
    q->count ++;

    // wake up
    pthread_cond_signal(&q->cond);
    pthread_mutex_unlock(&q->mutex);
    return QUEUE_SUCCESS;
}


int queue_pop(queue_t *q, queue_msg_t *output) {

    if (!q) {
        return QUEUE_ERR_INVALID;
    }

    pthread_mutex_lock(&q->mutex);
    while(q->count == 0) {
        pthread_cond_wait(&q->cond, &q->mutex);
    }

    *output = q->ring[q->head];
    q->head = (q->head + 1) % QUEUE_RING_LIMIT;
    q->count --;

    pthread_mutex_unlock(&q->mutex);
    return QUEUE_SUCCESS;
}

