#ifndef DATACHANNEL_H
#define DATACHANNEL_H


#include <bits/pthreadtypes.h>
#include <rtc/rtc.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include "error_code.h"
#include "queue.h"

typedef enum {
    DC_FLAG_NONE                = 0,
    DC_FLAG_INIT_DONE           = (1 << 0),
    DC_FLAG_SIGNAL_CONNECTED    = (1 << 1),
    DC_FLAG_GATHERING_DONE      = (1 << 2),
    DC_FLAG_DC_OPEN             = (1 << 3),
    DC_FLAG_DC_CLOSED           = (1 << 4),
    DC_FLAG_NEED_RECONNECT      = (1 << 5),
    DC_FLAG_NEED_CLEANUP        = (1 << 6),
    DC_FLAG_TX_AVAILABLE        = (1 << 7),
    DC_FLAG_SEND_SDP            = (1 << 8)
} dc_flag_t ;


typedef struct {
    rtcConfiguration config;

    int peer_id; //mos_id
    rtcState peer_state;
    rtcGatheringState ga_state;
    int dc_id;

    uint32_t flags;
    volatile int  running;

    queue_msg_t msg;

} peer_ctx_t;



#endif






