#include "datachannel.h"
#include "mqtt_signal.h"
#include "handler_task.h"
#include "queue.h"
#include <stdio.h>
#include <string.h>
#include "testTunnel.h"




int main(int argc, char *argv[]) {

    handler_ctx_t handler;
    mqtt_t mqtt;
    peer_ctx_t peer;
    dc_role_t role;

    char id[64] = {0};
    char sub[MQTT_MAX_TOPIC_SIZE] = {0};
    char pub[MQTT_MAX_TOPIC_SIZE] = {0};
    int role;
    snprintf(id, sizeof(id), "%s", argv[1]);

    if (strcmp(id, "A") == 0) {
        role = ROLE_CALLER;
        snprintf(sub, sizeof(sub), "mqtt/%s/in", argv[1]);
        snprintf(pub, sizeof(pub), "mqtt/%s/in", "B");
    } else if (strcmp(id, "B") == 0) {
        role = ROLE_CALLEE;
        snprintf(sub, sizeof(sub), "mqtt/%s/in", argv[1]);
        snprintf(pub, sizeof(pub), "mqtt/%s/in", "A");
    } else {
        printf("%s() Parameter Error!!\n", __func__);
        return -1;
    }

    // init
    handler_task_init(&handler);
    mqtt_signal_init(&handler, &mqtt, sub, id);
    dc_init(&handler, &peer);


    // start
    handler_task_start(&handler);
    mqtt_signal_connect(&mqtt);
    mqtt_signal_loop_start(&mqtt);
    dc_create_peer(&peer);


    handler_register_mqtt_sender(&handler, mqtt_send_adapter, &mqtt);
    handler_register_datachannel_sender(&handler, dc_send_adapter, &peer);
    dc_setup_callback(&peer);

    if (role == ROLE_CALLER) {
        peer.role = role;
        dc_create_channels(&peer, "Caller");
        dc_send_sdp(&peer, "offer");
    } else if (role == ROLE_CALLEE) {
        peer.role = role;
        dc_wait_channels(&peer);
    }

    while (handler.running) {

        char buff[1024] = {0};

        printf("> \n");
        if (fgets(buff, sizeof(buff), stdin) == NULL) {
            break;
        }
        buff[strcspn(buff, "\r\n")] = '\0';
        //printf("input=[%s], len=%zu\n", buff, strlen(buff));

        if (strcmp("p2p", buff) == 0) {
            mqtt_signal_publish_msg(&mqtt, MSG_TYPE_TASK, pub, buff, strlen(buff));
        } else {
            mqtt_signal_publish_msg(&mqtt, MSG_TYPE_MQTT, pub, buff, strlen(buff));
        }

    }

    return MQTT_SUCCESS;
}
