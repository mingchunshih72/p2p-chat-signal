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
    snprintf(handler.self_topic, sizeof(handler.self_topic), "%s", sub); // 本機 topic，往外送時當 from
    mqtt_signal_init(&handler, &mqtt, sub, id);
    dc_init(&handler, &peer);
    peer.role = role;

    // start
    handler_task_start(&handler);
    mqtt_signal_connect(&mqtt);
    mqtt_signal_loop_start(&mqtt);
    dc_create_peer(&peer);

    handler_register_mqtt_sender(&handler, mqtt_send_adapter, &mqtt);
    handler_register_datachannel_sender(&handler, dc_send_adapter, &peer);
    handler_register_datachannel_control(&handler, dc_control_adapter, &peer);
    // dc_setup_callback 已把所有 pc callback(含 on_datachannel) 掛好，caller/callee 皆可，
    // 不需再依角色另外呼叫 dc_wait_channels。
    dc_setup_callback(&peer);

    // 之後整條 req -> acc -> offer -> answer -> ice 都由 handler 事件驅動，不在 main 裡硬跑。
    // 規則：任一邊按 "p2p" 都可發起；兩邊同時按也安全 (handler 用 self_topic 字典序仲裁 caller，
    //       重複觸發被 negotiating 擋掉)。連上後輸入文字會自動改走 tunnel；斷線後自動退回 mqtt。
    while (handler.running) {

        char buff[1024] = {0};

        printf("> \n");
        if (fgets(buff, sizeof(buff), stdin) == NULL) {
            break;
        }
        buff[strcspn(buff, "\r\n")] = '\0';

        if (strcmp("p2p", buff) == 0) {
            // 發起 / 重連：交給 handler 強制(重)連 (清本地舊狀態 + 送 REQUEST)，協商與 pc 重置都由 handler 處理
            handler_user_connect(&handler, pub);
        } else if (strlen(buff) > 0) {
            if (peer.flags & DC_FLAG_DC_OPEN) {
                dc_send_text(&peer, buff);                 // 已連上 -> 走 tunnel
            } else {
                printf("(tunnel 未連線，改走 mqtt；要連線請先下 p2p)\n");
                mqtt_signal_publish_msg(&mqtt, pub, buff, strlen(buff), MSG_TYPE_NONE, MSG_CMD_NONE);
            }
        }
    }

    handler_task_stop(&handler);
    return MQTT_SUCCESS;
}
