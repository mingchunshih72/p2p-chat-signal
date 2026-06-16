#ifndef COMM_ERROR_CODE
#define COMM_ERROR_CODE



typedef enum {
    DC_SUCCESS = 0,
    DC_ERR_INVALID = -1,
    DC_ERR_PEER_CONNCETION,
    DC_ERR_DATACHANNEL,
    DC_ERR_QUEUE_EXCEED_LIMIT
} dcErr_t;


typedef enum {
    MQTT_SUCCESS = 0,
    MQTT_ERR_INVALID = -1,
    MQTT_ERR_CREATE_CLIENT_FAILED,
    MQTT_ERR_SUBSCRIBE_FAILED,
    MQTT_ERR_PUBLISH_FAILED

} mqttErr_t;


typedef enum {
    QUEUE_SUCCESS = 0,
    QUEUE_ERR_INVALID = -1,
    QUEUE_ERR_EXCEED_LIMIT
} queueErr_t;


typedef enum {
    HANDLER_SUCCESS = 0,
    HANDLER_ERR_INVALID = -1,
    HANDLER_ERR_CREATE_THREAD
} handlerErr_t;

#endif
