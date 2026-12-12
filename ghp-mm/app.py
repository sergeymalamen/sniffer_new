#!/usr/bin/env python3

import serial
import struct
import time
import json
import logging
import paho.mqtt.client as mqtt


# ==================================================
# CONFIGURATION
# ==================================================

VERSION = "2.4.4"

CONFIG_FILE = "/data/options.json"

SERIAL_PORT = (
    "/dev/serial/by-id/"
    "usb-FTDI_FT232R_USB_UART_BG009VVA-if00-port0"
)

BAUDRATE = 9600

MQTT_HOST = "core-mosquitto"
MQTT_PORT = 1883
MQTT_USER = ""
MQTT_PASSWORD = ""

MQTT_TOPIC_PREFIX = "GHP/10/240"

READ_DELAY = 0.05


# ==================================================
# LOGGING
# ==================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s: %(message)s"
)

logger = logging.getLogger("GHP-MM08")


# ==================================================
# LOAD OPTIONS
# ==================================================

try:

    with open(CONFIG_FILE, "r") as f:
        options = json.load(f)

    MQTT_HOST = options.get(
        "mqtt_host",
        MQTT_HOST
    )

    MQTT_PORT = int(
        options.get(
            "mqtt_port",
            MQTT_PORT
        )
    )

    MQTT_USER = options.get(
        "mqtt_user",
        MQTT_USER
    )

    MQTT_PASSWORD = options.get(
        "mqtt_password",
        MQTT_PASSWORD
    )

    logger.info("Настройки MQTT загружены")

except Exception as e:

    logger.warning(
        f"Ошибка загрузки настроек: {e}"
    )


# ==================================================
# GLOBAL VARIABLES
# ==================================================

buffer = bytearray()

last_data = {}

mqtt_connected = False

mqtt_client = None


# ==================================================
# MQTT CALLBACKS
# ==================================================

def on_connect(
    client,
    userdata,
    flags,
    reason_code,
    properties
):

    global mqtt_connected

    if reason_code == 0:

        mqtt_connected = True

        logger.info(
            "MQTT: подключение установлено"
        )

        # Повторная публикация последних данных
        # после восстановления соединения

        for addr, payload in list(last_data.items()):

            publish_register(
                addr,
                payload
            )

    else:

        mqtt_connected = False

        logger.error(
            f"MQTT: ошибка подключения {reason_code}"
        )


def on_disconnect(
    client,
    userdata,
    disconnect_flags,
    reason_code,
    properties
):

    global mqtt_connected

    mqtt_connected = False

    logger.warning(
        f"MQTT: соединение потеряно ({reason_code})"
    )


# ==================================================
# MQTT INITIALIZATION
# ==================================================

def setup_mqtt():

    global mqtt_client

    logger.info(
        f"MQTT connect: {MQTT_HOST}:{MQTT_PORT}"
    )

    mqtt_client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id="ghp_mm08_bridge",
        protocol=mqtt.MQTTv311
    )

    mqtt_client.on_connect = on_connect
    mqtt_client.on_disconnect = on_disconnect

    # Авторизация MQTT

    if MQTT_USER:

        mqtt_client.username_pw_set(
            username=MQTT_USER,
            password=MQTT_PASSWORD
        )

        logger.info(
            "MQTT: авторизация по имени пользователя включена"
        )

    else:

        logger.warning(
            "MQTT: имя пользователя не задано"
        )

    mqtt_client.reconnect_delay_set(
        min_delay=2,
        max_delay=30
    )

    mqtt_client.connect_async(
        MQTT_HOST,
        MQTT_PORT,
        60
    )

    mqtt_client.loop_start()

    logger.info(
        "MQTT: цикл подключения запущен"
    )


# ==================================================
# MODBUS CRC16
# ==================================================

def modbus_crc16(data: bytes) -> int:

    crc = 0xFFFF

    for pos in data:

        crc ^= pos

        for _ in range(8):

            if crc & 1:

                crc >>= 1
                crc ^= 0xA001

            else:

                crc >>= 1

    return crc


def verify_modbus_crc(data: bytes) -> bool:

    if len(data) < 4:
        return False

    received_crc = struct.unpack(
        "<H",
        data[-2:]
    )[0]

    calculated_crc = modbus_crc16(
        data[:-2]
    )

    return received_crc == calculated_crc


# ==================================================
# MQTT PUBLISH
# ==================================================

def publish_register(addr, payload):

    if not mqtt_connected:
        return

    topic = f"{MQTT_TOPIC_PREFIX}/{addr}"

    payload_json = json.dumps(
        list(payload)
    )

    try:

        result = mqtt_
