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

        result = mqtt_client.publish(
            topic,
            payload_json,
            qos=1,
            retain=True
        )

        if result.rc != mqtt.MQTT_ERR_SUCCESS:

            logger.error(
                f"MQTT publish error: "
                f"topic={topic} "
                f"rc={result.rc}"
            )

    except Exception as e:

        logger.error(
            f"MQTT publish exception: {e}"
        )


# ==================================================
# REGISTER PROCESSING
# ==================================================

def process_register(addr, payload):

    # Публикуем каждый полученный регистр

    publish_register(
        addr,
        payload
    )

    # Логируем только новые или изменившиеся данные

    if addr not in last_data:

        last_data[addr] = payload

        logger.info(
            f"NEW ADDR {addr}: {payload}"
        )

        return

    old_payload = last_data[addr]

    if old_payload == payload:
        return

    logger.info(
        f"CHANGED ADDR {addr}"
    )

    for index, (old, new) in enumerate(
        zip(old_payload, payload)
    ):

        if old != new:

            logger.info(
                f"REG[{index}] "
                f"{old} -> {new}"
            )

    last_data[addr] = payload


# ==================================================
# MODBUS DECODER
# ==================================================

def decode_buffer(buf):

    while True:

        if len(buf) < 8:
            return buf

        pos = buf.find(0xF0)

        if pos < 0:

            if len(buf) > 8:
                return buf[-8:]

            return buf

        if pos > 0:
            buf = buf[pos:]

        if len(buf) < 8:
            return buf

        func = buf[1]

        # ------------------------------------------
        # FUNCTION 16
        # WRITE MULTIPLE REGISTERS
        # ------------------------------------------

        if func == 16:

            byte_count = buf[6]

            packet_size = byte_count + 9

            if len(buf) < packet_size:
                return buf

            packet = bytes(
                buf[:packet_size]
            )

            if verify_modbus_crc(packet):

                addr = struct.unpack(
                    ">H",
                    packet[2:4]
                )[0]

                count = (
                    packet_size - 9
                ) // 2

                payload = struct.unpack(
                    f">{count}h",
                    packet[7:-2]
                )

                process_register(
                    addr,
                    payload
                )

                buf = buf[packet_size:]

                continue

            buf = buf[1:]

            continue

        # ------------------------------------------
        # FUNCTION 03
        # READ REQUEST
        # ------------------------------------------

        elif func == 3:

            packet = bytes(
                buf[:8]
            )

            if verify_modbus_crc(packet):

                addr = struct.unpack(
                    ">H",
                    packet[2:4]
                )[0]

                # Запросы чтения не публикуем

                buf = buf[8:]

                continue

            buf = buf[1:]

            continue

        # ------------------------------------------
        # UNKNOWN FUNCTION
        # ------------------------------------------

        buf = buf[1:]


# ==================================================
# SERIAL CONNECTION
# ==================================================

def open_serial():

    while True:

        try:

            ser = serial.Serial(
                port=SERIAL_PORT,
                baudrate=BAUDRATE,
                bytesize=serial.EIGHTBITS,
                parity=serial.PARITY_NONE,
                stopbits=serial.STOPBITS_ONE,
                timeout=0
            )

            logger.info(
                f"Serial port opened: {SERIAL_PORT}"
            )

            ser.reset_input_buffer()

            return ser

        except Exception as e:

            logger.error(
                f"Serial connection error: {e}"
            )

            time.sleep(5)


# ==================================================
# MAIN
# ==================================================

def main():

    global buffer

    logger.info(
        f"GHP-MM08 MQTT Bridge v{VERSION}"
    )

    setup_mqtt()

    ser = open_serial()

    logger.info(
        "Ожидание данных GHP-MM08..."
    )

    while True:

        try:

            data = ser.read(1)

            if ser.in_waiting:

                data += ser.read(
                    ser.in_waiting
                )

            if data:

                buffer.extend(data)

                buffer = decode_buffer(
                    buffer
                )

            time.sleep(READ_DELAY)

        except serial.SerialException as e:

            logger.error(
                f"Serial error: {e}"
            )

            try:
                ser.close()
            except Exception:
                pass

            buffer.clear()

            ser = open_serial()

        except Exception as e:

            logger.exception(
                f"Ошибка основного цикла: {e}"
            )

            time.sleep(1)


# ==================================================
# START
# ==================================================

if __name__ == "__main__":

    try:

        main()

    except KeyboardInterrupt:

        logger.info(
            "Остановка GHP-MM08"
        )

    finally:

        if mqtt_client is not None:

            mqtt_client.loop_stop()

            mqtt_client.disconnect()
