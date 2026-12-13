#!/usr/bin/env python3

import serial
import struct
import time
import json
import logging
import threading

from collections import deque

import paho.mqtt.client as mqtt


# ==================================================
# CONFIGURATION
# ==================================================

VERSION = "2.5.1"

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

MQTT_PREFIX = "GHP"

READ_DELAY = 0.05

REQUEST_TIMEOUT = 10

MAX_PENDING = 32

MAX_BUFFER = 8192

STATS_INTERVAL = 60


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

    logger.info(
        "Настройки MQTT загружены"
    )

except Exception as e:

    logger.warning(
        f"Ошибка загрузки настроек: {e}"
    )


# ==================================================
# GLOBAL VARIABLES
# ==================================================

buffer = bytearray()

last_data = {}

pending_requests = deque()

request_stats = {}

unmatched_responses = 0

mqtt_connected = False

mqtt_client = None

mqtt_lock = threading.Lock()

last_stats_time = time.monotonic()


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

        with mqtt_lock:
            mqtt_connected = True

        logger.info(
            "MQTT: подключение установлено"
        )

        # Восстановление последних данных
        # после переподключения

        with mqtt_lock:
            cached = list(last_data.items())

        for key, payload in cached:

            function, addr = key

            publish_register(
                function,
                addr,
                payload
            )

    else:

        with mqtt_lock:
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

    with mqtt_lock:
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
        client_id="ghp_mm08_dev",
        protocol=mqtt.MQTTv311
    )

    mqtt_client.on_connect = on_connect
    mqtt_client.on_disconnect = on_disconnect

    if MQTT_USER:

        mqtt_client.username_pw_set(
            username=MQTT_USER,
            password=MQTT_PASSWORD
        )

        logger.info(
            "MQTT: авторизация включена"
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

def modbus_crc16(data):

    crc = 0xFFFF

    for byte in data:

        crc ^= byte

        for _ in range(8):

            if crc & 1:

                crc >>= 1
                crc ^= 0xA001

            else:

                crc >>= 1

    return crc


def verify_crc(data):

    if len(data) < 4:
        return False

    received = struct.unpack(
        "<H",
        data[-2:]
    )[0]

    calculated = modbus_crc16(
        data[:-2]
    )

    return received == calculated


# ==================================================
# MQTT PUBLISH
# ==================================================

def publish_register(function, addr, payload):

    with mqtt_lock:
        connected = mqtt_connected

    if not connected:
        return

    topic = (
        f"{MQTT_PREFIX}/"
        f"{function}/240/{addr}"
    )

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
                f"{topic} rc={result.rc}"
            )

    except Exception as e:

        logger.error(
            f"MQTT publish exception: {e}"
        )


# ==================================================
# REGISTER PROCESSING
# ==================================================

def process_register(function, addr, payload):

    key = (function, addr)

    # Публикация каждого полученного пакета

    publish_register(
        function,
        addr,
        payload
    )

    with mqtt_lock:
        old_payload = last_data.get(key)
        last_data[key] = payload

    if old_payload is None:

        logger.info(
            f"NEW FUNC={function} "
            f"ADDR={addr} "
            f"DATA={payload}"
        )

        return

    if old_payload == payload:
        return

    logger.info(
        f"CHANGED FUNC={function} ADDR={addr}"
    )

    if len(old_payload) != len(payload):

        logger.info(
            f"COUNT {len(old_payload)} "
            f"-> {len(payload)}"
        )

    for index in range(
        max(len(old_payload), len(payload))
    ):

        old = (
            old_payload[index]
            if index < len(old_payload)
            else None
        )

        new = (
            payload[index]
            if index < len(payload)
            else None
        )

        if old != new:

            logger.info(
                f"REG[{index}] {old} -> {new}"
            )


# ==================================================
# STATISTICS
# ==================================================

def ensure_stats(addr, count):

    if addr not in request_stats:

        request_stats[addr] = {
            "requests": 0,
            "responses": 0,
            "exceptions": 0,
            "timeouts": 0,
            "count": count
        }

        logger.info(
            f"NEW MODBUS ADDRESS: {addr}"
        )

    return request_stats[addr]


def print_statistics():

    global last_stats_time

    now = time.monotonic()

    if now - last_stats_time < STATS_INTERVAL:
        return

    last_stats_time = now

    logger.info("=" * 60)
    logger.info("MODBUS FUNCTION 03 STATISTICS")
    logger.info("=" * 60)

    logger.info(
        f"UPTIME: {int(now - start_time)} seconds"
    )

    if not request_stats:

        logger.info(
            "Пока нет запросов функции 03"
        )

    for addr in sorted(request_stats):

        stats = request_stats[addr]

        logger.info(
            f"ADDR={addr} "
            f"REQUESTS={stats['requests']} "
            f"RESPONSES={stats['responses']} "
            f"EXCEPTIONS={stats['exceptions']} "
            f"TIMEOUTS={stats['timeouts']} "
            f"COUNT={stats['count']}"
        )

    logger.info(
        f"UNMATCHED RESPONSES={unmatched_responses}"
    )

    logger.info(
        f"PENDING REQUESTS={len(pending_requests)}"
    )

    logger.info("=" * 60)


# ==================================================
# REQUEST TRACKING
# ==================================================

def cleanup_requests():

    now = time.monotonic()

    while pending_requests:

        request = pending_requests[0]

        if now - request["time"] <= REQUEST_TIMEOUT:
            break

        expired = pending_requests.popleft()

        addr = expired["addr"]

        stats = ensure_stats(
            addr,
            expired["count"]
        )

        stats["timeouts"] += 1

        logger.debug(
            f"REQUEST TIMEOUT ADDR={addr}"
        )


def register_read_request(addr, count):

    cleanup_requests()

    if len(pending_requests) >= MAX_PENDING:

        expired = pending_requests.popleft()

        stats = ensure_stats(
            expired["addr"],
            expired["count"]
        )

        stats["timeouts"] += 1

    pending_requests.append({
        "addr": addr,
        "count": count,
        "time": time.monotonic()
    })

    stats = ensure_stats(
        addr,
        count
    )

    stats["requests"] += 1
    stats["count"] = count


# ==================================================
# FUNCTION 03 RESPONSE
# ==================================================

def process_read_response(packet):

    global unmatched_responses

    byte_count = packet[2]

    if byte_count == 0 or byte_count % 2:
        return

    count = byte_count // 2

    payload = struct.unpack(
        f">{count}h",
        packet[3:-2]
    )

    cleanup_requests()

    if not pending_requests:

        unmatched_responses += 1

        logger.warning(
            f"READ RESPONSE without request "
            f"COUNT={count}"
        )

        return

    match_index = None

    for index, request in enumerate(pending_requests):

        if request["count"] == count:

            match_index = index
            break

    if match_index is None:

        unmatched_responses += 1

        logger.warning(
            f"READ RESPONSE unmatched COUNT={count}"
        )

        return

    request = pending_requests[match_index]

    del pending_requests[match_index]

    addr = request["addr"]

    stats = ensure_stats(
        addr,
        count
    )

    stats["responses"] += 1

    process_register(
        3,
        addr,
        payload
    )


# ==================================================
# MODBUS DECODER
# ==================================================

def decode_buffer(buf):

    while True:

        cleanup_requests()

        if len(buf) < 5:
            return buf

        pos = buf.find(0xF0)

        if pos < 0:
            return bytearray()

        if pos > 0:
            del buf[:pos]

        if len(buf) < 5:
            return buf

        func = buf[1]

        # ------------------------------------------
        # FUNCTION 16
        # ------------------------------------------

        if func == 16:

            if len(buf) < 7:
                return buf

            byte_count = buf[6]

            if (
                byte_count == 0
                or byte_count > 250
                or byte_count % 2
            ):

                del buf[0]
                continue

            packet_size = byte_count + 9

            if len(buf) < packet_size:
                return buf

            packet = bytes(
                buf[:packet_size]
            )

            if verify_crc(packet):

                addr = struct.unpack(
                    ">H",
                    packet[2:4]
                )[0]

                count = byte_count // 2

                payload = struct.unpack(
                    f">{count}h",
                    packet[7:-2]
                )

                process_register(
                    10,
                    addr,
                    payload
                )

                del buf[:packet_size]
                continue

            # Короткое подтверждение функции 16

            if len(buf) >= 8:

                short_packet = bytes(buf[:8])

                if verify_crc(short_packet):

                    del buf[:8]
                    continue

            del buf[0]
            continue

        # ------------------------------------------
        # FUNCTION 03
        # ------------------------------------------

        elif func == 3:

            if len(buf) >= 8:

                request_packet = bytes(buf[:8])

                if verify_crc(request_packet):

                    addr, count = struct.unpack(
                        ">HH",
                        request_packet[2:6]
                    )

                    if 1 <= count <= 125:

                        register_read_request(
                            addr,
                            count
                        )

                        del buf[:8]
                        continue

            byte_count = buf[2]

            if (
                byte_count == 0
                or byte_count > 250
                or byte_count % 2
            ):

                del buf[0]
                continue

            packet_size = byte_count + 5

            if len(buf) < packet_size:
                return buf

            packet = bytes(
                buf[:packet_size]
            )

            if verify_crc(packet):

                process_read_response(
                    packet
                )

                del buf[:packet_size]
                continue

            del buf[0]
            continue

        # ------------------------------------------
        # MODBUS EXCEPTION 83
        # ------------------------------------------

        elif func == 0x83:

            if len(buf) < 5:
                return buf

            packet = bytes(buf[:5])

            if verify_crc(packet):

                if pending_requests:

                    request = pending_requests.popleft()

                    addr = request["addr"]

                    stats = ensure_stats(
                        addr,
                        request["count"]
                    )

                    stats["exceptions"] += 1

                logger.warning(
                    f"MODBUS EXCEPTION 03: "
                    f"code={packet[2]}"
                )

                del buf[:5]
                continue

            del buf[0]
            continue

        # ------------------------------------------
        # UNKNOWN FUNCTION
        # ------------------------------------------

        del buf[0]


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

start_time = time.monotonic()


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

                if len(buffer) > MAX_BUFFER:

                    logger.warning(
                        "Serial buffer overflow: reset"
                    )

                    buffer.clear()

                    pending_requests.clear()

            cleanup_requests()

            print_statistics()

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
            pending_requests.clear()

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
