#!/usr/bin/env python3

import json
import logging
import struct
import threading
import time

from collections import deque, defaultdict

import serial
import paho.mqtt.client as mqtt


# ==================================================
# CONFIGURATION
# ==================================================

VERSION = "2.5.5"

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

READ_DELAY = 0.01
REQUEST_TIMEOUT = 10.0

MAX_PENDING = 32
MAX_BUFFER = 8192

STATS_INTERVAL = 60.0

DEVICE_ADDRESSES = (0xF0, 0xFB, 0xE0)

# Correlation settings

CORRELATION_WINDOW = 2.0
MIN_MATCHES = 5

MAX_EVENTS = 100
MAX_PAIRS = 500

HISTORY_SIZE = 10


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
        "mqtt_host", MQTT_HOST
    )

    MQTT_PORT = int(
        options.get("mqtt_port", MQTT_PORT)
    )

    MQTT_USER = options.get(
        "mqtt_user", MQTT_USER
    )

    MQTT_PASSWORD = options.get(
        "mqtt_password", MQTT_PASSWORD
    )

    logger.info("Настройки MQTT загружены")

except Exception as e:

    logger.warning(
        f"Ошибка загрузки настроек: {e}"
    )


# ==================================================
# GLOBAL STATE
# ==================================================

buffer = bytearray()

pending_requests = deque()
frame_history = deque(maxlen=HISTORY_SIZE)

last_data = {}
request_stats = {}

fb_registers = {}
e0_registers = {}

# Correlation data

change_events = {
    0xFB: deque(maxlen=MAX_EVENTS),
    0xE0: deque(maxlen=MAX_EVENTS)
}

register_changes = defaultdict(int)

correlation_stats = {}

correlation_candidates = set()

mqtt_client = None
mqtt_connected = False

mqtt_lock = threading.Lock()

start_time = time.monotonic()
last_stats_time = start_time

serial_stats = {
    "rx_bytes": 0,
    "valid_frames": 0,
    "crc_errors": 0,
    "invalid_frames": 0,
    "discarded_bytes": 0,
    "buffer_overflows": 0,
    "serial_errors": 0,
    "unmatched_responses": 0,
    "expired_requests": 0,
    "queue_overflows": 0,
    "mqtt_publish_errors": 0
}

device_stats = {
    slave: {
        "frames": 0,
        "bytes": 0,
        "functions": {}
    }
    for slave in DEVICE_ADDRESSES
}


# ==================================================
# HELPERS
# ==================================================

def hex_preview(data, limit=128):

    raw = bytes(data)

    if len(raw) > limit:
        return raw[:limit].hex(" ") + " ..."

    return raw.hex(" ")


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
            f"NEW MODBUS ADDRESS={addr}"
        )

    return request_stats[addr]


def register_frame(packet):

    slave = packet[0]
    function = packet[1]

    serial_stats["valid_frames"] += 1

    stats = device_stats[slave]

    stats["frames"] += 1
    stats["bytes"] += len(packet)

    functions = stats["functions"]

    functions[function] = (
        functions.get(function, 0) + 1
    )


def remember_frame(packet, kind):

    frame_history.append({
        "time": time.monotonic(),
        "slave": packet[0],
        "kind": kind,
        "raw": bytes(packet)
    })


def log_frame_history():

    now = time.monotonic()

    logger.warning("LAST VALID FRAMES:")

    for frame in frame_history:

        age = now - frame["time"]

        logger.warning(
            f"AGE={age:.2f}s "
            f"SLAVE={frame['slave']:02X} "
            f"TYPE={frame['kind']} "
            f"RAW={hex_preview(frame['raw'])}"
        )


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
            cached = list(last_data.items())

        logger.info(
            "MQTT: подключение установлено"
        )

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
# MQTT SETUP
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
                crc = (crc >> 1) ^ 0xA001
            else:
                crc >>= 1

    return crc & 0xFFFF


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

    if not connected or mqtt_client is None:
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

            serial_stats["mqtt_publish_errors"] += 1

            logger.error(
                f"MQTT publish error "
                f"topic={topic} rc={result.rc}"
            )

    except Exception as e:

        serial_stats["mqtt_publish_errors"] += 1

        logger.error(
            f"MQTT publish exception: {e}"
        )


# ==================================================
# REGISTER PROCESSING
# ==================================================

def process_register(function, addr, payload):

    key = (function, addr)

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
            f"ADDR={addr} DATA={payload}"
        )

        return

    if old_payload == payload:
        return

    logger.info(
        f"CHANGED FUNC={function} ADDR={addr}"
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
# CORRELATION ENGINE
# ==================================================

def register_key(slave, addr, index):

    return (
        slave,
        addr,
        index
    )


def pair_key(first, second):

    if first["slave"] == 0xFB:

        fb = first
        e0 = second

    else:

        fb = second
        e0 = first

    return (
        fb["addr"],
        fb["index"],
        e0["addr"],
        e0["index"]
    )


def cleanup_change_events(now):

    # Keep only events within the correlation window.
    # Each event can be used for one match per counterpart.

    for events in change_events.values():

        while events:

            if now - events[0]["time"] <= CORRELATION_WINDOW:
                break

            events.popleft()


def record_change(slave, addr, index, old, new):

    now = time.monotonic()

    key = register_key(
        slave,
        addr,
        index
    )

    register_changes[key] += 1

    event = {
        "slave": slave,
        "addr": addr,
        "index": index,
        "old": old,
        "new": new,
        "time": now,
        "matched_pairs": set()
    }

    cleanup_change_events(now)

    other_slave = (
        0xE0 if slave == 0xFB else 0xFB
    )

    for other in change_events[other_slave]:

        if (
            event["old"] != other["old"]
            or event["new"] != other["new"]
        ):
            continue

        delay = abs(
            event["time"] - other["time"]
        )

        if delay > CORRELATION_WINDOW:
            continue

        key_pair = pair_key(
            event,
            other
        )

        # Prevent counting the same pair twice
        # for a single event.

        if key_pair in other["matched_pairs"]:
            continue

        if key_pair in event["matched_pairs"]:
            continue

        if (
            key_pair not in correlation_stats
            and len(correlation_stats) >= MAX_PAIRS
        ):
            continue

        event["matched_pairs"].add(key_pair)
        other["matched_pairs"].add(key_pair)

        if key_pair not in correlation_stats:

            correlation_stats[key_pair] = {
                "matches": 0,
                "total_delay": 0.0,
                "min_delay": delay,
                "max_delay": delay,
                "last_match": now
            }

        stats = correlation_stats[key_pair]

        stats["matches"] += 1
        stats["total_delay"] += delay

        stats["min_delay"] = min(
            stats["min_delay"],
            delay
        )

        stats["max_delay"] = max(
            stats["max_delay"],
            delay
        )

        stats["last_match"] = now

        if (
            stats["matches"] >= MIN_MATCHES
            and key_pair not in correlation_candidates
        ):

            correlation_candidates.add(key_pair)

            fb_addr, fb_index, e0_addr, e0_index = key_pair

            logger.info("=" * 60)
            logger.info("CORRELATION CANDIDATE")
            logger.info(
                f"FB ADDR={fb_addr} REG[{fb_index}]"
            )
            logger.info(
                f"E0 ADDR={e0_addr} REG[{e0_index}]"
            )
            logger.info(
                f"MATCHES={stats['matches']}"
            )
            logger.info("=" * 60)

    change_events[slave].append(event)


# ==================================================
# FB / E0 REGISTER ANALYSIS
# ==================================================

def analyze_register_block(slave, addr, payload):

    if slave == 0xFB:

        blocks = fb_registers
        name = "FB"

    elif slave == 0xE0:

        blocks = e0_registers
        name = "E0"

    else:
        return

    key = (addr, len(payload))

    now = time.monotonic()

    if key not in blocks:

        blocks[key] = {
            "data": payload,
            "frames": 1,
            "changes": 0,
            "last_change": now
        }

        logger.info(
            f"NEW {name} BLOCK "
            f"ADDR={addr} "
            f"COUNT={len(payload)}"
        )

        return

    block = blocks[key]

    block["frames"] += 1

    old_payload = block["data"]

    if old_payload == payload:
        return

    block["changes"] += 1
    block["last_change"] = now
    block["data"] = payload

    logger.debug(
        f"{name} BLOCK CHANGED "
        f"ADDR={addr}"
    )

    for index, (old, new) in enumerate(
        zip(old_payload, payload)
    ):

        if old != new:

            record_change(
                slave,
                addr,
                index,
                old,
                new
            )


# ==================================================
# REQUEST TRACKING
# ==================================================

def expire_request(request, reason):

    addr = request["addr"]
    count = request["count"]

    stats = ensure_stats(addr, count)

    stats["timeouts"] += 1

    serial_stats["expired_requests"] += 1


def cleanup_requests():

    now = time.monotonic()

    while pending_requests:

        request = pending_requests[0]

        if now - request["time"] <= REQUEST_TIMEOUT:
            break

        expired = pending_requests.popleft()

        expire_request(
            expired,
            "timeout"
        )


def register_read_request(slave, addr, count):

    cleanup_requests()

    if len(pending_requests) >= MAX_PENDING:

        expired = pending_requests.popleft()

        serial_stats["queue_overflows"] += 1

        expire_request(
            expired,
            "queue_overflow"
        )

    pending_requests.append({
        "slave": slave,
        "addr": addr,
        "count": count,
        "time": time.monotonic()
    })

    stats = ensure_stats(addr, count)

    stats["requests"] += 1
    stats["count"] = count


# ==================================================
# FUNCTION 03 RESPONSE
# ==================================================

def process_read_response(packet):

    slave = packet[0]

    byte_count = packet[2]
    count = byte_count // 2

    payload = struct.unpack(
        f">{count}h",
        packet[3:-2]
    )

    cleanup_requests()

    match_index = None

    for index, request in enumerate(pending_requests):

        if (
            request["slave"] == slave
            and request["count"] == count
        ):

            match_index = index
            break

    if match_index is None:

        serial_stats["unmatched_responses"] += 1

        logger.warning(
            f"UNMATCHED RESPONSE "
            f"SLAVE={slave:02X} "
            f"COUNT={count} "
            f"RAW={hex_preview(packet)}"
        )

        log_frame_history()
        return

    request = pending_requests[match_index]

    del pending_requests[match_index]

    addr = request["addr"]

    stats = ensure_stats(addr, count)

    stats["responses"] += 1

    if slave == 0xF0:

        process_register(
            3,
            addr,
            payload
        )


# ==================================================
# FUNCTION 03 EXCEPTION
# ==================================================

def process_exception(packet):

    slave = packet[0]

    cleanup_requests()

    for index, request in enumerate(pending_requests):

        if request["slave"] == slave:

            addr = request["addr"]

            stats = ensure_stats(
                addr,
                request["count"]
            )

            stats["exceptions"] += 1

            del pending_requests[index]

            return


# ==================================================
# FRAME IDENTIFICATION
# ==================================================

def identify_frame(buf):

    if len(buf) < 2:
        return "wait", 0, None

    slave = buf[0]
    func = buf[1]

    if slave not in DEVICE_ADDRESSES:
        return "invalid", 1, None

    if func == 0x83:

        if len(buf) < 5:
            return "wait", 0, None

        if verify_crc(bytes(buf[:5])):
            return "valid", 5, "exception03"

        return "invalid", 1, None

    if func in (0x03, 0x04):

        if len(buf) < 3:
            return "wait", 0, None

        if len(buf) >= 8:

            packet = bytes(buf[:8])

            if verify_crc(packet):

                addr, count = struct.unpack(
                    ">HH",
                    packet[2:6]
                )

                if 1 <= count <= 125:

                    kind = (
                        "request03"
                        if func == 0x03
                        else "request04"
                    )

                    return "valid", 8, kind

        byte_count = buf[2]

        if (
            byte_count == 0
            or byte_count > 250
            or byte_count % 2
        ):
            return "invalid", 1, None

        packet_size = byte_count + 5

        if len(buf) < packet_size:
            return "wait", 0, None

        if verify_crc(bytes(buf[:packet_size])):

            kind = (
                "response03"
                if func == 0x03
                else "response04"
            )

            return "valid", packet_size, kind

        return "invalid", 1, None

    if func == 0x10:

        if len(buf) < 7:
            return "wait", 0, None

        if len(buf) >= 8:

            if verify_crc(bytes(buf[:8])):
                return "valid", 8, "ack16"

        byte_count = buf[6]

        if (
            byte_count == 0
            or byte_count > 250
            or byte_count % 2
        ):
            return "invalid", 1, None

        packet_size = byte_count +  packet_size:
            return "wait", 0, None

        if verify_crc(bytes(buf[:packet_size])):
            return "valid", packet_size, "write16"

        return "invalid", 1, None

    return "invalid", 1, None


# ==================================================
# MODBUS DECODER
# ==================================================

def decode_buffer(buf):

    while True:

        cleanup_requests()

        if len(buf) < 2:
            return buf

        pos = next(
            (
                i
                for i, value in enumerate(buf)
                if value in DEVICE_ADDRESSES
            ),
            -1
        )

        if pos < 0:

            serial_stats["discarded_bytes"] += len(buf)

            buf.clear()
            return buf

        if pos > 0:

            serial_stats["discarded_bytes"] += pos

            del buf[:pos]

        status, packet_size, kind = identify_frame(buf)

        if status == "wait":
            return buf

        if status == "invalid":

            serial_stats["invalid_frames"] += 1
            serial_stats["discarded_bytes"] += 1

            del buf[0]
            continue

        packet = bytes(buf[:packet_size])

        register_frame(packet)

        slave = packet[0]

        if kind == "write16":

            addr = struct.unpack(
                ">H",
                packet[2:4]
            )[0]

            count = packet[6] // 2

            payload = struct.unpack(
                f">{count}h",
                packet[7:-2]
            )

            if slave == 0xF0:

                process_register(
                    10,
                    addr,
                    payload
                )

            elif slave in (0xFB, 0xE0):

                analyze_register_block(
                    slave,
                    addr,
                    payload
                )

        elif kind == "request03":

            addr, count = struct.unpack(
                ">HH",
                packet[2:6]
            )

            if slave == 0xF0:

                register_read_request(
                    slave,
                    addr,
                    count
                )

        elif kind == "response03":

            if slave == 0xF0:

                process_read_response(packet)

        elif kind == "exception03":

            if slave == 0xF0:

                process_exception(packet)

        remember_frame(packet, kind)

        del buf[:packet_size]


# ==================================================
# STATISTICS
# ==================================================

def print_correlation_statistics():

    logger.info("CORRELATION STATISTICS")

    if not correlation_stats:

        logger.info("No correlations detected")
        return

    ranked = sorted(
        correlation_stats.items(),
        key=lambda item: item[1]["matches"],
        reverse=True
    )

    for key, stats in ranked[:20]:

        fb_addr, fb_index, e0_addr, e0_index = key

        matches = stats["matches"]

        avg_delay = (
            stats["total_delay"] / matches
        )

        fb_changes = register_changes[
            (0xFB, fb_addr, fb_index)
        ]

        e0_changes = register_changes[
            (0xE0, e0_addr, e0_index)
        ]

        status = (
            "CANDIDATE"
            if matches >= MIN_MATCHES
            else "OBSERVING"
        )

        logger.info(
            f"FB={fb_addr}/{fb_index} "
            f"E0={e0_addr}/{e0_index} "
            f"MATCHES={matches} "
            f"FB_CHANGES={fb_changes} "
            f"E0_CHANGES={e0_changes} "
            f"AVG_DELAY={avg_delay:.3f}s "
            f"STATUS={status}"
        )


def print_statistics():

    global last_stats_time

    now = time.monotonic()

    if now - last_stats_time < STATS_INTERVAL:
        return

    last_stats_time = now

    cleanup_requests()

    with mqtt_lock:
        connected = mqtt_connected

    logger.info("=" * 60)
    logger.info(
        f"GHP-MM08 DIAGNOSTICS v{VERSION}"
    )
    logger.info("=" * 60)

    logger.info(
        f"UPTIME={int(now - start_time)} seconds"
    )

    logger.info("SERIAL STATISTICS")

    for key in (
        "rx_bytes",
        "valid_frames",
        "crc_errors",
        "invalid_frames",
        "discarded_bytes",
        "buffer_overflows",
        "serial_errors"
    ):

        logger.info(
            f"{key.upper()}={serial_stats[key]}"
        )

    logger.info("MODBUS DEVICES")

    for slave in DEVICE_ADDRESSES:

        stats = device_stats[slave]

        logger.info(
            f"DEVICE={slave:02X} "
            f"FRAMES={stats['frames']} "
            f"BYTES={stats['bytes']}"
        )

    logger.info("MODBUS FUNCTION 03")

    for addr in sorted(request_stats):

        stats = request_stats[addr]

        logger.info(
            f"ADDR={addr} "
            f"REQUESTS={stats['requests']} "
            f"RESPONSES={stats['responses']} "
            f"EXCEPTIONS={stats['exceptions']} "
            f"TIMEOUTS={stats['timeouts']}"
        )

    logger.info(
        f"UNMATCHED_RESPONSES="
        f"{serial_stats['unmatched_responses']}"
    )

    print_correlation_statistics()

    logger.info("MQTT STATISTICS")

    logger.info(
        f"CONNECTED={connected}"
    )

    logger.info(
        f"PUBLISH_ERRORS="
        f"{serial_stats['mqtt_publish_errors']}"
    )

    logger.info("=" * 60)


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

            waiting = ser.in_waiting

            if waiting:

                data = ser.read(
                    min(waiting, 4096)
                )

                serial_stats["rx_bytes"] += len(data)

                buffer.extend(data)

                decode_buffer(buffer)

                if len(buffer) > MAX_BUFFER:

                    serial_stats["buffer_overflows"] += 1

                    logger.warning(
                        "Serial buffer overflow: reset"
                    )

                    buffer.clear()
                    pending_requests.clear()

            cleanup_requests()

            print_statistics()

            time.sleep(READ_DELAY)

        except serial.SerialException as e:

            serial_stats["serial_errors"] += 1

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
