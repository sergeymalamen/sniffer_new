#!/usr/bin/env python3
"""GHP-MM08 passive Modbus monitor, MQTT bridge and correlation analyzer v2.6.0."""
import json
import logging
import struct
import threading
import time
from collections import defaultdict, deque

import serial
import paho.mqtt.client as mqtt

VERSION = "2.6.0"
SERIAL_PORT = "/dev/serial/by-id/usb-FTDI_FT232R_USB_UART_BG009VVA-if00-port0"
BAUDRATE = 9600
MQTT_HOST, MQTT_PORT = "core-mosquitto", 1883
MQTT_USER, MQTT_PASSWORD = "", ""
READ_DELAY = 0.01
REQUEST_TIMEOUT = 10.0
STATS_INTERVAL = 60.0
MAX_BUFFER = 8192
MAX_PENDING = 32
CORRELATION_WINDOW = 2.0
MAX_EVENTS = 100
MAX_PAIRS = 500
MIN_MATCHES = 20
DEVICE_ADDRESSES = (0xF0, 0xFB, 0xE0)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s: %(message)s")
log = logging.getLogger("GHP-MM08")
try:
    with open("/data/options.json", encoding="utf-8") as f:
        opts = json.load(f)
    MQTT_HOST = opts.get("mqtt_host", MQTT_HOST)
    MQTT_PORT = int(opts.get("mqtt_port", MQTT_PORT))
    MQTT_USER = opts.get("mqtt_user", "")
    MQTT_PASSWORD = opts.get("mqtt_password", "")
    log.info("Настройки MQTT загружены")
except (OSError, ValueError, TypeError) as exc:
    log.warning("Настройки по умолчанию: %s", exc)

rx = bytearray()
pending = deque()
last_data = {}
blocks = {0xFB: {}, 0xE0: {}}
change_counts = defaultdict(int)
events = {0xFB: deque(maxlen=MAX_EVENTS), 0xE0: deque(maxlen=MAX_EVENTS)}
pairs = {}
request_stats = defaultdict(lambda: {"requests": 0, "responses": 0, "exceptions": 0, "timeouts": 0})
stats = defaultdict(int)
device_stats = defaultdict(lambda: {"frames": 0, "bytes": 0})
mqtt_client = None
mqtt_connected = False
mqtt_lock = threading.Lock()
started = time.monotonic()
last_report = started


def crc16(data):
    crc = 0xFFFF
    for b in data:
        crc ^= b
        for _ in range(8):
            crc = ((crc >> 1) ^ 0xA001) if crc & 1 else crc >> 1
    return crc & 0xFFFF


def crc_ok(frame):
    return len(frame) >= 4 and int.from_bytes(frame[-2:], "little") == crc16(frame[:-2])


def publish(func, addr, values):
    with mqtt_lock:
        connected = mqtt_connected
    if not connected or mqtt_client is None:
        return
    topic = f"GHP/{func}/240/{addr}"
    try:
        info = mqtt_client.publish(topic, json.dumps(list(values)), qos=1, retain=True)
        if info.rc != mqtt.MQTT_ERR_SUCCESS:
            stats["mqtt_errors"] += 1
            log.error("MQTT publish %s rc=%s", topic, info.rc)
    except Exception as exc:
        stats["mqtt_errors"] += 1
        log.error("MQTT publish %s: %s", topic, exc)


def on_connect(client, userdata, flags, reason_code, properties):
    global mqtt_connected
    with mqtt_lock:
        mqtt_connected = reason_code == 0
        cached = list(last_data.items())
    if mqtt_connected:
        log.info("MQTT: подключение установлено")
        for (func, addr), values in cached:
            publish(func, addr, values)
    else:
        log.error("MQTT: ошибка подключения %s", reason_code)


def on_disconnect(client, userdata, disconnect_flags, reason_code, properties):
    global mqtt_connected
    with mqtt_lock:
        mqtt_connected = False
    log.warning("MQTT: отключение %s", reason_code)


def setup_mqtt():
    global mqtt_client
    mqtt_client = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
                             client_id="ghp_mm08_dev", protocol=mqtt.MQTTv311)
    mqtt_client.on_connect = on_connect
    mqtt_client.on_disconnect = on_disconnect
    if MQTT_USER:
        mqtt_client.username_pw_set(MQTT_USER, MQTT_PASSWORD)
    mqtt_client.reconnect_delay_set(min_delay=2, max_delay=30)
    mqtt_client.connect_async(MQTT_HOST, MQTT_PORT, 60)
    mqtt_client.loop_start()
    log.info("MQTT connect: %s:%s", MQTT_HOST, MQTT_PORT)


def process_register(func, addr, values):
    key = (func, addr)
    publish(func, addr, values)
    with mqtt_lock:
        previous = last_data.get(key)
        last_data[key] = values
    if previous is None:
        log.info("NEW FUNC=%s ADDR=%s DATA=%s", func, addr, values)
    elif previous != values:
        for i in range(max(len(previous), len(values))):
            old = previous[i] if i < len(previous) else None
            new = values[i] if i < len(values) else None
            if old != new:
                log.info("CHANGED FUNC=%s ADDR=%s REG[%s] %s -> %s", func, addr, i, old, new)


def prune_events(now):
    for queue in events.values():
        while queue and now - queue[0]["time"] > CORRELATION_WINDOW:
            queue.popleft()


def record_change(slave, addr, index, old, new):
    now = time.monotonic()
    reg = (slave, addr, index)
    change_counts[reg] += 1
    event = {"slave": slave, "addr": addr, "index": index, "old": old,
             "new": new, "time": now, "matched": set()}
    prune_events(now)
    other_slave = 0xE0 if slave == 0xFB else 0xFB
    for other in events[other_slave]:
        if old != other["old"] or new != other["new"]:
            continue
        fb, e0 = (event, other) if slave == 0xFB else (other, event)
        key = (fb["addr"], fb["index"], e0["addr"], e0["index"])
        if key in event["matched"] or key in other["matched"]:
            continue
        if key not in pairs and len(pairs) >= MAX_PAIRS:
            continue
        signed_delay = e0["time"] - fb["time"]
        if abs(signed_delay) > CORRELATION_WINDOW:
            continue
        event["matched"].add(key)
        other["matched"].add(key)
        if key not in pairs:
            pairs[key] = {"matches": 0, "delay_sum": 0.0, "fb_first": 0,
                          "e0_first": 0, "same_time": 0, "last": now,
                          "sequence": deque(maxlen=100)}
        p = pairs[key]
        p["matches"] += 1
        p["delay_sum"] += signed_delay
        p["last"] = now
        p["sequence"].append((old, new, signed_delay))
        if signed_delay > 0:
            p["fb_first"] += 1
        elif signed_delay < 0:
            p["e0_first"] += 1
        else:
            p["same_time"] += 1
        if p["matches"] == MIN_MATCHES:
            log.info("CORRELATION CANDIDATE FB=%s/%s E0=%s/%s MATCHES=%s",
                     *key, p["matches"])
    events[slave].append(event)


def analyze_block(slave, addr, values):
    key = (addr, len(values))
    entry = blocks[slave].get(key)
    if entry is None:
        blocks[slave][key] = {"data": values, "frames": 1, "changes": 0}
        log.info("NEW %02X BLOCK ADDR=%s COUNT=%s", slave, addr, len(values))
        return
    entry["frames"] += 1
    old_values = entry["data"]
    if old_values == values:
        return
    entry["changes"] += 1
    entry["data"] = values
    for index, (old, new) in enumerate(zip(old_values, values)):
        if old != new:
            record_change(slave, addr, index, old, new)


def expire_requests():
    now = time.monotonic()
    while pending and now - pending[0]["time"] > REQUEST_TIMEOUT:
        req = pending.popleft()
        request_stats[req["addr"]]["timeouts"] += 1


def add_request(slave, addr, count):
    expire_requests()
    if len(pending) >= MAX_PENDING:
        req = pending.popleft()
        request_stats[req["addr"]]["timeouts"] += 1
        stats["queue_overflows"] += 1
    pending.append({"slave": slave, "addr": addr, "count": count,
                    "time": time.monotonic()})
    request_stats[addr]["requests"] += 1


def handle_response(packet):
    slave = packet[0]
    count = packet[2] // 2
    values = struct.unpack(f">{count}h", packet[3:-2])
    expire_requests()
    index = next((i for i, r in enumerate(pending)
                  if r["slave"] == slave and r["count"] == count), None)
    if index is None:
        stats["unmatched"] += 1
        if stats["unmatched"] <= 5 or stats["unmatched"] % 50 == 0:
            log.warning("UNMATCHED RESPONSE COUNT=%s RAW=%s", count, packet.hex(" "))
        return
    req = pending[index]
    del pending[index]
    request_stats[req["addr"]]["responses"] += 1
    if slave == 0xF0:
        process_register(3, req["addr"], values)


def handle_exception(packet):
    slave = packet[0]
    expire_requests()
    index = next((i for i, r in enumerate(pending) if r["slave"] == slave), None)
    if index is None:
        stats["unmatched_exceptions"] += 1
        return
    req = pending[index]
    del pending[index]
    request_stats[req["addr"]]["exceptions"] += 1


def identify_frame(buf):
    if len(buf) < 2:
        return "wait", 0, None
    if buf[0] not in DEVICE_ADDRESSES:
        return "invalid", 1, None
    func = buf[1]
    if func == 0x83:
        if len(buf) < 5:
            return "wait", 0, None
        return ("valid", 5, "exception03") if crc_ok(buf[:5]) else ("invalid", 1, None)
    if func in (0x03, 0x04):
        if len(buf) < 3:
            return "wait", 0, None
        if len(buf) >= 8 and crc_ok(buf[:8]):
            addr, count = struct.unpack(">HH", buf[2:6])
            if 1 <= count <= 125:
                return "valid", 8, f"request{func:02X}"
        count_bytes = buf[2]
        if not 0 < count_bytes <= 250 or count_bytes % 2:
            return "invalid", 1, None
        size = count_bytes + 5
        if len(buf) < size:
            return "wait", 0, None
        return ("valid", size, f"response{func:02X}") if crc_ok(buf[:size]) else ("invalid", 1, None)
    if func == 0x10:
        if len(buf) < 7:
            return "wait", 0, None
        if len(buf) >= 8 and crc_ok(buf[:8]):
            return "valid", 8, "ack16"
        count_bytes = buf[6]
        if not 0 < count_bytes <= 250 or count_bytes % 2:
            return "invalid", 1, None
        size = count_bytes + 9
        if len(buf) < size:
            return "wait", 0, None
        return ("valid", size, "write16") if crc_ok(buf[:size]) else ("invalid", 1, None)
    return "invalid", 1, None


def decode_buffer(buf):
    while True:
        expire_requests()
        if len(buf) < 2:
            return
        pos = next((i for i, b in enumerate(buf) if b in DEVICE_ADDRESSES), -1)
        if pos < 0:
            stats["discarded_bytes"] += len(buf)
            buf.clear()
            return
        if pos:
            stats["discarded_bytes"] += pos
            del buf[:pos]
        status, size, kind = identify_frame(buf)
        if status == "wait":
            return
        if status == "invalid":
            stats["invalid_frames"] += 1
            stats["discarded_bytes"] += 1
            del buf[0]
            continue
        packet = bytes(buf[:size])
        slave = packet[0]
        stats["valid_frames"] += 1
        device_stats[slave]["frames"] += 1
        device_stats[slave]["bytes"] += size
        if kind == "write16":
            addr = struct.unpack(">H", packet[2:4])[0]
            count = packet[6] // 2
            values = struct.unpack(f">{count}h", packet[7:-2])
            if slave == 0xF0:
                process_register(10, addr, values)
            elif slave in (0xFB, 0xE0):
                analyze_block(slave, addr, values)
        elif kind == "request03" and slave == 0xF0:
            addr, count = struct.unpack(">HH", packet[2:6])
            add_request(slave, addr, count)
        elif kind == "response03" and slave == 0xF0:
            handle_response(packet)
        elif kind == "exception03" and slave == 0xF0:
            handle_exception(packet)
        del buf[:size]


def print_statistics():
    global last_report
    now = time.monotonic()
    if now - last_report < STATS_INTERVAL:
        return
    last_report = now
    expire_requests()
    log.info("=" * 60)
    log.info("GHP-MM08 REGISTER MAP v%s UPTIME=%ds", VERSION, int(now - started))
    log.info("SERIAL RX=%s VALID=%s INVALID=%s DISCARDED=%s OVERFLOWS=%s ERRORS=%s",
             stats["rx_bytes"], stats["valid_frames"], stats["invalid_frames"],
             stats["discarded_bytes"], stats["buffer_overflows"], stats["serial_errors"])
    for slave in DEVICE_ADDRESSES:
        d = device_stats[slave]
        log.info("DEVICE=%02X FRAMES=%s BYTES=%s", slave, d["frames"], d["bytes"])
    for addr, s in sorted(request_stats.items()):
        log.info("FUNC03 ADDR=%s REQUESTS=%s RESPONSES=%s EXCEPTIONS=%s TIMEOUTS=%s",
                 addr, s["requests"], s["responses"], s["exceptions"], s["timeouts"])
    log.info("UNMATCHED_RESPONSES=%s", stats["unmatched"])
    log.info("REGISTER CORRELATION MAP")
    for key, p in sorted(pairs.items(), key=lambda kv: kv[1]["matches"], reverse=True)[:20]:
        fb_addr, fb_index, e0_addr, e0_index = key
        n = p["matches"]
        fb_n = change_counts[(0xFB, fb_addr, fb_index)]
        e0_n = change_counts[(0xE0, e0_addr, e0_index)]
        fb_rate = 100 * n / fb_n if fb_n else 0
        e0_rate = 100 * n / e0_n if e0_n else 0
        avg = p["delay_sum"] / n
        direction = "FB_FIRST" if p["fb_first"] > p["e0_first"] else (
            "E0_FIRST" if p["e0_first"] > p["fb_first"] else "MIXED")
        log.info("FB=%s/%s E0=%s/%s MATCHES=%s FB_CHANGES=%s E0_CHANGES=%s "
                 "FB_RATE=%.1f%% E0_RATE=%.1f%% SIGNED_DELAY=%+.3fs DIRECTION=%s STATUS=%s",
                 fb_addr, fb_index, e0_addr, e0_index, n, fb_n, e0_n,
                 fb_rate, e0_rate, avg, direction,
                 "CANDIDATE" if n >= MIN_MATCHES else "OBSERVING")
    with mqtt_lock:
        connected = mqtt_connected
    log.info("MQTT CONNECTED=%s PUBLISH_ERRORS=%s", connected, stats["mqtt_errors"])
    log.info("=" * 60)


def open_serial():
    while True:
        try:
            ser = serial.Serial(port=SERIAL_PORT, baudrate=BAUDRATE,
                                bytesize=serial.EIGHTBITS, parity=serial.PARITY_NONE,
                                stopbits=serial.STOPBITS_ONE, timeout=0)
            ser.reset_input_buffer()
            log.info("Serial port opened: %s", SERIAL_PORT)
            return ser
        except (serial.SerialException, OSError) as exc:
            log.error("Serial open: %s; retry in 5s", exc)
            time.sleep(5)


def main():
    log.info("GHP-MM08 MQTT Bridge v%s", VERSION)
    setup_mqtt()
    ser = open_serial()
    try:
        while True:
            try:
                waiting = ser.in_waiting
                if waiting:
                    data = ser.read(min(waiting, 4096))
                    stats["rx_bytes"] += len(data)
                    rx.extend(data)
                    decode_buffer(rx)
                    if len(rx) > MAX_BUFFER:
                        stats["buffer_overflows"] += 1
                        rx.clear()
                        pending.clear()
                        log.warning("Serial buffer overflow: reset")
                expire_requests()
                print_statistics()
                time.sleep(READ_DELAY)
            except (serial.SerialException, OSError) as exc:
                stats["serial_errors"] += 1
                log.error("Serial error: %s", exc)
                try:
                    ser.close()
                except Exception:
                    pass
                rx.clear()
                pending.clear()
                ser = open_serial()
            except Exception:
                log.exception("Ошибка основного цикла")
                time.sleep(1)
    finally:
        ser.close()
        if mqtt_client is not None:
            mqtt_client.loop_stop()
            mqtt_client.disconnect()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        log.info("Остановка GHP-MM08")
