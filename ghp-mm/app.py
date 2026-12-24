#!/usr/bin/env python3
"""GHP-MM08 passive serial/MQTT monitor v2.6.2. No serial writes."""
import json
import logging
import struct
import threading
import time
from collections import defaultdict, deque

import serial
import paho.mqtt.client as mqtt

VERSION = "2.6.2"
PORT = "/dev/serial/by-id/usb-FTDI_FT232R_USB_UART_BG009VVA-if00-port0"
BAUD = 9600
MQTT_HOST, MQTT_PORT, MQTT_USER, MQTT_PASSWORD = "core-mosquitto", 1883, "", ""
READ_DELAY = 0.01
REQUEST_TIMEOUT = 10.0
MAX_BUFFER = 8192
MAX_PENDING = 32
REPORT_INTERVAL = 60.0
WINDOW = 2.0
MIN_MATCHES = 20
MIN_MATCH_RATE = 50.0
MAX_PAIRS = 500
MAX_EVENTS = 100
SEQUENCE_LENGTH = 30
DEVICES = (0xF0, 0xFB, 0xE0)
# Only these five FB/E0 pairs get verbose transition diagnostics.
WATCH_PAIRS = ((0, 8, 8000, 5), (0, 7, 8000, 6),
               (0, 11, 8016, 15), (0, 10, 8000, 3), (16, 5, 8000, 0))
# F0 data is reported as a separate, exploratory observation, never as identity.
F0_WATCH = ((10, 300), (10, 316), (10, 332), (10, 1000), (3, 2000))

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s: %(message)s")
log = logging.getLogger("GHP-MM08")
try:
    with open("/data/options.json", encoding="utf-8") as fh:
        opts = json.load(fh)
    MQTT_HOST = opts.get("mqtt_host", MQTT_HOST)
    MQTT_PORT = int(opts.get("mqtt_port", MQTT_PORT))
    MQTT_USER = opts.get("mqtt_user", "")
    MQTT_PASSWORD = opts.get("mqtt_password", "")
    log.info("Настройки MQTT загружены")
except (OSError, ValueError, TypeError) as exc:
    log.warning("Настройки MQTT по умолчанию: %s", exc)

rx = bytearray()
pending = deque()
last_data = {}
blocks = {0xFB: {}, 0xE0: {}}
events = {0xFB: deque(maxlen=MAX_EVENTS), 0xE0: deque(maxlen=MAX_EVENTS)}
change_counts = defaultdict(int)
sequences = defaultdict(lambda: deque(maxlen=SEQUENCE_LENGTH))
pairs = {}
requests = defaultdict(lambda: dict(requests=0, responses=0, exceptions=0, timeouts=0))
stats = defaultdict(int)
dev_stats = defaultdict(lambda: dict(frames=0, bytes=0))
mqtt_client = None
mqtt_connected = False
mqtt_lock = threading.Lock()
started = time.monotonic()
last_report = started
f0_changes = defaultdict(int)
f0_recent = deque(maxlen=30)


def crc16(data):
    crc = 0xFFFF
    for byte in data:
        crc ^= byte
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
        old = last_data.get(key)
        last_data[key] = values
    if old is None:
        log.info("NEW FUNC=%s ADDR=%s DATA=%s", func, addr, values)
    elif old != values:
        for i in range(max(len(old), len(values))):
            before = old[i] if i < len(old) else None
            after = values[i] if i < len(values) else None
            if before != after:
                log.info("CHANGED FUNC=%s ADDR=%s REG[%s] %s -> %s",
                         func, addr, i, before, after)
                if key in F0_WATCH:
                    f0_changes[(func, addr, i)] += 1
                    f0_recent.append((time.monotonic(), func, addr, i, before, after))


def prune_events(now):
    for queue in events.values():
        while queue and now - queue[0]["time"] > WINDOW:
            queue.popleft()


def record_change(slave, addr, index, old, new):
    now = time.monotonic()
    reg = (slave, addr, index)
    change_counts[reg] += 1
    sequences[reg].append((old, new))
    event = dict(slave=slave, addr=addr, index=index, old=old, new=new,
                 time=now, matched=set())
    prune_events(now)
    opposite = 0xE0 if slave == 0xFB else 0xFB
    for other in events[opposite]:
        if old != other["old"] or new != other["new"]:
            continue
        fb, e0 = (event, other) if slave == 0xFB else (other, event)
        key = (fb["addr"], fb["index"], e0["addr"], e0["index"])
        if key in event["matched"] or key in other["matched"]:
            continue
        if key not in pairs and len(pairs) >= MAX_PAIRS:
            continue
        delay = e0["time"] - fb["time"]
        if abs(delay) > WINDOW:
            continue
        event["matched"].add(key)
        other["matched"].add(key)
        if key not in pairs:
            pairs[key] = dict(matches=0, delay_sum=0.0, fb_first=0, e0_first=0,
                              transitions=deque(maxlen=SEQUENCE_LENGTH),
                              matched_events=deque(maxlen=SEQUENCE_LENGTH))
        pair = pairs[key]
        pair["matches"] += 1
        pair["delay_sum"] += delay
        pair["transitions"].append((old, new))
        pair["matched_events"].append((fb["time"], e0["time"], old, new))
        if delay > 0:
            pair["fb_first"] += 1
        elif delay < 0:
            pair["e0_first"] += 1
    events[slave].append(event)


def analyze_block(slave, addr, values):
    key = (addr, len(values))
    entry = blocks[slave].get(key)
    if entry is None:
        blocks[slave][key] = dict(data=values, frames=1, changes=0)
        log.info("NEW %02X BLOCK ADDR=%s COUNT=%s", slave, addr, len(values))
        return
    entry["frames"] += 1
    old = entry["data"]
    if old == values:
        return
    entry["changes"] += 1
    entry["data"] = values
    for i, (before, after) in enumerate(zip(old, values)):
        if before != after:
            record_change(slave, addr, i, before, after)


def expire_requests():
    now = time.monotonic()
    while pending and now - pending[0]["time"] > REQUEST_TIMEOUT:
        req = pending.popleft()
        requests[req["addr"]]["timeouts"] += 1


def add_request(slave, addr, count):
    expire_requests()
    if len(pending) >= MAX_PENDING:
        req = pending.popleft()
        requests[req["addr"]]["timeouts"] += 1
        stats["queue_overflows"] += 1
    pending.append(dict(slave=slave, addr=addr, count=count, time=time.monotonic()))
    requests[addr]["requests"] += 1


def handle_response(packet):
    slave = packet[0]
    count = packet[2] // 2
    values = struct.unpack(f">{count}h", packet[3:-2])
    expire_requests()
    index = next((i for i, req in enumerate(pending)
                  if req["slave"] == slave and req["count"] == count), None)
    if index is None:
        stats["unmatched"] += 1
        if stats["unmatched"] <= 5 or stats["unmatched"] % 50 == 0:
            log.warning("UNMATCHED RESPONSE COUNT=%s RAW=%s", count, packet.hex(" "))
        return
    req = pending[index]
    del pending[index]
    requests[req["addr"]]["responses"] += 1
    if slave == 0xF0:
        process_register(3, req["addr"], values)


def handle_exception(packet):
    slave = packet[0]
    expire_requests()
    index = next((i for i, req in enumerate(pending) if req["slave"] == slave), None)
    if index is None:
        stats["unmatched_exceptions"] += 1
        return
    req = pending[index]
    del pending[index]
    requests[req["addr"]]["exceptions"] += 1


def identify_frame(buf):
    if len(buf) < 2:
        return "wait", 0, None
    if buf[0] not in DEVICES:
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
        byte_count = buf[2]
        if not 0 < byte_count <= 250 or byte_count % 2:
            return "invalid", 1, None
        size = byte_count + 5
        if len(buf) < size:
            return "wait", 0, None
        return ("valid", size, f"response{func:02X}") if crc_ok(buf[:size]) else ("invalid", 1, None)
    if func == 0x10:
        if len(buf) < 7:
            return "wait", 0, None
        if len(buf) >= 8 and crc_ok(buf[:8]):
            return "valid", 8, "ack16"
        byte_count = buf[6]
        if not 0 < byte_count <= 250 or byte_count % 2:
            return "invalid", 1, None
        size = byte_count + 9
        if len(buf) < size:
            return "wait", 0, None
        return ("valid", size, "write16") if crc_ok(buf[:size]) else ("invalid", 1, None)
    return "invalid", 1, None


def decode_buffer(buf):
    while True:
        expire_requests()
        if len(buf) < 2:
            return
        pos = next((i for i, byte in enumerate(buf) if byte in DEVICES), -1)
        if pos < 0:
            stats["discarded"] += len(buf)
            buf.clear()
            return
        if pos:
            stats["discarded"] += pos
            del buf[:pos]
        status, size, kind = identify_frame(buf)
        if status == "wait":
            return
        if status == "invalid":
            stats["invalid"] += 1
            stats["discarded"] += 1
            del buf[0]
            continue
        packet = bytes(buf[:size])
        slave = packet[0]
        stats["valid"] += 1
        dev_stats[slave]["frames"] += 1
        dev_stats[slave]["bytes"] += size
        if kind == "write16":
            addr = struct.unpack(">H", packet[2:4])[0]
            count = packet[6] // 2
            values = struct.unpack(f">{count}h", packet[7:-2])
            if slave == 0xF0:
                process_register(10, addr, values)
            else:
                analyze_block(slave, addr, values)
        elif kind == "request03" and slave == 0xF0:
            addr, count = struct.unpack(">HH", packet[2:6])
            add_request(slave, addr, count)
        elif kind == "response03" and slave == 0xF0:
            handle_response(packet)
        elif kind == "exception03" and slave == 0xF0:
            handle_exception(packet)
        del buf[:size]


def sequence_score(key):
    """Coverage of *all* recent changes, not only preselected matching events.

    Every transition in a register's recent sequence must have a distinct,
    chronologically ordered partner in the other sequence. Matching pairs are
    already selected by value and time in record_change. This score is a
    diagnostic coverage metric, not proof of sensor identity.
    """
    fb_addr, fb_index, e0_addr, e0_index = key
    fb_seq = list(sequences[(0xFB, fb_addr, fb_index)])
    e0_seq = list(sequences[(0xE0, e0_addr, e0_index)])
    if not fb_seq or not e0_seq:
        return 0.0
    # LCS counts transitions in the same order, including unmatched changes.
    # Repeated values are consumed at most once in each sequence.
    prev = [0] * (len(e0_seq) + 1)
    for a in fb_seq:
        curr = [0]
        for j, b in enumerate(e0_seq, 1):
            curr.append(prev[j - 1] + 1 if a == b else max(prev[j], curr[-1]))
        prev = curr
    return 100.0 * prev[-1] / max(len(fb_seq), len(e0_seq))


def print_statistics():
    global last_report
    now = time.monotonic()
    if now - last_report < REPORT_INTERVAL:
        return
    last_report = now
    expire_requests()
    log.info("=" * 60)
    log.info("GHP-MM08 REGISTER MAP v%s UPTIME=%ds", VERSION, int(now - started))
    log.info("SERIAL RX=%s VALID=%s INVALID=%s DISCARDED=%s OVERFLOWS=%s ERRORS=%s",
             stats["rx_bytes"], stats["valid"], stats["invalid"],
             stats["discarded"], stats["overflows"], stats["serial_errors"])
    for slave in DEVICES:
        d = dev_stats[slave]
        log.info("DEVICE=%02X FRAMES=%s BYTES=%s", slave, d["frames"], d["bytes"])
    for addr, s in sorted(requests.items()):
        log.info("FUNC03 ADDR=%s REQUESTS=%s RESPONSES=%s EXCEPTIONS=%s TIMEOUTS=%s",
                 addr, s["requests"], s["responses"], s["exceptions"], s["timeouts"])
    log.info("UNMATCHED_RESPONSES=%s", stats["unmatched"])
    log.info("REGISTER CORRELATION MAP")
    ranked = sorted(pairs.items(), key=lambda item: item[1]["matches"], reverse=True)
    for key, pair in ranked[:20]:
        fb_addr, fb_index, e0_addr, e0_index = key
        n = pair["matches"]
        fb_n = change_counts[(0xFB, fb_addr, fb_index)]
        e0_n = change_counts[(0xE0, e0_addr, e0_index)]
        fb_rate = 100 * n / fb_n if fb_n else 0.0
        e0_rate = 100 * n / e0_n if e0_n else 0.0
        delay = pair["delay_sum"] / n
        direction = ("FB_FIRST" if pair["fb_first"] > pair["e0_first"] else
                     "E0_FIRST" if pair["e0_first"] > pair["fb_first"] else "MIXED")
        status = ("CANDIDATE" if n >= MIN_MATCHES and
                  fb_rate >= MIN_MATCH_RATE and e0_rate >= MIN_MATCH_RATE
                  else "OBSERVING")
        log.info("FB=%s/%s E0=%s/%s MATCHES=%s FB_CHANGES=%s E0_CHANGES=%s "
                 "FB_RATE=%.1f%% E0_RATE=%.1f%% SIGNED_DELAY=%+.3fs "
                 "DIRECTION=%s SEQUENCE_SCORE=%.1f%% STATUS=%s",
                 fb_addr, fb_index, e0_addr, e0_index, n, fb_n, e0_n,
                 fb_rate, e0_rate, delay, direction, sequence_score(key), status)
    log.info("REGISTER PAIR ANALYSIS")
    for key in WATCH_PAIRS:
        pair = pairs.get(key)
        if not pair:
            log.info("FB=%s/%s E0=%s/%s NO_MATCHES", *key)
            continue
        sample = list(pair["matched_events"])[-3:]
        transitions = [f"{old}->{new}@{e0_t-fb_t:+.3f}s"
                       for fb_t, e0_t, old, new in sample]
        log.info("FB=%s/%s E0=%s/%s MATCHES=%s VALUE_TRANSITIONS=%s "
                 "SEQUENCE_COVERAGE=%.1f%%",
                 *key, pair["matches"], ",".join(transitions), sequence_score(key))
    log.info("F0 WATCH (changes observed, no cross-device identity inferred)")
    for (func, addr, index), count in sorted(f0_changes.items()):
        log.info("F0 FUNC=%s ADDR=%s REG=%s CHANGES=%s", func, addr, index, count)
    with mqtt_lock:
        connected = mqtt_connected
    log.info("MQTT CONNECTED=%s PUBLISH_ERRORS=%s", connected, stats["mqtt_errors"])
    log.info("=" * 60)


def open_serial():
    while True:
        try:
            ser = serial.Serial(port=PORT, baudrate=BAUD,
                                bytesize=serial.EIGHTBITS, parity=serial.PARITY_NONE,
                                stopbits=serial.STOPBITS_ONE, timeout=0)
            ser.reset_input_buffer()
            log.info("Serial port opened: %s", PORT)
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
                        stats["overflows"] += 1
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
