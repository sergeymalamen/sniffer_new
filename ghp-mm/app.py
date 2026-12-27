#!/usr/bin/env python3
"""GHP-MM08 passive Modbus/MQTT monitor v3.0.2 INTEGRATED CONTROL. No serial writes."""
import json
import logging
import struct
import threading
import time
from collections import defaultdict, deque

import serial
import paho.mqtt.client as mqtt

VERSION = '3.0.2'
PORT = '/dev/serial/by-id/usb-FTDI_FT232R_USB_UART_BG009VVA-if00-port0'
BAUD = 9600
MQTT_HOST, MQTT_PORT, MQTT_USER, MQTT_PASSWORD = 'core-mosquitto', 1883, '', ''
READ_DELAY, REQUEST_TIMEOUT, MAX_BUFFER, MAX_PENDING = .01, 10., 8192, 32
REPORT_INTERVAL, WINDOW = 60., 2.
CONTROL_TRACE = True
MIN_MATCHES, MIN_MATCH_RATE, MAX_PAIRS, MAX_EVENTS, SEQUENCE_LENGTH = 20, 50., 500, 100, 30
DEVICES = (0xF0, 0xFB, 0xE0)
WATCH_PAIRS = ((0, 8, 8000, 5), (0, 7, 8000, 6), (0, 11, 8016, 15),
               (0, 10, 8000, 3), (16, 5, 8000, 0))
F0_WATCH = ((10, 300), (10, 316), (10, 332), (10, 1000), (3, 2000))
F0_CROSS_REGS = ((10, 316, 4), (10, 332, 4), (10, 316, 8), (10, 316, 7))
CROSS_WINDOW, CROSS_WINDOWS = 2., (.25, .5, 1., 2.)
MAX_CROSS_KEYS, MAX_CROSS_HISTORY, PERIOD_SAMPLES = 100, 300, 100
WATCH_REMOTE = {(0xFB, a, i) for a, i, b, j in WATCH_PAIRS} | \
               {(0xE0, b, j) for a, i, b, j in WATCH_PAIRS}
FOCUS_F0, FOCUS_E0 = (10, 316, 7), (8000, 5)
FOCUS_HISTORY, FOCUS_WINDOWS = 120, (.5, 1., 1.5, 2.)
# Names for the first three are provisional; do not use for safety controls.
DIAG_REGISTERS = {
    (0, 8): ('outlet_temperature', 10),
    (0, 7): ('return_temperature', 10),
    (0, 10): ('ambient_temperature', 10),
    (0, 11): ('unknown_temperature', 10),
    (16, 5): ('unknown_5', 1),
}

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s: %(message)s')
log = logging.getLogger('GHP-MM08')
EXPERIMENTAL_WRITE_ENABLED = False
AUTO_CONTROL_ENABLED = False
try:
    with open('/data/options.json', encoding='utf-8') as fh:
        opts = json.load(fh)
    MQTT_HOST = opts.get('mqtt_host', MQTT_HOST)
    MQTT_PORT = int(opts.get('mqtt_port', MQTT_PORT))
    MQTT_USER = opts.get('mqtt_user', '')
    MQTT_PASSWORD = opts.get('mqtt_password', '')
    EXPERIMENTAL_WRITE_ENABLED = opts.get('experimental_write_enabled', False) is True
    AUTO_CONTROL_ENABLED = opts.get('auto_control_enabled', False) is True
    log.info('Настройки MQTT загружены')
except (OSError, ValueError, TypeError) as exc:
    log.warning('Настройки MQTT по умолчанию: %s', exc)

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
mqtt_client, mqtt_connected = None, False
mqtt_lock = threading.Lock()
started = time.monotonic()
last_report = started
f0_changes = defaultdict(int)
f0_recent = deque(maxlen=100)
cross_events = deque(maxlen=MAX_CROSS_HISTORY)
cross_stats = defaultdict(lambda: dict(matches=0, delay_sum=0., min_delay=None,
                                       max_delay=None, same_direction=0, same_delta=0,
                                       windows=[0] * len(CROSS_WINDOWS)))
frame_last = {}
frame_periods = defaultdict(lambda: deque(maxlen=PERIOD_SAMPLES))
focus_f0, focus_e0 = deque(maxlen=FOCUS_HISTORY), deque(maxlen=FOCUS_HISTORY)
focus_f0_total = focus_e0_total = 0
control_last_change = {}
control_events = deque(maxlen=40)
trace_counts = defaultdict(int)
fb2000_writes = deque(maxlen=30)
control_guard_lock = threading.RLock()
control_armed_until = 0.0
control_job = None
control_fault = False
control_attempts = 0
control_2000_last_response = None
control_last_state_time = None
control_first_state_received = False
POWER_COMMAND_TOPIC = 'GHP/control/power/set'
POWER_STATE_TOPIC = 'GHP/control/power/state'
POWER_STATUS_TOPIC = 'GHP/control/power/status'
POWER_AVAIL_TOPIC = 'GHP/control/power/availability'
CONTROL_STATE_MAX_AGE = 30.0
control_last_command = {}
CONTROL_ARM_TTL = 15.0
CONTROL_QUEUE_TTL = 15.0
CONTROL_VERIFY_TIMEOUT = 120.0
CONTROL_DUP_WINDOW = 30.0



def control_change(func, addr, index, before, after):
    now = time.monotonic()
    key = (func, addr, index)
    prev = control_last_change.get(key)
    control_last_change[key] = now
    delta = now-prev if prev is not None else None
    control_events.append((now, func, addr, index, before, after, delta))
    log.info('CONTROL CHANGED F0=%s/%s[%s] %s -> %s SINCE_PREVIOUS=%s',
             func, addr, index, before, after,
             f'{delta:.3f}s' if delta is not None else 'N/A')


def control_report():
    log.info('CONTROL SETTINGS QUEUE_TTL=%.1fs AUTO=%s WRITE=%s',
             CONTROL_QUEUE_TTL, AUTO_CONTROL_ENABLED, EXPERIMENTAL_WRITE_ENABLED)
    log.info('CONTROL F0/2000 COUNTS REQUESTS=%s RESPONSES=%s EXCEPTIONS=%s TIMEOUTS=%s',
             *(requests[2000][k] for k in ('requests','responses','exceptions','timeouts')))
    log.info('CONTROL REGISTER WATCH (passive)')
    for func, addr in ((10, 1000), (3, 2000)):
        values = last_data.get((func, addr))
        log.info('CONTROL F0 FUNC=%s ADDR=%s VALUES=%s',
                 func, addr, values if values is not None else 'N/A')
    log.info('CONTROL TRACE COUNTS %s', dict(trace_counts))
    for when, func, addr, index, before, after, delta in list(control_events)[-8:]:
        log.info('CONTROL RECENT AGE=%.1fs F0=%s/%s[%s] %s->%s INTERVAL=%s',
                 time.monotonic()-when, func, addr, index, before, after,
                 f'{delta:.3f}s' if delta is not None else 'N/A')



def crc16(data):
    crc = 0xFFFF
    for byte in data:
        crc ^= byte
        for _ in range(8):
            crc = ((crc >> 1) ^ 0xA001) if crc & 1 else crc >> 1
    return crc & 0xFFFF


def crc_ok(frame):
    return len(frame) >= 4 and int.from_bytes(frame[-2:], 'little') == crc16(frame[:-2])


def mqtt_publish(topic, value):
    with mqtt_lock:
        connected = mqtt_connected
    if not connected or mqtt_client is None:
        return
    try:
        info = mqtt_client.publish(topic, json.dumps(value), qos=1, retain=True)
        if info.rc != mqtt.MQTT_ERR_SUCCESS:
            stats['mqtt_errors'] += 1
            log.error('MQTT publish %s rc=%s', topic, info.rc)
    except Exception as exc:
        stats['mqtt_errors'] += 1
        log.error('MQTT publish %s: %s', topic, exc)


def mqtt_publish_text(topic, value):
    """Publish a plain MQTT string for Home Assistant switch and status topics."""
    with mqtt_lock:
        connected = mqtt_connected
    if not connected or mqtt_client is None:
        return
    try:
        info = mqtt_client.publish(topic, value, qos=1, retain=True)
        if info.rc != mqtt.MQTT_ERR_SUCCESS:
            stats['mqtt_errors'] += 1
            log.error('MQTT publish %s rc=%s', topic, info.rc)
    except Exception as exc:
        stats['mqtt_errors'] += 1
        log.error('MQTT publish %s: %s', topic, exc)


def publish(func, addr, values):
    mqtt_publish(f'GHP/{func}/240/{addr}', list(values))


def publish_diagnostic(addr, index, value):
    spec = DIAG_REGISTERS.get((addr, index))
    if spec is None:
        return
    name, divisor = spec
    mqtt_publish(f'GHP/diagnostic/{name}', round(value / divisor, 3))


def republish_diagnostics():
    for (addr, index), (name, divisor) in DIAG_REGISTERS.items():
        candidates = [(key, item) for key, item in blocks[0xFB].items()
                      if key[0] == addr and index < len(item['data'])]
        if candidates:
            entry = max(candidates, key=lambda row: row[1]['frames'])[1]
            publish_diagnostic(addr, index, entry['data'][index])


def on_connect(client, userdata, flags, reason_code, properties):
    global mqtt_connected
    with mqtt_lock:
        mqtt_connected = reason_code == 0
        cached = list(last_data.items())
    if mqtt_connected:
        log.info('MQTT: подключение установлено')
        for topic in ('GHP/control/test', 'GHP/control/arm', 'GHP/set/240/2001', 'GHP/set/240/2004', POWER_COMMAND_TOPIC):
            result = client.subscribe(topic, qos=1)
            log.info('CONTROL SUBSCRIBE TOPIC=%s RESULT=%s', topic, result)
        for (func, addr), values in cached:
            publish(func, addr, values)
        republish_diagnostics()
        # A retained ON/OFF may be from a previous run. Wait for a fresh F0/2000 read.
        mqtt_publish_text(POWER_AVAIL_TOPIC, 'offline')
        mqtt_publish_text(POWER_STATUS_TOPIC, 'WAITING_FOR_STATE')
    else:
        log.error('MQTT: ошибка подключения %s', reason_code)


def on_message(client, userdata, message):
    global control_armed_until, control_job
    topic = message.topic
    if message.retain:
        log.warning('CONTROL REJECT RETAINED TOPIC=%s', topic)
        return
    try:
        payload = message.payload.decode('utf-8').strip()
    except UnicodeDecodeError:
        log.warning('CONTROL REJECT INVALID UTF8 TOPIC=%s', topic)
        return
    now = time.monotonic()
    if topic == POWER_COMMAND_TOPIC:
        if payload not in ('ON', 'OFF'):
            log.warning('POWER REJECT BAD_COMMAND=%s', payload[:40])
            mqtt_publish_text(POWER_STATUS_TOPIC, 'REJECTED_BAD_COMMAND')
            return
        desired = 1 if payload == 'ON' else 0
        with control_guard_lock:
            if not AUTO_CONTROL_ENABLED or not EXPERIMENTAL_WRITE_ENABLED:
                log.warning('POWER REJECT DISABLED AUTO=%s WRITE=%s', AUTO_CONTROL_ENABLED, EXPERIMENTAL_WRITE_ENABLED)
                mqtt_publish_text(POWER_STATUS_TOPIC, 'DISABLED')
                return
            if control_fault or control_job is not None:
                log.warning('POWER REJECT BUSY_OR_FAULT FAULT=%s JOB=%s', control_fault,
                            control_job['state'] if control_job else 'NONE')
                mqtt_publish_text(POWER_STATUS_TOPIC, 'BUSY_OR_FAULT')
                return
            with mqtt_lock:
                data = last_data.get((3, 2000))
            observed = data[1] if data is not None and len(data) > 1 else None
            age = now-control_last_state_time if control_last_state_time is not None else float('inf')
            if observed not in (0, 1) or age > CONTROL_STATE_MAX_AGE:
                log.warning('POWER REJECT STALE_STATE VALUE=%s AGE=%s', observed,
                            f'{age:.1f}s' if age != float('inf') else 'NEVER')
                mqtt_publish_text(POWER_STATUS_TOPIC, 'STALE_STATE')
                return
            if observed == desired:
                log.info('POWER ALREADY SET VALUE=%s', desired)
                mqtt_publish_text(POWER_STATUS_TOPIC, 'ALREADY_SET')
                return
            prev = control_last_command.get(2001)
            if prev and prev[0] == desired and now-prev[1] < CONTROL_DUP_WINDOW:
                log.warning('POWER DUPLICATE IGNORED VALUE=%s', desired)
                mqtt_publish_text(POWER_STATUS_TOPIC, 'DUPLICATE')
                return
            frame = struct.pack('>BBHH', 0xF0, 0x06, 2001, desired)
            frame += crc16(frame).to_bytes(2, 'little')
            control_last_command[2001] = (desired, now)
            control_job = {'addr': 2001, 'index': 1, 'value': desired,
                           'frame': frame, 'created': now, 'state': 'QUEUED',
                           'sent_at': None, 'ready': False}
            log.warning('POWER QUEUED VALUE=%s OBSERVED=%s FRAME=%s', desired, observed, frame.hex(' '))
            mqtt_publish_text(POWER_STATUS_TOPIC, 'QUEUED')
        return
    if topic == 'GHP/control/test':
        log.info('MQTT TEST RECEIVED COMMAND=%s (dry run; NO SERIAL WRITE)', payload[:80])
        return
    if topic == 'GHP/control/arm':
        if AUTO_CONTROL_ENABLED:
            log.warning('LEGACY ARM REJECTED: AUTO_CONTROL_ENABLED')
            return
        with control_guard_lock:
            if control_job is not None:
                log.warning('CONTROL ARM DENIED BUSY STATE=%s', control_job['state'])
            elif control_armed_until > now:
                log.warning('CONTROL ARM DENIED ALREADY ARMED (expires in %.1fs)', control_armed_until - now)
            elif control_fault or not EXPERIMENTAL_WRITE_ENABLED or payload != 'ARM_OFF_ONCE':
                log.warning('EXPERIMENTAL ARM DENIED (disabled, invalid token, or fault)')
            else:
                control_armed_until = now + CONTROL_ARM_TTL
                log.warning('CONTROL ARM ACCEPTED TTL=%.0fs; OFF ONCE ONLY', CONTROL_ARM_TTL)
        return
    targets = {'GHP/set/240/2001': (2001, 1, 0, 1),
               'GHP/set/240/2004': (2004, 4, 8, 55)}
    if topic not in targets:
        return
    addr, index, minimum, maximum = targets[topic]
    if not payload or len(payload) > 5 or not payload.isascii() or not payload.isdecimal():
        log.warning('CONTROL REJECT BAD PAYLOAD TOPIC=%s', topic)
        return
    value = int(payload)
    if not minimum <= value <= maximum:
        log.warning('CONTROL REJECT RANGE ADDR=%s VALUE=%s', addr, value)
        return
    with control_guard_lock:
        if control_fault:
            log.warning('CONTROL BLOCKED FAULT ADDR=%s', addr)
            return
        if control_job is not None:
            log.warning('CONTROL BUSY STATE=%s PENDING=%s REQUESTED=%s',
                        control_job['state'], control_job['value'], value)
            return
        prev = control_last_command.get(addr)
        if prev and prev[0] == value and now - prev[1] < CONTROL_DUP_WINDOW:
            log.info('CONTROL DUPLICATE IGNORED ADDR=%s VALUE=%s', addr, value)
            return
        with mqtt_lock:
            data = last_data.get((3, 2000))
            observed = data[index] if data is not None and len(data) > index else None
        if observed == value:
            log.info('CONTROL ALREADY SET ADDR=%s VALUE=%s', addr, value)
            return
        frame = struct.pack('>BBHH', 0xF0, 0x06, addr, value)
        frame += crc16(frame).to_bytes(2, 'little')
        control_last_command[addr] = (value, now)
        live = (EXPERIMENTAL_WRITE_ENABLED and now < control_armed_until
                and addr == 2001 and value == 0)
        control_armed_until = 0.0
        control_job = {'addr': addr, 'index': index, 'value': value,
                       'frame': frame, 'created': now, 'state': 'QUEUED' if live else 'DRY_RUN',
                       'sent_at': None, 'ready': False}
        log.warning('CONTROL %s ADDR=%s VALUE=%s FRAME=%s CRC_OK=%s OBSERVED=%s',
                    'QUEUED FOR SINGLE WRITE' if live else 'DRY RUN',
                    addr, value, frame.hex(' '), crc_ok(frame), observed)


def control_observe(index, value):
    global control_job
    with control_guard_lock:
        job = control_job
        if job is None or job['index'] != index:
            return
        if value == job['value']:
            log.warning('CONTROL STATE MATCH ADDR=%s VALUE=%s PRIOR_STATE=%s (causality unproven)',
                        job['addr'], value, job['state'])
            mqtt_publish_text(POWER_STATUS_TOPIC, 'CONFIRMED')
            control_job = None
        else:
            log.info('CONTROL STATE DIFFERENT ADDR=%s EXPECTED=%s ACTUAL=%s',
                     job['addr'], job['value'], value)


def control_tick(ser):
    global control_job, control_fault, control_attempts
    now = time.monotonic()
    with control_guard_lock:
        job = control_job
        if job is None:
            return
        state = job['state']
        if state == 'QUEUED' and now - job['created'] > CONTROL_QUEUE_TTL:
            log.warning('CONTROL QUEUE EXPIRED; NO TRANSMISSION')
            mqtt_publish_text(POWER_STATUS_TOPIC, 'QUEUE_EXPIRED')
            control_job = None
            return
        if state == 'DRY_RUN' and now - job['created'] >= CONTROL_VERIFY_TIMEOUT:
            log.info('CONTROL DRY RUN EXPIRED (no transmission)')
            control_job = None
            return
        if state == 'SENT' and now - job['sent_at'] >= CONTROL_VERIFY_TIMEOUT:
            control_fault = True
            log.error('CONTROL VERIFY TIMEOUT; LOCKED UNTIL RESTART; OUTCOME UNKNOWN')
            mqtt_publish_text(POWER_STATUS_TOPIC, 'VERIFY_TIMEOUT')
            control_job = None
            return
        if state != 'QUEUED' or not job['ready'] or control_fault:
            return
        # Exactly one attempt. A preceding response is not collision-free bus arbitration.
        job['state'] = 'ATTEMPTING'
        control_attempts += 1
        frame = job['frame']
    try:
        n = ser.write(frame)
        if n != len(frame):
            raise serial.SerialException('short write %s/%s' % (n, len(frame)))
        with control_guard_lock:
            if control_job is job:
                job['state'] = 'SENT'
                job['sent_at'] = time.monotonic()
        mqtt_publish_text(POWER_STATUS_TOPIC, 'SENT')
        log.warning('CONTROL SERIAL WRITE ATTEMPT=%s BYTES=%s HEX=%s NO_RETRY=True',
                    control_attempts, n, frame.hex(' '))
    except (serial.SerialException, OSError) as exc:
        with control_guard_lock:
            control_fault = True
            control_job = None
        mqtt_publish_text(POWER_STATUS_TOPIC, 'WRITE_FAILED')
        log.error('CONTROL WRITE FAILED: %s; LOCKED UNTIL RESTART', exc)


def on_disconnect(client, userdata, disconnect_flags, reason_code, properties):
    global mqtt_connected
    with mqtt_lock:
        mqtt_connected = False
    log.warning('MQTT: отключение %s', reason_code)


def setup_mqtt():
    global mqtt_client
    mqtt_client = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
                             client_id='ghp_mm08_dev', protocol=mqtt.MQTTv311)
    mqtt_client.will_set(POWER_AVAIL_TOPIC, 'offline', qos=1, retain=True)
    mqtt_client.on_connect = on_connect
    mqtt_client.on_disconnect = on_disconnect
    mqtt_client.on_message = on_message
    if MQTT_USER:
        mqtt_client.username_pw_set(MQTT_USER, MQTT_PASSWORD)
    mqtt_client.reconnect_delay_set(min_delay=2, max_delay=30)
    mqtt_client.connect_async(MQTT_HOST, MQTT_PORT, 60)
    mqtt_client.loop_start()
    log.info('MQTT connect: %s:%s', MQTT_HOST, MQTT_PORT)


def cross_change(device, reg, old, new, now):
    while cross_events and now - cross_events[0]['time'] > CROSS_WINDOW:
        cross_events.popleft()
    item = dict(device=device, reg=reg, old=old, new=new, time=now, used=set())
    for other in cross_events:
        if other['device'] == device:
            continue
        f0 = item if device == 0xF0 else other if other['device'] == 0xF0 else None
        if f0 is None or f0['reg'] not in F0_CROSS_REGS:
            continue
        remote = other if f0 is item else item
        key = (f0['reg'], (remote['device'], *remote['reg']))
        if key not in cross_stats and len(cross_stats) >= MAX_CROSS_KEYS:
            continue
        if key in item['used'] or key in other['used']:
            continue
        delta = remote['time'] - f0['time']
        if abs(delta) > CROSS_WINDOW:
            continue
        item['used'].add(key)
        other['used'].add(key)
        entry = cross_stats[key]
        entry['matches'] += 1
        entry['delay_sum'] += delta
        entry['min_delay'] = delta if entry['min_delay'] is None else min(entry['min_delay'], delta)
        entry['max_delay'] = delta if entry['max_delay'] is None else max(entry['max_delay'], delta)
        fd, rd = f0['new'] - f0['old'], remote['new'] - remote['old']
        if (fd > 0) == (rd > 0):
            entry['same_direction'] += 1
        if fd == rd:
            entry['same_delta'] += 1
        for i, width in enumerate(CROSS_WINDOWS):
            if abs(delta) <= width:
                entry['windows'][i] += 1
    cross_events.append(item)


def process_register(func, addr, values):
    global focus_f0_total, control_last_state_time, control_first_state_received
    key = (func, addr)
    publish(func, addr, values)
    with mqtt_lock:
        old = last_data.get(key)
        last_data[key] = values
    if key == (3, 2000) and len(values) > 1 and values[1] in (0, 1):
        control_last_state_time = time.monotonic()
        first = not control_first_state_received
        control_first_state_received = True
        if first or old is None or len(old) < 2 or old[1] != values[1]:
            mqtt_publish_text(POWER_STATE_TOPIC, 'ON' if values[1] else 'OFF')
        if first:
            mqtt_publish_text(POWER_AVAIL_TOPIC, 'online')
            with control_guard_lock:
                if control_job is None and not control_fault:
                    mqtt_publish_text(POWER_STATUS_TOPIC, 'IDLE')
    if old is None:
        if not CONTROL_TRACE or key in ((10, 1000), (3, 2000)):
            log.info('NEW FUNC=%s ADDR=%s DATA=%s', func, addr, values)
    elif old != values:
        for i in range(max(len(old), len(values))):
            before = old[i] if i < len(old) else None
            after = values[i] if i < len(values) else None
            if before != after:
                if key in ((10, 1000), (3, 2000)):
                    control_change(func, addr, i, before, after)
                    if key == (3, 2000) and i in (1, 4):
                        control_observe(i, after)
                elif not CONTROL_TRACE:
                    log.info('CHANGED FUNC=%s ADDR=%s REG[%s] %s -> %s', func, addr, i, before, after)
                if key in F0_WATCH:
                    now = time.monotonic()
                    f0_changes[(func, addr, i)] += 1
                    f0_recent.append((now, func, addr, i, before, after))
                    if (func, addr, i) in F0_CROSS_REGS and before is not None and after is not None:
                        cross_change(0xF0, (func, addr, i), before, after, now)
                        if (func, addr, i) == FOCUS_F0:
                            focus_f0_total += 1
                            focus_f0.append((now, before, after))


def prune_events(now):
    for queue in events.values():
        while queue and now - queue[0]['time'] > WINDOW:
            queue.popleft()


def record_change(slave, addr, index, old, new):
    global focus_e0_total
    now = time.monotonic()
    reg = (slave, addr, index)
    change_counts[reg] += 1
    sequences[reg].append((old, new))
    event = dict(slave=slave, addr=addr, index=index, old=old, new=new, time=now, matched=set())
    prune_events(now)
    opposite = 0xE0 if slave == 0xFB else 0xFB
    for other in events[opposite]:
        if old != other['old'] or new != other['new']:
            continue
        fb, e0 = (event, other) if slave == 0xFB else (other, event)
        key = (fb['addr'], fb['index'], e0['addr'], e0['index'])
        if key in event['matched'] or key in other['matched']:
            continue
        if key not in pairs and len(pairs) >= MAX_PAIRS:
            continue
        delay = e0['time'] - fb['time']
        if abs(delay) > WINDOW:
            continue
        event['matched'].add(key)
        other['matched'].add(key)
        if key not in pairs:
            pairs[key] = dict(matches=0, delay_sum=0., fb_first=0, e0_first=0,
                              transitions=deque(maxlen=SEQUENCE_LENGTH),
                              matched_events=deque(maxlen=SEQUENCE_LENGTH),
                              min_delay=None, max_delay=None)
        pair = pairs[key]
        pair['matches'] += 1
        pair['delay_sum'] += delay
        pair['min_delay'] = delay if pair['min_delay'] is None else min(pair['min_delay'], delay)
        pair['max_delay'] = delay if pair['max_delay'] is None else max(pair['max_delay'], delay)
        pair['transitions'].append((old, new))
        pair['matched_events'].append((fb['time'], e0['time'], old, new))
        if delay > 0:
            pair['fb_first'] += 1
        elif delay < 0:
            pair['e0_first'] += 1
    events[slave].append(event)
    if reg in WATCH_REMOTE:
        cross_change(slave, (addr, index), old, new, now)
    if slave == 0xE0 and (addr, index) == FOCUS_E0:
        focus_e0_total += 1
        focus_e0.append((now, old, new))


def analyze_block(slave, addr, values):
    key = (addr, len(values))
    entry = blocks[slave].get(key)
    if entry is None:
        blocks[slave][key] = dict(data=values, frames=1, changes=0)
        if not CONTROL_TRACE:
            log.info('NEW %02X BLOCK ADDR=%s COUNT=%s', slave, addr, len(values))
    else:
        entry['frames'] += 1
        old = entry['data']
        if old != values:
            entry['changes'] += 1
            entry['data'] = values
            for i, (before, after) in enumerate(zip(old, values)):
                if before != after:
                    if not CONTROL_TRACE:
                        record_change(slave, addr, i, before, after)
    # Publish current FB values on every frame, not only when a value changes.
    if slave == 0xFB:
        for (watch_addr, index), spec in DIAG_REGISTERS.items():
            if addr == watch_addr and index < len(values):
                publish_diagnostic(addr, index, values[index])


def expire_requests():
    now = time.monotonic()
    while pending and now - pending[0]['time'] > REQUEST_TIMEOUT:
        req = pending.popleft()
        requests[req['addr']]['timeouts'] += 1


def add_request(slave, addr, count):
    expire_requests()
    if len(pending) >= MAX_PENDING:
        req = pending.popleft()
        requests[req['addr']]['timeouts'] += 1
        stats['queue_overflows'] += 1
    pending.append(dict(slave=slave, addr=addr, count=count, time=time.monotonic()))
    requests[addr]['requests'] += 1


def handle_response(packet):
    global control_2000_last_response
    slave = packet[0]
    count = packet[2] // 2
    values = struct.unpack(f'>{count}h', packet[3:-2])
    expire_requests()
    index = next((i for i, req in enumerate(pending)
                  if req['slave'] == slave and req['count'] == count), None)
    if index is None:
        stats['unmatched'] += 1
        if stats['unmatched'] <= 5 or stats['unmatched'] % 50 == 0:
            if not CONTROL_TRACE:
                log.warning('UNMATCHED RESPONSE COUNT=%s RAW=%s', count, packet.hex(' '))
        return
    req = pending[index]
    del pending[index]
    requests[req['addr']]['responses'] += 1
    if slave == 0xF0:
        process_register(3, req['addr'], values)
        if req['addr'] == 2000:
            control_2000_last_response = time.monotonic()
            with control_guard_lock:
                if control_job is not None and control_job['state'] == 'QUEUED':
                    control_job['ready'] = True
                    log.warning('CONTROL QUEUE READY FROM F0/2000 RESPONSE AGE=%.2fs',
                                time.monotonic()-control_job['created'])


def handle_exception(packet):
    slave = packet[0]
    expire_requests()
    index = next((i for i, req in enumerate(pending) if req['slave'] == slave), None)
    if index is None:
        stats['unmatched_exceptions'] += 1
        return
    req = pending[index]
    del pending[index]
    requests[req['addr']]['exceptions'] += 1


def identify_frame(buf):
    if len(buf) < 2:
        return 'wait', 0, None
    if buf[0] not in DEVICES:
        return 'invalid', 1, None
    func = buf[1]
    if func in (0x83, 0x90):
        if len(buf) < 5:
            return 'wait', 0, None
        return ('valid', 5, 'exception03' if func == 0x83 else 'exception16') if crc_ok(buf[:5]) else ('invalid', 1, None)
    if func in (0x03, 0x04):
        if len(buf) < 3:
            return 'wait', 0, None
        if len(buf) >= 8 and crc_ok(buf[:8]):
            addr, count = struct.unpack('>HH', buf[2:6])
            if 1 <= count <= 125:
                return 'valid', 8, f'request{func:02X}'
        byte_count = buf[2]
        if not 0 < byte_count <= 250 or byte_count % 2:
            return 'invalid', 1, None
        size = byte_count + 5
        if len(buf) < size:
            return 'wait', 0, None
        return ('valid', size, f'response{func:02X}') if crc_ok(buf[:size]) else ('invalid', 1, None)
    if func == 0x06:
        if len(buf) < 8:
            return 'wait', 0, None
        return ('valid', 8, 'write06') if crc_ok(buf[:8]) else ('invalid', 1, None)
    if func == 0x10:
        if len(buf) < 7:
            return 'wait', 0, None
        if len(buf) >= 8 and crc_ok(buf[:8]):
            return 'valid', 8, 'ack16'
        byte_count = buf[6]
        if not 0 < byte_count <= 250 or byte_count % 2:
            return 'invalid', 1, None
        size = byte_count + 9
        if len(buf) < size:
            return 'wait', 0, None
        return ('valid', size, 'write16') if crc_ok(buf[:size]) else ('invalid', 1, None)
    return 'invalid', 1, None


def decode_buffer(buf):
    while True:
        expire_requests()
        if len(buf) < 2:
            return
        pos = next((i for i, byte in enumerate(buf) if byte in DEVICES), -1)
        if pos < 0:
            stats['discarded'] += len(buf)
            buf.clear()
            return
        if pos:
            stats['discarded'] += pos
            del buf[:pos]
        status, size, kind = identify_frame(buf)
        if status == 'wait':
            return
        if status == 'invalid':
            stats['invalid'] += 1
            stats['discarded'] += 1
            del buf[0]
            continue
        packet = bytes(buf[:size])
        slave = packet[0]
        stats['valid'] += 1
        dev_stats[slave]['frames'] += 1
        dev_stats[slave]['bytes'] += size
        now = time.monotonic()
        frame_key = (slave, kind)
        if frame_key in frame_last:
            frame_periods[frame_key].append(now - frame_last[frame_key])
        frame_last[frame_key] = now
        if kind == 'write06':
            addr, value = struct.unpack('>HH', packet[2:6])
            trace_counts['write06'] += 1
            log.info('CONTROL TRACE FUNC06 DEVICE=%02X ADDR=%s VALUE=%s (direction unknown)',
                     slave, addr, value)
        if kind == 'write16':
            addr = struct.unpack('>H', packet[2:4])[0]
            count = packet[6] // 2
            values = struct.unpack(f'>{count}h', packet[7:-2])
            trace_counts['write16'] += 1
            if slave == 0xF0 and addr == 1000:
                log.info('CONTROL TRACE WRITE16 F0 ADDR=1000 VALUES=%s', values)
            elif slave == 0xFB and addr == 2000:
                log.info('CONTROL TRACE WRITE16 DEVICE=FB ADDR=2000 COUNT=%s VALUES=%s', count, values)
                fb2000_writes.append((now, count, values))
                log.info('FB2000 RAW WRITE16 CRC_OK=%s HEX=%s', crc_ok(packet), packet.hex(' '))
            else:
                log.info('CONTROL TRACE WRITE16 DEVICE=%02X ADDR=%s COUNT=%s',
                         slave, addr, count)
            if slave == 0xF0:
                process_register(10, addr, values)
            else:
                analyze_block(slave, addr, values)
        elif kind == 'ack16':
            ack_addr, ack_count = struct.unpack('>HH', packet[2:6])
            trace_counts['ack16'] += 1
            if slave == 0xF0 and ack_addr in (1000, 2000):
                log.info('CONTROL TRACE ACK16 F0 ADDR=%s COUNT=%s', ack_addr, ack_count)
            elif slave == 0xFB and ack_addr == 2000:
                log.info('FB2000 RAW ACK16 CRC_OK=%s HEX=%s', crc_ok(packet), packet.hex(' '))
        elif kind == 'exception16' and slave == 0xFB:
            log.warning('FB RAW EXCEPTION16 CODE=%s HEX=%s', packet[2], packet.hex(' '))
        elif kind == 'request03' and slave == 0xF0:
            addr, count = struct.unpack('>HH', packet[2:6])
            add_request(slave, addr, count)
            if addr == 2000:
                trace_counts['read2000'] += 1
        elif kind == 'response03' and slave == 0xF0:
            handle_response(packet)
        elif kind == 'exception03' and slave == 0xF0:
            handle_exception(packet)
        del buf[:size]


def sequence_score(key):
    a, i, b, j = key
    fb_seq = list(sequences[(0xFB, a, i)])
    e0_seq = list(sequences[(0xE0, b, j)])
    if not fb_seq or not e0_seq:
        return 0.
    prev = [0] * (len(e0_seq) + 1)
    for x in fb_seq:
        curr = [0]
        for j, y in enumerate(e0_seq, 1):
            curr.append(prev[j-1]+1 if x == y else max(prev[j], curr[-1]))
        prev = curr
    return 100. * prev[-1] / max(len(fb_seq), len(e0_seq))


def current_value(slave, addr, index):
    candidates = [(key, entry) for key, entry in blocks[slave].items()
                  if key[0] == addr and index < len(entry['data'])]
    if not candidates:
        return 'N/A'
    return str(max(candidates, key=lambda row: row[1]['frames'])[1]['data'][index])


def focus_analysis():
    f0, e0 = list(focus_f0), list(focus_e0)
    f0_values = last_data.get((FOCUS_F0[0], FOCUS_F0[1]))
    f0_value = f0_values[FOCUS_F0[2]] if f0_values and len(f0_values) > FOCUS_F0[2] else 'N/A'
    e0_value = current_value(0xE0, *FOCUS_E0)
    log.info('FOCUSED F0/E0 ANALYSIS F0=10/316/7 VALUE=%s E0=8000/5 VALUE=%s '
             'F0_CHANGES=%s E0_CHANGES=%s HISTORY=%s/%s',
             f0_value, e0_value, focus_f0_total, focus_e0_total, len(f0), len(e0))
    for width in FOCUS_WINDOWS:
        used, matches = set(), []
        for t, old, new in f0:
            candidates = [(abs(te-t), idx, te, oe, ne) for idx, (te, oe, ne) in enumerate(e0)
                          if idx not in used and abs(te-t) <= width]
            if not candidates:
                continue
            _, idx, te, oe, ne = min(candidates)
            used.add(idx)
            matches.append((te-t, old, new, oe, ne))
        n = len(matches)
        direction = sum((new > old) == (ne > oe) for _, old, new, oe, ne in matches)
        same_delta = sum(new-old == ne-oe for _, old, new, oe, ne in matches)
        log.info('FOCUS WINDOW=%.2fs MATCHES=%s F0_COVERAGE=%.1f%% E0_COVERAGE=%.1f%% '
                 'SAME_DIRECTION=%.1f%% SAME_DELTA=%.1f%% AVG_DELAY=%s',
                 width, n, 100*n/len(f0) if f0 else 0., 100*n/len(e0) if e0 else 0.,
                 100*direction/n if n else 0., 100*same_delta/n if n else 0.,
                 f'{sum(x[0] for x in matches)/n:+.3f}s' if n else 'N/A')
        if width == 2. and matches:
            examples = ','.join(f'F0:{old}->{new}/E0:{oe}->{ne}@{delay:+.3f}s'
                                for delay, old, new, oe, ne in matches[-3:])
            log.info('FOCUS TRANSITIONS %s', examples)
    if isinstance(f0_value, int) and e0_value != 'N/A':
        log.info('FOCUS CURRENT OFFSET E0_MINUS_F0=%s', int(e0_value)-f0_value)


def print_known_sensor_values():
    sensors = (
        ('Ambient temperature', 10, 300, 2, 1, 'C'),
        ('Outlet temperature', 10, 300, 3, 1, 'C'),
        ('Return temperature', 10, 316, 13, 1, 'C'),
        ('Water inlet pressure', 10, 332, 3, 10, 'bar'),
        ('Water outlet pressure', 10, 332, 4, 10, 'bar'),
        ('Water flow', 10, 332, 5, 10, 'm3/h'),
    )
    log.info('KNOWN SENSOR VALUES (unverified labels from previous YAML)')
    with mqtt_lock:
        snapshot = dict(last_data)
    for name, func, addr, index, divisor, unit in sensors:
        values = snapshot.get((func, addr))
        if values is None or index >= len(values):
            log.info('SENSOR=%s F0=%s/%s[%s] RAW=N/A VALUE=N/A', name, func, addr, index)
            continue
        raw = values[index]
        log.info('SENSOR=%s F0=%s/%s[%s] RAW=%s VALUE=%.1f %s',
                 name, func, addr, index, raw, raw/divisor, unit)


def print_statistics():
    global last_report
    now = time.monotonic()
    if now - last_report < REPORT_INTERVAL:
        return
    last_report = now
    expire_requests()
    if CONTROL_TRACE:
        control_report()
        return
    log.info('=' * 60)
    log.info('GHP-MM08 REGISTER MAP v%s UPTIME=%ds', VERSION, int(now-started))
    log.info('SERIAL RX=%s VALID=%s INVALID=%s DISCARDED=%s OVERFLOWS=%s ERRORS=%s',
             stats['rx_bytes'], stats['valid'], stats['invalid'], stats['discarded'],
             stats['overflows'], stats['serial_errors'])
    for slave in DEVICES:
        d = dev_stats[slave]
        log.info('DEVICE=%02X FRAMES=%s BYTES=%s', slave, d['frames'], d['bytes'])
    for addr, s in sorted(requests.items()):
        log.info('FUNC03 ADDR=%s REQUESTS=%s RESPONSES=%s EXCEPTIONS=%s TIMEOUTS=%s',
                 addr, s['requests'], s['responses'], s['exceptions'], s['timeouts'])
    log.info('UNMATCHED_RESPONSES=%s', stats['unmatched'])
    log.info('FRAME PERIODICITY (last %s intervals per device/function)', PERIOD_SAMPLES)
    for (slave, kind), periods in sorted(frame_periods.items()):
        if periods:
            log.info('DEVICE=%02X KIND=%s PERIOD_N=%s MIN=%.3fs AVG=%.3fs MAX=%.3fs',
                     slave, kind, len(periods), min(periods), sum(periods)/len(periods), max(periods))
    log.info('REGISTER CORRELATION MAP')
    for key, pair in sorted(pairs.items(), key=lambda item: item[1]['matches'], reverse=True)[:20]:
        a, i, b, j = key
        n = pair['matches']
        fb_n, e0_n = change_counts[(0xFB, a, i)], change_counts[(0xE0, b, j)]
        fb_rate = 100*n/fb_n if fb_n else 0.
        e0_rate = 100*n/e0_n if e0_n else 0.
        direction = ('FB_FIRST' if pair['fb_first'] > pair['e0_first'] else
                     'E0_FIRST' if pair['e0_first'] > pair['fb_first'] else 'MIXED')
        status = 'CANDIDATE' if n >= MIN_MATCHES and min(fb_rate, e0_rate) >= MIN_MATCH_RATE else 'OBSERVING'
        log.info('FB=%s/%s E0=%s/%s MATCHES=%s FB_CHANGES=%s E0_CHANGES=%s '
                 'FB_RATE=%.1f%% E0_RATE=%.1f%% SIGNED_DELAY=%+.3fs '
                 'DIRECTION=%s SEQUENCE_SCORE=%.1f%% STATUS=%s',
                 a, i, b, j, n, fb_n, e0_n, fb_rate, e0_rate,
                 pair['delay_sum']/n, direction, sequence_score(key), status)
    log.info('REGISTER PAIR ANALYSIS')
    for key in WATCH_PAIRS:
        a, i, b, j = key
        pair = pairs.get(key)
        fb_n, e0_n = change_counts[(0xFB, a, i)], change_counts[(0xE0, b, j)]
        n = pair['matches'] if pair else 0
        log.info('FB=%s/%s VALUE=%s E0=%s/%s VALUE=%s MATCHES=%s '
                 'FB_ONLY=%s E0_ONLY=%s DELAY_MIN=%s DELAY_AVG=%s DELAY_MAX=%s',
                 a, i, current_value(0xFB, a, i), b, j, current_value(0xE0, b, j),
                 n, max(0, fb_n-n), max(0, e0_n-n),
                 f"{pair['min_delay']:+.3f}s" if pair else 'N/A',
                 f"{pair['delay_sum']/n:+.3f}s" if pair else 'N/A',
                 f"{pair['max_delay']:+.3f}s" if pair else 'N/A')
        if pair:
            sample = list(pair['matched_events'])[-3:]
            transitions = [f'{old}->{new}@{e0_t-fb_t:+.3f}s'
                           for fb_t, e0_t, old, new in sample]
            log.info('FB=%s/%s E0=%s/%s VALUE_TRANSITIONS=%s SEQUENCE_COVERAGE=%.1f%%',
                     a, i, b, j, ','.join(transitions), sequence_score(key))
    log.info('F0 WATCH (changes observed, no cross-device identity inferred)')
    for (func, addr, index), count in sorted(f0_changes.items()):
        log.info('F0 FUNC=%s ADDR=%s REG=%s CHANGES=%s', func, addr, index, count)
    log.info('F0 CROSS TIMING (exploratory, not register identities)')
    for key, entry in sorted(cross_stats.items(), key=lambda row: row[1]['matches'], reverse=True)[:12]:
        f0, remote = key
        n = entry['matches']
        windows = '/'.join(str(x) for x in entry['windows'])
        log.info('F0=%s/%s/%s OTHER=%02X/%s/%s TIME_NEAR=%s '
                 'WINDOW_COUNTS_025_050_100_200=%s SAME_DIRECTION=%.1f%% SAME_DELTA=%.1f%% '
                 'DELAY_MIN=%+.3fs DELAY_AVG=%+.3fs DELAY_MAX=%+.3fs',
                 *f0, remote[0], remote[1], remote[2], n, windows,
                 100*entry['same_direction']/n, 100*entry['same_delta']/n,
                 entry['min_delay'], entry['delay_sum']/n, entry['max_delay'])
    focus_analysis()
    print_known_sensor_values()
    with mqtt_lock:
        connected = mqtt_connected
    log.info('MQTT CONNECTED=%s PUBLISH_ERRORS=%s', connected, stats['mqtt_errors'])
    log.info('=' * 60)


def open_serial():
    while True:
        try:
            ser = serial.Serial(port=PORT, baudrate=BAUD, bytesize=serial.EIGHTBITS,
                                parity=serial.PARITY_NONE, stopbits=serial.STOPBITS_ONE, timeout=0)
            ser.reset_input_buffer()
            log.info('Serial port opened: %s', PORT)
            return ser
        except (serial.SerialException, OSError) as exc:
            log.error('Serial open: %s; retry in 5s', exc)
            time.sleep(5)


def main():
    global control_fault
    log.info('GHP-MM08 MQTT Bridge v%s', VERSION)
    log.info('CONTROL_QUEUE_TTL=%.1fs AUTO_CONTROL_ENABLED=%s', CONTROL_QUEUE_TTL, AUTO_CONTROL_ENABLED)
    log.warning('EXPERIMENTAL WRITE ENABLED=%s; AUTO_CONTROL=%s; shared RS485 collision risk', EXPERIMENTAL_WRITE_ENABLED, AUTO_CONTROL_ENABLED)
    setup_mqtt()
    ser = open_serial()
    try:
        while True:
            try:
                waiting = ser.in_waiting
                if waiting:
                    data = ser.read(min(waiting, 4096))
                    stats['rx_bytes'] += len(data)
                    rx.extend(data)
                    decode_buffer(rx)
                    control_tick(ser)
                    if len(rx) > MAX_BUFFER:
                        stats['overflows'] += 1
                        rx.clear()
                        pending.clear()
                        log.warning('Serial buffer overflow: reset')
                expire_requests()
                control_tick(ser)
                print_statistics()
                time.sleep(READ_DELAY)
            except (serial.SerialException, OSError) as exc:
                stats['serial_errors'] += 1
                with control_guard_lock:
                    control_fault = True
                log.error('Serial error: %s; CONTROL LOCKED', exc)
                try:
                    ser.close()
                except Exception:
                    pass
                rx.clear()
                pending.clear()
                ser = open_serial()
            except Exception:
                log.exception('Ошибка основного цикла')
                time.sleep(1)
    finally:
        ser.close()
        if mqtt_client is not None:
            mqtt_client.loop_stop()
            mqtt_client.disconnect()


if __name__ == '__main__':
    try:
        main()
    except KeyboardInterrupt:
        log.info('Остановка GHP-MM08')
