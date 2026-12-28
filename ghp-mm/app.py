#!/usr/bin/env python3
"""GHP-MM08 v4.0.4 Raw Capture: RS485 listener and confirmed MQTT control.

Only one adapter process may access the shared serial bus. A single serial
write is attempted per accepted command; no automatic retries are made.
"""
import json
import logging
import struct
import threading
import time
from collections import defaultdict, deque

import serial
import paho.mqtt.client as mqtt

VERSION = '4.0.4'
PORT = '/dev/serial/by-id/usb-FTDI_FT232R_USB_UART_BG009VVA-if00-port0'
BAUD = 9600
MQTT_HOST, MQTT_PORT, MQTT_USER, MQTT_PASSWORD = 'core-mosquitto', 1883, '', ''
READ_DELAY = 0.01
REQUEST_TIMEOUT = 10.0
MAX_BUFFER = 8192
MAX_PENDING = 32
CONTROL_QUEUE_TTL = 15.0
CONTROL_VERIFY_TIMEOUT = 120.0
CONTROL_DUP_WINDOW = 30.0
CONTROL_STATE_MAX_AGE = 30.0
DEVICES = (0xF0, 0xFB, 0xE0)
POWER_COMMAND_TOPIC = 'GHP/control/power/set'
POWER_STATE_TOPIC = 'GHP/control/power/state'
POWER_STATUS_TOPIC = 'GHP/control/power/status'
POWER_AVAIL_TOPIC = 'GHP/control/power/availability'
TEMP_STATUS_TOPIC = 'GHP/control/heating_target/status'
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
    log.warning('Настройки по умолчанию: %s', exc)

rx = bytearray()
pending = deque()
last_data = {}
blocks = {0xFB: {}, 0xE0: {}}
requests = defaultdict(lambda: dict(requests=0, responses=0, exceptions=0, timeouts=0))
stats = defaultdict(int)
mqtt_client, mqtt_connected = None, False
mqtt_lock = threading.Lock()
control_guard_lock = threading.RLock()
control_job = None
control_fault = False
control_attempts = 0
control_last_state_time = None
control_first_state_received = False
control_last_command = {}
# Passive diagnostic ring buffer: no new Modbus traffic.
from collections import deque as _deque
frame_history = _deque(maxlen=16)
# Rolling raw read() chunks. These are actual bytes as delivered by the adapter,
# not reconstructed Modbus frames. Bound memory and diagnostic output.
raw_history = _deque(maxlen=256)
raw_capture_events = 0
raw_capture_last = 0.0
RAW_CAPTURE_SECONDS = 2.0
RAW_CAPTURE_MAX_BYTES = 1024
RAW_CAPTURE_MIN_GAP = 10.0

def record_raw_chunk(data):
    if not data:
        return
    now = time.monotonic()
    raw_history.append((now, bytes(data)))
    while raw_history and now - raw_history[0][0] > RAW_CAPTURE_SECONDS:
        raw_history.popleft()

def report_raw_capture(reason):
    global raw_capture_events, raw_capture_last
    now = time.monotonic()
    raw_capture_events += 1
    if now - raw_capture_last < RAW_CAPTURE_MIN_GAP:
        return
    raw_capture_last = now
    chunks = [(t, data) for t, data in raw_history if now-t <= RAW_CAPTURE_SECONDS]
    selected = []
    remaining = RAW_CAPTURE_MAX_BYTES
    for t, data in reversed(chunks):
        if remaining <= 0:
            break
        part = data[-remaining:]
        selected.append((t, part))
        remaining -= len(part)
    selected.reverse()
    log.warning('DIAG RAW CAPTURE REASON=%s EVENT=%s CHUNKS=%s BYTES=%s WINDOW=%.1fs',
                reason, raw_capture_events, len(selected), sum(len(x) for _, x in selected), RAW_CAPTURE_SECONDS)
    for t, data in selected:
        log.warning('DIAG RAW CHUNK AGE=%.3fs LENGTH=%s HEX=%s', now-t, len(data), data.hex(' '))

diag_last_f0_request = None
diag_last_f0_response = None
diag_f0_requests = 0
diag_f0_responses = 0
diag_last_summary = 0.0

def diag_frame(kind, packet):
    now = time.monotonic()
    frame_history.append((now, kind, bytes(packet)))

def diag_context():
    now = time.monotonic()
    return ' | '.join(f'{now-t:.3f}s ago {kind} {packet.hex(" ")}'
                      for t, kind, packet in list(frame_history)[-8:])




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
    with mqtt_lock:
        connected = mqtt_connected
    if not connected or mqtt_client is None:
        return
    try:
        info = mqtt_client.publish(topic, str(value), qos=1, retain=True)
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
    if not mqtt_connected:
        log.error('MQTT connect failed: %s', reason_code)
        return
    log.info('MQTT: подключение установлено')
    for topic in (POWER_COMMAND_TOPIC, 'GHP/set/240/2004'):
        client.subscribe(topic, qos=1)
    for (func, addr), values in cached:
        publish(func, addr, values)
    republish_diagnostics()
    mqtt_publish_text(POWER_AVAIL_TOPIC, 'offline')
    mqtt_publish_text(POWER_STATUS_TOPIC, 'WAITING_FOR_STATE')
    mqtt_publish_text(TEMP_STATUS_TOPIC, 'IDLE')


def on_message(client, userdata, message):
    global control_job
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
    if topic not in (POWER_COMMAND_TOPIC, 'GHP/set/240/2004'):
        return
    if topic == POWER_COMMAND_TOPIC:
        if payload not in ('ON', 'OFF'):
            log.warning('POWER REJECT BAD_COMMAND=%s', payload[:40])
            mqtt_publish_text(POWER_STATUS_TOPIC, 'REJECTED_BAD_COMMAND')
            return
        addr, index, desired = 2001, 1, int(payload == 'ON')
        kind, status_topic = 'POWER', POWER_STATUS_TOPIC
    else:
        if not payload or len(payload) > 3 or not payload.isascii() or not payload.isdecimal():
            log.warning('HEATING TARGET REJECT BAD_PAYLOAD=%s', payload[:40])
            mqtt_publish_text(TEMP_STATUS_TOPIC, 'REJECTED_BAD_COMMAND')
            return
        addr, index, desired = 2004, 4, int(payload)
        kind, status_topic = 'HEATING_TARGET', TEMP_STATUS_TOPIC
        if not 8 <= desired <= 55:
            log.warning('HEATING TARGET REJECT RANGE VALUE=%s', desired)
            mqtt_publish_text(status_topic, 'REJECTED_RANGE')
            return
    with control_guard_lock:
        if not AUTO_CONTROL_ENABLED or not EXPERIMENTAL_WRITE_ENABLED:
            log.warning('%s REJECT DISABLED AUTO=%s WRITE=%s', kind, AUTO_CONTROL_ENABLED, EXPERIMENTAL_WRITE_ENABLED)
            mqtt_publish_text(status_topic, 'DISABLED')
            return
        if control_fault or control_job is not None:
            log.warning('%s REJECT BUSY_OR_FAULT FAULT=%s JOB=%s', kind, control_fault,
                        control_job['state'] if control_job else 'NONE')
            mqtt_publish_text(status_topic, 'BUSY_OR_FAULT')
            return
        with mqtt_lock:
            data = last_data.get((3, 2000))
        observed = data[index] if data is not None and len(data) > index else None
        age = now - control_last_state_time if control_last_state_time is not None else None
        if observed is None or age is None or age > CONTROL_STATE_MAX_AGE:
            log.warning('%s REJECT STALE_STATE OBSERVED=%s AGE=%s', kind, observed,
                        f'{age:.1f}s' if age is not None else 'NEVER')
            mqtt_publish_text(status_topic, 'STALE_STATE')
            return
        if observed == desired:
            log.info('%s ALREADY SET VALUE=%s', kind, desired)
            mqtt_publish_text(status_topic, 'ALREADY_SET')
            return
        prev = control_last_command.get(addr)
        if prev and prev[0] == desired and now - prev[1] < CONTROL_DUP_WINDOW:
            log.warning('%s DUPLICATE IGNORED VALUE=%s', kind, desired)
            mqtt_publish_text(status_topic, 'DUPLICATE')
            return
        frame = struct.pack('>BBHH', 0xF0, 0x06, addr, desired)
        frame += crc16(frame).to_bytes(2, 'little')
        control_last_command[addr] = (desired, now)
        control_job = {'addr': addr, 'index': index, 'value': desired,
                       'frame': frame, 'created': now, 'state': 'QUEUED',
                       'sent_at': None, 'ready': False, 'kind': kind,
                       'status_topic': status_topic}
        log.warning('DIAG CONTROL QUEUED ADDR=%s EXPECTED=%s OBSERVED=%s AGE=%.2fs', addr, desired, observed, age)
        log.warning('%s QUEUED ADDR=%s VALUE=%s OBSERVED=%s FRAME=%s',
                    kind, addr, desired, observed, frame.hex(' '))
        mqtt_publish_text(status_topic, 'QUEUED')

def control_observe(index, value):
    global control_job
    with control_guard_lock:
        job = control_job
        if job is None or job['index'] != index:
            return
        if value == job['value']:
            log.warning('DIAG CONTROL CONFIRMED ADDR=%s EXPECTED=%s SENT_AGE=%s',
                        job['addr'], value,
                        f"{time.monotonic()-job['sent_at']:.2f}s" if job['sent_at'] is not None else 'NOT_SENT')
            log.warning('CONTROL STATE MATCH ADDR=%s VALUE=%s PRIOR_STATE=%s (causality unproven)',
                        job['addr'], value, job['state'])
            mqtt_publish_text(job['status_topic'], 'CONFIRMED')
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
            mqtt_publish_text(job['status_topic'], 'QUEUE_EXPIRED')
            control_job = None
            return
        if state == 'DRY_RUN' and now - job['created'] >= CONTROL_VERIFY_TIMEOUT:
            log.info('CONTROL DRY RUN EXPIRED (no transmission)')
            control_job = None
            return
        if state == 'SENT' and now - job['sent_at'] >= CONTROL_VERIFY_TIMEOUT:
            control_fault = True
            with mqtt_lock:
                snapshot = last_data.get((3, 2000))
            observed = snapshot[job['index']] if snapshot and len(snapshot) > job['index'] else None
            state_age = now-control_last_state_time if control_last_state_time is not None else None
            log.error('DIAG CONTROL TIMEOUT ADDR=%s EXPECTED=%s OBSERVED=%s STATE_AGE=%s '
                      'F0_REQUESTS=%s F0_RESPONSES=%s UNMATCHED=%s',
                      job['addr'], job['value'], observed,
                      f'{state_age:.2f}s' if state_age is not None else 'NEVER',
                      diag_f0_requests, diag_f0_responses, stats['unmatched'])
            log.error('CONTROL VERIFY TIMEOUT; LOCKED UNTIL RESTART; OUTCOME UNKNOWN')
            mqtt_publish_text(job['status_topic'], 'VERIFY_TIMEOUT')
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
        mqtt_publish_text(job['status_topic'], 'SENT')
        log.warning('DIAG CONTROL SENT ADDR=%s EXPECTED=%s QUEUE_AGE=%.2fs', job['addr'], job['value'], job['sent_at']-job['created'])
        log.warning('CONTROL SERIAL WRITE ATTEMPT=%s BYTES=%s HEX=%s NO_RETRY=True',
                    control_attempts, n, frame.hex(' '))
    except (serial.SerialException, OSError) as exc:
        with control_guard_lock:
            control_fault = True
            control_job = None
        mqtt_publish_text(job['status_topic'], 'WRITE_FAILED')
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

def diag_f0_summary():
    global diag_last_summary
    now = time.monotonic()
    if now - diag_last_summary < 60:
        return
    diag_last_summary = now
    log.info('DIAG F0/2000 SUMMARY REQUESTS=%s RESPONSES=%s UNMATCHED=%s INVALID_FRAMES=%s '
             'PENDING=%s LAST_REQUEST_AGE=%s LAST_RESPONSE_AGE=%s',
             diag_f0_requests, diag_f0_responses, stats['unmatched'], stats['invalid'], len(pending),
             f'{now-diag_last_f0_request:.2f}s' if diag_last_f0_request is not None else 'NEVER',
             f'{now-diag_last_f0_response:.2f}s' if diag_last_f0_response is not None else 'NEVER')

def expire_requests():
    now = time.monotonic()
    while pending and now - pending[0]['time'] > REQUEST_TIMEOUT:
        req = pending.popleft()
        requests[req['addr']]['timeouts'] += 1
        if req['slave'] == 0xF0 and req['addr'] == 2000:
            log.warning('DIAG F0/2000 REQUEST TIMEOUT AGE=%.2fs', now-req['time'])

def add_request(slave, addr, count):
    expire_requests()
    if len(pending) >= MAX_PENDING:
        req = pending.popleft()
        requests[req['addr']]['timeouts'] += 1
        stats['queue_overflows'] += 1
    pending.append(dict(slave=slave, addr=addr, count=count, time=time.monotonic()))
    requests[addr]['requests'] += 1
    if slave == 0xF0 and addr == 2000:
        global diag_last_f0_request, diag_f0_requests
        now = time.monotonic()
        interval = now-diag_last_f0_request if diag_last_f0_request is not None else None
        diag_last_f0_request = now
        diag_f0_requests += 1
        if diag_f0_requests <= 3 or diag_f0_requests % 50 == 0:
            log.info('DIAG F0/2000 REQUEST COUNT=%s REGISTERS=%s INTERVAL=%s',
                     diag_f0_requests, count, f'{interval:.2f}s' if interval is not None else 'FIRST')

def handle_response(packet):
    slave = packet[0]
    count = packet[2] // 2
    values = struct.unpack(f'>{count}h', packet[3:-2])
    expire_requests()
    index = next((i for i, req in enumerate(pending)
                  if req['slave'] == slave and req['count'] == count), None)
    if index is None:
        stats['unmatched'] += 1
        if stats['unmatched'] <= 5 or stats['unmatched'] % 50 == 0:
            log.warning('DIAG UNMATCHED RESPONSE SLAVE=%02X COUNT=%s PENDING=%s RAW=%s',
                        slave, count, len(pending), packet.hex(' '))
            log.warning('DIAG RECENT FRAMES %s', diag_context())
            report_raw_capture('UNMATCHED_F0')
        return
    req = pending[index]
    del pending[index]
    requests[req['addr']]['responses'] += 1
    if slave == 0xF0 and req['addr'] == 2000:
        global diag_last_f0_response, diag_f0_responses
        now = time.monotonic()
        interval = now-diag_last_f0_response if diag_last_f0_response is not None else None
        diag_last_f0_response = now
        diag_f0_responses += 1
        if diag_f0_responses <= 3 or diag_f0_responses % 50 == 0:
            log.info('DIAG F0/2000 RESPONSE COUNT=%s LATENCY=%.3fs INTERVAL=%s VALUES=%s',
                     diag_f0_responses, now-req['time'],
                     f'{interval:.2f}s' if interval is not None else 'FIRST', values)
    if slave == 0xF0:
        process_register(3, req['addr'], values)
        if req['addr'] == 2000:
            with control_guard_lock:
                if control_job is not None and control_job['state'] == 'QUEUED':
                    control_job['ready'] = True
                    log.warning('DIAG CONTROL READY ADDR=%s EXPECTED=%s RESPONSE_LATENCY=%.3fs',
                                control_job['addr'], control_job['value'], time.monotonic()-req['time'])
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

def process_register(func, addr, values):
    global control_last_state_time, control_first_state_received
    key = (func, addr)
    publish(func, addr, values)
    with mqtt_lock:
        old = last_data.get(key)
        last_data[key] = values
    if key == (3, 2000) and len(values) > 4 and values[1] in (0, 1):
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
        if old is not None:
            for index in (1, 4):
                if len(old) > index and old[index] != values[index]:
                    log.info('CONTROL CHANGED F0=3/2000[%s] %s -> %s',
                             index, old[index], values[index])
                    control_observe(index, values[index])


def analyze_block(slave, addr, values):
    # Preserve existing FB diagnostic MQTT sensors without correlation research.
    blocks[slave][(addr, len(values))] = dict(data=values, frames=1)
    if slave == 0xFB:
        for (watch_addr, index), spec in DIAG_REGISTERS.items():
            if addr == watch_addr and index < len(values):
                publish_diagnostic(addr, index, values[index])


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
            del buf[0]
            continue
        packet = bytes(buf[:size])
        slave = packet[0]
        stats['valid'] += 1
        diag_frame(kind, packet)
        if kind == 'write16':
            addr = struct.unpack('>H', packet[2:4])[0]
            count = packet[6] // 2
            values = struct.unpack(f'>{count}h', packet[7:-2])
            if slave == 0xF0:
                process_register(10, addr, values)
            elif slave in blocks:
                analyze_block(slave, addr, values)
        elif kind == 'request03' and slave == 0xF0:
            addr, count = struct.unpack('>HH', packet[2:6])
            add_request(slave, addr, count)
        elif kind == 'response03' and slave == 0xF0:
            handle_response(packet)
        elif kind == 'exception03' and slave == 0xF0:
            handle_exception(packet)
        del buf[:size]


def main():
    global control_fault
    log.info('GHP-MM08 MQTT Bridge v%s', VERSION)
    log.info('CONTROL_QUEUE_TTL=%.1fs AUTO_CONTROL_ENABLED=%s',
             CONTROL_QUEUE_TTL, AUTO_CONTROL_ENABLED)
    log.warning('EXPERIMENTAL WRITE ENABLED=%s; AUTO_CONTROL=%s; shared RS485 collision risk',
                EXPERIMENTAL_WRITE_ENABLED, AUTO_CONTROL_ENABLED)
    setup_mqtt()
    ser = open_serial()
    try:
        while True:
            try:
                waiting = ser.in_waiting
                if waiting:
                    data = ser.read(min(waiting, 4096))
                    stats['rx_bytes'] += len(data)
                    record_raw_chunk(data)
                    rx.extend(data)
                    decode_buffer(rx)
                    if len(rx) > MAX_BUFFER:
                        stats['overflows'] += 1
                        rx.clear()
                        pending.clear()
                        log.warning('Serial buffer overflow: reset')
                        report_raw_capture('BUFFER_OVERFLOW')
                expire_requests()
                diag_f0_summary()
                control_tick(ser)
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
