import serial
import struct
import time
import json
import paho.mqtt.client as mqtt

PORT = "/dev/serial/by-id/usb-FTDI_FT232R_USB_UART_BG009VVA-if00-port0"

buffer = bytearray()
last_data = {}
CONFIG_FILE = "/data/options.json"

try:

    with open(CONFIG_FILE, "r") as f:
        options = json.load(f)

    MQTT_HOST = options.get(
        "mqtt_host",
        "core-mosquitto"
    )

    MQTT_PORT = int(
        options.get(
            "mqtt_port",
            1883
        )
    )

except Exception as e:

    print(f"Ошибка чтения options.json: {e}")

    MQTT_HOST = "core-mosquitto"
    MQTT_PORT = 1883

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

    received_crc = struct.unpack("<H", data[-2:])[0]
    calculated_crc = modbus_crc16(data[:-2])

    return received_crc == calculated_crc


def print_register(addr, payload):

    global last_data

    if addr not in last_data:

        last_data[addr] = payload

        print("=" * 80)
        print(f"NEW ADDR : {addr}")
        print(f"COUNT    : {len(payload)}")
        print(f"DATA     : {payload}")

    elif last_data[addr] != payload:

        print("=" * 80)
        print(f"CHANGED ADDR : {addr}")
        print(f"OLD          : {last_data[addr]}")
        print(f"NEW          : {payload}")

        last_data[addr] = payload

    else:
        return

    if mqtt_client:

        try:

            topic = f"GHP/10/240/{addr}"

            result = mqtt_client.publish(
                topic,
                json.dumps(list(payload)),
                retain=True
            )

            print(
                f"MQTT -> {topic} "
                f"rc={result.rc} "
                f"mid={result.mid}"
            )

        except Exception as e:

            print(f"MQTT publish error: {e}")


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

        #
        # F0 10 ....
        #
        if func == 16:

            byte_count = buf[6]
            packet_size = byte_count + 9

            if len(buf) < packet_size:
                return buf

            packet = bytes(buf[:packet_size])

            if verify_modbus_crc(packet):

                addr = struct.unpack(">H", packet[2:4])[0]

                count = (packet_size - 9) // 2

                payload = struct.unpack(
                    f">{count}h",
                    packet[7:-2]
                )

                print_register(addr, payload)

                buf = buf[packet_size:]
                continue

            buf = buf[1:]
            continue

        #
        # F0 03 ....
        #
        if func == 3:

            packet = bytes(buf[:8])

            if verify_modbus_crc(packet):

                addr = struct.unpack(">H", packet[2:4])[0]

                print("=" * 80)
                print(f"READ REQUEST : {addr}")

                buf = buf[8:]
                continue

            buf = buf[1:]
            continue

        buf = buf[1:]

    return buf
mqtt_client = None

try:

    print(
        f"MQTT connect: "
        f"{MQTT_HOST}:{MQTT_PORT}"
    )

    mqtt_client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2
    )

    mqtt_client.connect(
        MQTT_HOST,
        MQTT_PORT,
        60
    )

    mqtt_client.loop_start()

    print("MQTT connected")

except Exception as e:

    print(f"MQTT error: {e}")

    mqtt_client = None

print(f"Порт открыт: {PORT}")

ser = serial.Serial(
    port=PORT,
    baudrate=9600,
    timeout=0
)

ser.reset_input_buffer()

while True:

    try:

        data = ser.read(1)

        if ser.in_waiting:
            data += ser.read(ser.in_waiting)

        if data:

            buffer += data

            buffer = decode_buffer(buffer)

        time.sleep(0.05)

    except Exception as e:

        print(f"Ошибка: {e}")
        time.sleep(1)
