import serial
import struct
import time
import logging

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(message)s"
)

PORT = "/dev/serial/by-id/usb-FTDI_FT232R_USB_UART_BG009VVA-if00-port0"

buffer = bytearray()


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

    recv_crc = struct.unpack("<H", data[-2:])[0]

    calc_crc = modbus_crc16(data[:-2])

    return recv_crc == calc_crc


def print_register(addr, payload):

    print("=" * 80)
    print(f"ADDR : {addr}")
    print(f"COUNT: {len(payload)}")
    print(f"DATA : {payload}")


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
                    f">{count}H",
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
