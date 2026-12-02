import serial
import time
from datetime import datetime

PORT = "/dev/serial/by-id/usb-FTDI_FT232R_USB_UART_BG009VVA-if00-port0"

ser = serial.Serial(
    port=PORT,
    baudrate=9600,
    timeout=1
)

print(f"Порт открыт: {PORT}")

known_frames = {}


def split_frames(data):
    starts = {0xF0, 0xFB, 0xE0}

    frames = []
    current = bytearray()

    for b in data:
        if b in starts:
            if current:
                frames.append(bytes(current))
            current = bytearray()

        current.append(b)

    if current:
        frames.append(bytes(current))

    return frames


def frame_address(frame):

    if len(frame) < 2:
        return "unknown"

    length = len(frame)

    if frame[1] == 0x10 and len(frame) >= 4:
        return f"{frame[0]:02X}_{frame[2]:02X}{frame[3]:02X}_{length}"

    if frame[1] == 0x03 and len(frame) >= 4:
        return f"{frame[0]:02X}_{frame[2]:02X}{frame[3]:02X}_{length}"

    if frame[1] == 0x04:
        return f"{frame[0]:02X}_04_{length}"

    if frame[1] == 0x83:
        return f"{frame[0]:02X}_83_{length}"

    return f"{frame[:4].hex()}_{length}"


while True:
    try:

        data = ser.read(1024)

        if not data:
            continue

        frames = split_frames(data)

        for frame in frames:

            if len(frame) < 5:
                continue

            addr = frame_address(frame)
            hex_frame = frame.hex(" ")

            if addr not in known_frames:

                known_frames[addr] = hex_frame

                timestamp = datetime.now().strftime("%H:%M:%S")

                print("\n" + "=" * 80)
                print(f"[{timestamp}] NEW FRAME")
                print(f"ADDR : {addr}")
                print(f"LEN  : {len(frame)}")
                print(f"DATA : {hex_frame}")

            elif known_frames[addr] != hex_frame:

                timestamp = datetime.now().strftime("%H:%M:%S")

                print("\n" + "=" * 80)
                print(f"[{timestamp}] CHANGED FRAME")
                print(f"ADDR : {addr}")
                print(f"LEN  : {len(frame)}")

                print("OLD:")
                print(known_frames[addr])

                print("NEW:")
                print(hex_frame)

                known_frames[addr] = hex_frame

        time.sleep(0.1)

    except Exception as e:
        print(f"Ошибка: {e}")
        time.sleep(5)
