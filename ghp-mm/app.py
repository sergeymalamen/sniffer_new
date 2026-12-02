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

def split_frames(data):
    """
    Разделение потока на кадры по сигнатурам F0, FB, E0
    """
    starts = [0xF0, 0xFB, 0xE0]

    frames = []
    current = bytearray()

    for byte in data:

        if byte in starts:

            if current:
                frames.append(bytes(current))

            current = bytearray()

        current.append(byte)

    if current:
        frames.append(bytes(current))

    return frames


while True:
    try:
        data = ser.read(1024)

        if not data:
            continue

        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        print("\n" + "=" * 80)
        print(f"[{timestamp}] Принято байт: {len(data)}")

        frames = split_frames(data)

        for num, frame in enumerate(frames, start=1):

            if len(frame) < 2:
                continue

            hex_frame = frame.hex(" ")

            print(
                f"[{num:02d}] "
                f"LEN={len(frame):03d} "
                f"TYPE={frame[0]:02X} "
                f"DATA={hex_frame}"
            )

        print("=" * 80)

        time.sleep(0.1)

    except Exception as e:
        print(f"Ошибка: {e}")
        time.sleep(5)
