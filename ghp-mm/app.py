import serial
import time

PORT = "/dev/serial/by-id/usb-FTDI_FT232R_USB_UART_BG009VVA-if00-port0"

ser = serial.Serial(
    port=PORT,
    baudrate=9600,
    timeout=1
)

print(f"Порт открыт: {PORT}")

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


while True:
    try:

        data = ser.read(1024)

        if not data:
            continue

        frames = split_frames(data)

        for frame in frames:

            if len(frame) < 4:
                continue

            if frame[0] == 0xE0:

                print("=" * 80)
                print(f"LEN={len(frame)}")
                print(frame.hex(" "))

        time.sleep(0.1)

    except Exception as e:
        print(f"Ошибка: {e}")
        time.sleep(5)
