import serial
import time

PORT = "/dev/serial/by-id/usb-FTDI_FT232R_USB_UART_BG009VVA-if00-port0"

ser = serial.Serial(
    port=PORT,
    baudrate=9600,
    timeout=1
)

print(f"Порт открыт: {PORT}")

printed = False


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

            if not (
                frame[0] == 0xE0 and
                frame[1] == 0x10 and
                frame[2] == 0x1F and
                frame[3] == 0x50
            ):
                continue

            if printed:
                continue

            printed = True

            print("\n" + "=" * 80)
            print("E0_1F50 RAW FRAME")
            print("=" * 80)
            print(frame.hex(" "))

            print("\nDecoded words:\n")

            for i in range(0, len(frame) - 1, 2):

                b1 = frame[i]
                b2 = frame[i + 1]

                big = (b1 << 8) | b2
                little = (b2 << 8) | b1

                print(
                    f"[{i//2:02d}] "
                    f"bytes={b1:02X} {b2:02X} "
                    f"big={big:5d} "
                    f"little={little:5d}"
                )

        time.sleep(0.1)

    except Exception as e:
        print(f"Ошибка: {e}")
        time.sleep(5)
