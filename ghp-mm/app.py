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

last_words = None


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


def frame_is_e0_1f50(frame):
    return (
        len(frame) >= 4
        and frame[0] == 0xE0
        and frame[1] == 0x10
        and frame[2] == 0x1F
        and frame[3] == 0x50
    )


def get_words(frame):
    words = []

    for i in range(0, len(frame) - 1, 2):
        value = (frame[i] << 8) | frame[i + 1]
        words.append(value)

    return words


while True:

    try:

        data = ser.read(1024)

        if not data:
            continue

        frames = split_frames(data)

        for frame in frames:

            if not frame_is_e0_1f50(frame):
                continue

            words = get_words(frame)

            if last_words is None:

                print("\n" + "=" * 80)
                print("E0_1F50 INITIAL VALUES")
                print("=" * 80)

                for idx, value in enumerate(words):

                    print(
                        f"[{idx:02d}] "
                        f"0x{value:04X} "
                        f"({value})"
                    )

                last_words = words

                continue

            changed = False

            for idx in range(min(len(words), len(last_words))):

                if words[idx] != last_words[idx]:

                    if not changed:

                        changed = True

                        timestamp = datetime.now().strftime("%H:%M:%S")

                        print("\n" + "=" * 80)
                        print(
                            f"[{timestamp}] "
                            f"E0_1F50 CHANGED"
                        )
                        print("=" * 80)

                    print(
                        f"[{idx:02d}] "
                        f"{last_words[idx]} "
                        f" -> "
                        f"{words[idx]}"
                    )

            last_words = words

        time.sleep(0.1)

    except Exception as e:
        print(f"Ошибка: {e}")
        time.sleep(5)
