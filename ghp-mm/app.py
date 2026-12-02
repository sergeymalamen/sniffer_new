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

    if len(frame) < 4:
        return None

    if frame[0] == 0xE0 and frame[1] == 0x10:
        return f"E0_{frame[2]:02X}{frame[3]:02X}"

    return None


def words(frame):
    result = []

    for i in range(0, len(frame) - 1, 2):
        result.append((frame[i] << 8) | frame[i + 1])

    return result


while True:

    try:

        data = ser.read(1024)

        if not data:
            continue

        frames = split_frames(data)

        for frame in frames:

            addr = frame_address(frame)

            if addr not in (
                "E0_1F40",
                "E0_1F50",
                "E0_1F60"
            ):
                continue

            current_words = words(frame)

            if addr not in known_frames:

                known_frames[addr] = current_words

                print("\n" + "=" * 80)
                print(f"NEW BLOCK {addr}")

                for idx, value in enumerate(current_words):
                    print(
                        f"[{idx:02d}] "
                        f"0x{value:04X} "
                        f"({value})"
                    )

                continue

            old_words = known_frames[addr]

            changed = False

            limit = min(
                len(old_words),
                len(current_words)
            )

            for idx in range(limit):

                if old_words[idx] != current_words[idx]:

                    if not changed:

                        changed = True

                        timestamp = datetime.now().strftime("%H:%M:%S")

                        print("\n" + "=" * 80)
                        print(
                            f"[{timestamp}] "
                            f"BLOCK CHANGED {addr}"
                        )

                    print(
                        f"[{idx:02d}] "
                        f"{old_words[idx]} "
                        f"-> "
                        f"{current_words[idx]}"
                    )

            if changed:
                known_frames[addr] = current_words

        time.sleep(0.1)

    except Exception as e:
        print(f"Ошибка: {e}")
        time.sleep(5)
