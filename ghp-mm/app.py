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

    data = ser.read(1024)

    if not data:
        continue

    frames = split_frames(data)

    for frame in frames:

        if (
            len(frame) >= 4 and
            frame[0] == 0xE0 and
            frame[1] == 0x10 and
            frame[2] == 0x1F and
            frame[3] == 0x50
        ):

            print("\n=== E0_1F50 ===")
            print(frame.hex(" "))

            for i in range(0, len(frame) - 1, 2):

                value = (frame[i] << 8) | frame[i + 1]

                print(
                    f"[{i//2:02d}] "
                    f"0x{value:04X} "
                    f"({value})"
                )

    time.sleep(0.1)
