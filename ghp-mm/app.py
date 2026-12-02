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

buffer = bytearray()

while True:
    try:
        data = ser.read(1024)

        if data:
            buffer.extend(data)

            # Логируем весь принятый поток
            timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

            print("=" * 60)
            print(f"[{timestamp}] Принято байт: {len(data)}")
            print(data.hex(" "))

            with open("/data/packets.log", "a") as f:
                f.write(
                    f"{timestamp} | {len(data)} | {data.hex(' ')}\n"
                )

            # Поиск предполагаемых пакетов F0 и FB
            pos = 0

            while pos < len(buffer):

                if buffer[pos] not in (0xF0, 0xFB):
                    pos += 1
                    continue

                if pos + 2 >= len(buffer):
                    break

                frame = buffer[pos:]

                print(
                    f"FRAME START: {frame[0]:02X} "
                    f"LEN={len(frame)}"
                )

                pos += 1

            # Ограничиваем размер буфера
            if len(buffer) > 8192:
                buffer = buffer[-4096:]

        time.sleep(0.1)

    except Exception as e:
        print(f"Ошибка: {e}")
        time.sleep(5)
