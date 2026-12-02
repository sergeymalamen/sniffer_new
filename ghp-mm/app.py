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

while True:
    try:
        data = ser.read(1024)

        if data:
            timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

            print("=" * 60)
            print(f"[{timestamp}] Принято байт: {len(data)}")
            print(data.hex(" "))

        time.sleep(0.1)

    except Exception as e:
        print(f"Ошибка: {e}")
        time.sleep(5)
