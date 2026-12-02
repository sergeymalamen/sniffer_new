from pymodbus.client import ModbusSerialClient
import paho.mqtt.publish as publish
import time

client = ModbusSerialClient(
    port='/dev/serial/by-id/usb-FTDI_FT232R_USB_UART_BG009VVA-if00-port0',
    baudrate=9600,
    timeout=1
)

if not client.connect():
    raise Exception("Не удалось подключиться к Modbus")

while True:
    try:
        rr = client.read_holding_registers(
            address=0,
            count=1,
            slave=1
        )

        print(rr)

        if not rr.isError():
            value = rr.registers[0]

            publish.single(
                "ghp/temp",
                payload=value,
                hostname="core-mosquitto"
            )

            print(f"Published: {value}")

    except Exception as e:
        print(f"Ошибка: {e}")

    time.sleep(10)
