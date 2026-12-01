from pymodbus.client import ModbusSerialClient
import paho.mqtt.publish as publish
import time

client = ModbusSerialClient(
    port='/dev/ttyUSB0',
    baudrate=9600,
    timeout=1
)

if not client.connect():
    raise Exception("Не удалось подключиться к Modbus")

while True:

    rr = client.read_holding_registers(
        address=0,
        count=1,
        device_id=1
    )

    if not rr.isError():

        value = rr.registers[0]

        publish.single(
            "ghp/temp",
            payload=value,
            hostname="core-mosquitto"
        )

        print(f"Published: {value}")

    time.sleep(10)
