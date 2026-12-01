from pymodbus.client import ModbusSerialClient
import paho.mqtt.publish as publish

client = ModbusSerialClient(
    port='/dev/ttyUSB0',
    baudrate=9600
)

client.connect()

while True:

    rr = client.read_holding_registers(
        address=0,
        count=1,
        slave=1
    )

    value = rr.registers[0]

    publish.single(
        "ghp/temp",
        value,
        hostname="core-mosquitto"
    )