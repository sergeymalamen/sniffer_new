from pymodbus.client import ModbusSerialClient
import pymodbus
import inspect

print("PyModbus version:", pymodbus.__version__)
client = ModbusSerialClient(
    port='/dev/serial/by-id/usb-FTDI_FT232R_USB_UART_BG009VVA-if00-port0',
    baudrate=9600,
    timeout=1
)

print(inspect.signature(client.read_holding_registers))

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
