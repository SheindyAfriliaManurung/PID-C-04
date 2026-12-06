"""Kirim pembacaan lemari buatan ke MQTT untuk menguji alert cold-chain."""
import argparse, json, time, uuid
from datetime import datetime, timezone
import paho.mqtt.client as mqtt

p = argparse.ArgumentParser()
p.add_argument("--broker", default="mosquitto")
p.add_argument("--port", type=int, default=1883)
p.add_argument("--device", default="FRIDGE-001")
p.add_argument("--location", default="PHARMACY-F1")
p.add_argument("--temp", type=float, default=9.5)
p.add_argument("--minutes", type=float, default=8)
p.add_argument("--interval", type=float, default=5)
a = p.parse_args()

client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
client.connect(a.broker, a.port)
client.loop_start()
topic = f"hospital/medicine_fridge/{a.location}"
start = time.time()
print("MULAI", datetime.now(timezone.utc).isoformat(), "temp", a.temp, flush=True)
while time.time() - start < a.minutes * 60:
    payload = {
        "device_id": a.device, "device_type": "medicine_fridge",
        "location_id": a.location,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "event_id": str(uuid.uuid4()), "delivery_id": str(uuid.uuid4()),
        "data": {"temp_c": a.temp, "door_open": False},
        "fault_injected": [],
    }
    client.publish(topic, json.dumps(payload), qos=1).wait_for_publish()
    time.sleep(a.interval)
print("SELESAI", datetime.now(timezone.utc).isoformat(), flush=True)
client.loop_stop()
