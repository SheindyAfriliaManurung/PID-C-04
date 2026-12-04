# Hospital Telemetry Simulator

The simulator in `src/simulator.py` generates 20 hospital devices:

- 8 critical-room sensors
- 8 medicine-fridge sensors
- 4 UPS/panel sensors

It publishes one reading per device approximately once per second to MQTT.
Each payload contains `device_id`, `device_type`, `location_id`, `timestamp`,
`event_id`, `delivery_id`, and `data`.

## Setup

```bash
python3 -m venv .venv
. .venv/bin/activate
python3 -m pip install -r requirements.txt
```

## Run

Start an MQTT broker locally, then run the simulator from the activated virtual
environment:

```bash
python3 src/simulator.py --broker localhost --port 1883 --interval 1
```

Fault rates are configurable probabilities between 0 and 1:

```bash
python3 src/simulator.py \
  --null-temp-rate 0.01 \
  --implausible-temp-rate 0.01 \
  --duplicate-rate 0.01
```

In a container where the Mosquitto service cannot start, run the broker in a
separate terminal:

```bash
mosquitto -v -p 1883
```

## MQTT topics

Readings use `hospital/<device_type>/<location_id>`.

## Tests

```bash
python3 -m unittest discover -s tests -v
```
