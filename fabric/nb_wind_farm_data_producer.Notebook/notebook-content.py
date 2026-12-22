# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "jupyter",
# META     "jupyter_kernel_name": "python3.12"
# META   },
# META   "dependencies": {}
# META }

# CELL ********************

get_ipython().system(' pip install azure-eventhub==5.11.5 --upgrade --quiet')
get_ipython().system(' pip install semantic-link-labs --quiet')


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************


import json
import random
import socket
import time
import uuid
from datetime import datetime, timezone

from azure.eventhub import EventData, EventHubProducerClient
import sempy_labs.eventstream as sempy_eventstream

EVENTSTREAM_NAME = "es_wind_farm_real_time_ingestion"  # Put the name of the eventstream here
EVENTSTREAM_SOURCE_NAME = "WindFarmSource"  # Put the name of the custom endpoint created in the eventstream here
EMIT_INTERVAL_SECONDS = 2
SEND_ALL_TURBINES_EACH_CYCLE = True
HEARTBEAT_EVERY_N_CYCLES = 30

TURBINES = [
    {
        "turbine_id": "WT-01",
        "turbine_name": "Turbine A",
        "farm_id": "FARM-NORTH",
        "farm_name": "North Farm",
        "region": "North Sea",
        "capacity_kw": 2200,
    },
    {
        "turbine_id": "WT-02",
        "turbine_name": "Turbine B",
        "farm_id": "FARM-NORTH",
        "farm_name": "North Farm",
        "region": "North Sea",
        "capacity_kw": 2000,
    },
    {
        "turbine_id": "WT-03",
        "turbine_name": "Turbine C",
        "farm_id": "FARM-SOUTH",
        "farm_name": "South Farm",
        "region": "Atlantic Coast",
        "capacity_kw": 2500,
    },
]

STATUS_WEIGHTS = {
    "Online": 0.90,
    "Offline": 0.02,
    "Preventive Maintenance": 0.03,
    "Reactive Maintenance": 0.02,
    "Fault": 0.02,
    "Inspection": 0.01,
}

WIND_DIRECTIONS = ["N", "NE", "E", "SE", "S", "SW", "W", "NW"]
AMBIENT_TEMP_C = 18.0
LOAD_TEMP_RANGE_C = 35.0
NOISE_TEMP_C = 3.0

def get_producer(eventstream_name: str, source_name: str) -> EventHubProducerClient:
    topology = sempy_eventstream.get_eventstream_topology(eventstream=eventstream_name)
    source = topology[topology["Eventstream Source Name"] == source_name]
    source_id = source["Eventstream Source Id"].iloc[0]

    connection = sempy_eventstream.get_eventstream_source_connection(
        eventstream=eventstream_name,
        source_id=source_id,
    )

    eventhub_name = connection["EventHub Name"].iloc[0]
    connection_string = connection["Primary Connection String"].iloc[0]

    return EventHubProducerClient.from_connection_string(
        conn_str=connection_string,
        eventhub_name=eventhub_name,
    )


def choose_status() -> str:
    return random.choices(
        list(STATUS_WEIGHTS.keys()),
        weights=list(STATUS_WEIGHTS.values()),
        k=1,
    )[0]


def build_event(turbine: dict, interval_seconds: int) -> dict:
    now = datetime.now(timezone.utc)

    status = choose_status()
    wind_speed = round(random.uniform(2, 25), 2)
    wind_direction = random.choice(WIND_DIRECTIONS)

    if status == "Online":
        utilization = min(max((wind_speed - 2) / 18, 0), 1)
        instant_power_kw = round(
            turbine["capacity_kw"] * utilization * random.uniform(0.75, 1.0),
            1,
        )
        energy_generated_kwh = round(instant_power_kw * interval_seconds / 3600, 4)
    else:
        utilization = 0.0
        instant_power_kw = 0.0
        energy_generated_kwh = 0.0

    nacelle_temp_c = round(
        AMBIENT_TEMP_C
        + LOAD_TEMP_RANGE_C * utilization
        + random.uniform(-NOISE_TEMP_C, NOISE_TEMP_C),
        1,
    )

    return {
        "reading_id": str(uuid.uuid4()),
        "event_ts": int(now.timestamp()),
        "event_time_utc": now.isoformat(),
        "turbine_id": turbine["turbine_id"],
        "turbine_name": turbine["turbine_name"],
        "farm_id": turbine["farm_id"],
        "farm_name": turbine["farm_name"],
        "region": turbine["region"],
        "status": status,
        "wind_speed_mps": wind_speed,
        "wind_direction": wind_direction,
        "nacelle_temp_c": nacelle_temp_c,
        "instant_power_kw": instant_power_kw,
        "energy_generated_kwh": energy_generated_kwh,
        "capacity_kw": turbine["capacity_kw"],
        "measurement_interval_s": interval_seconds,
        "host_name": socket.gethostname(),
    }


def send_cycle(producer: EventHubProducerClient, events: list) -> None:
    """Send all events for one cycle in a single Event Hub batch."""
    batch = producer.create_batch()
    for event in events:
        batch.add(EventData(json.dumps(event)))
    producer.send_batch(batch)

def main() -> None:
    producer = get_producer(EVENTSTREAM_NAME, EVENTSTREAM_SOURCE_NAME)
    cycle = 0
    sent = 0
    started_at = time.monotonic()

    print(
        f"Producer started: {len(TURBINES)} turbines x every "
        f"{EMIT_INTERVAL_SECONDS}s. Press the cell stop button to exit cleanly."
    )

    try:
        while True:
            turbines_to_send = (
                TURBINES if SEND_ALL_TURBINES_EACH_CYCLE else [random.choice(TURBINES)]
            )
            events = [build_event(t, EMIT_INTERVAL_SECONDS) for t in turbines_to_send]
            send_cycle(producer, events)

            cycle += 1
            sent += len(events)

            if cycle % HEARTBEAT_EVERY_N_CYCLES == 0:
                elapsed = time.monotonic() - started_at
                rate = sent / elapsed if elapsed > 0 else 0
                print(
                    f"[{datetime.now(timezone.utc).isoformat(timespec='seconds')}] "
                    f"cycle={cycle} sent={sent} rate={rate:.1f}/s"
                )

            time.sleep(EMIT_INTERVAL_SECONDS)

    except KeyboardInterrupt:
        print("Stop requested, shutting down...")
    finally:
        producer.close()
        elapsed = time.monotonic() - started_at
        print(f"Producer closed. Total sent: {sent} events over {elapsed:.0f}s.")


main()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }
