import json
import math
import os
import random
import signal
import string
import sys
import time
import uuid
from dataclasses import dataclass
from typing import Dict, List, Optional

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
TOPIC = os.getenv("KAFKA_TOPIC", "pile-telemetry")
PILES_PER_STATION = int(os.getenv("PILES_PER_STATION", "12"))
EVENT_INTERVAL_SECONDS = float(os.getenv("EVENT_INTERVAL_SECONDS", "1.5"))

STATION_TEMPLATES = [
    {"station_id": "SH-HQ-001", "station_name": "上海虹桥快充站", "city": "上海", "lat": 31.1946, "lon": 121.3267},
    {"station_id": "SZ-NAN-001", "station_name": "深圳南山超充站", "city": "深圳", "lat": 22.5333, "lon": 113.9304},
    {"station_id": "BJ-CBD-001", "station_name": "北京国贸充电站", "city": "北京", "lat": 39.9097, "lon": 116.4613},
    {"station_id": "CD-HITECH-001", "station_name": "成都高新充电站", "city": "成都", "lat": 30.5403, "lon": 104.0679},
]

FAULT_CODES = ["E101_INSULATION", "E203_OVER_TEMP", "E305_GUN_LOCK", "E407_METER", "E502_BMS_TIMEOUT"]
RUNNING = True


def stop_handler(signum, frame):
    global RUNNING
    RUNNING = False


signal.signal(signal.SIGTERM, stop_handler)
signal.signal(signal.SIGINT, stop_handler)


@dataclass
class PileState:
    station: dict
    pile_id: str
    connector_id: int
    status: str = "IDLE"
    soc: float = 0.0
    meter_kwh: float = 0.0
    session_id: Optional[str] = None
    user_id: Optional[str] = None
    offline_until: float = 0.0
    rated_power_kw: float = 120.0
    base_temp: float = 28.0


def random_user() -> str:
    return "U" + "".join(random.choice(string.digits) for _ in range(7))


def make_states() -> List[PileState]:
    states: List[PileState] = []
    for station in STATION_TEMPLATES:
        for i in range(1, PILES_PER_STATION + 1):
            pile_id = f"{station['station_id']}-P{i:03d}"
            states.append(
                PileState(
                    station=station,
                    pile_id=pile_id,
                    connector_id=1,
                    status="IDLE",
                    soc=random.uniform(15, 85),
                    meter_kwh=random.uniform(1000, 9000),
                    rated_power_kw=random.choice([60, 90, 120, 160]),
                    base_temp=random.uniform(24, 35),
                )
            )
    return states


def connect_producer() -> KafkaProducer:
    while RUNNING:
        try:
            producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
                linger_ms=50,
                retries=5,
            )
            print(f"Connected to Kafka: {BOOTSTRAP_SERVERS}, topic={TOPIC}", flush=True)
            return producer
        except NoBrokersAvailable:
            print("Kafka not ready, retrying ...", flush=True)
            time.sleep(3)
    raise RuntimeError("Stopped before Kafka became available")


def maybe_transition(state: PileState, now: float) -> bool:
    """Return False when this pile is offline and should not emit telemetry."""
    if state.offline_until > now:
        return False

    if state.status == "IDLE":
        if random.random() < 0.035:
            state.status = "CHARGING"
            state.soc = random.uniform(8, 55)
            state.session_id = "S" + uuid.uuid4().hex[:12]
            state.user_id = random_user()
        elif random.random() < 0.0018:
            state.offline_until = now + random.uniform(45, 90)
            return False
    elif state.status == "CHARGING":
        if random.random() < 0.006:
            state.status = "FAULT"
        elif state.soc >= 98 or random.random() < 0.01:
            state.status = "IDLE"
            state.session_id = None
            state.user_id = None
        elif random.random() < 0.0015:
            state.offline_until = now + random.uniform(45, 90)
            return False
    elif state.status == "FAULT":
        if random.random() < 0.04:
            state.status = "IDLE"
            state.session_id = None
            state.user_id = None

    return True


def build_event(state: PileState) -> dict:
    now = time.time()
    should_emit = maybe_transition(state, now)
    if not should_emit:
        return {}

    # 制造少量乱序：5% 的事件时间回退 5-20 秒。
    event_time_ms = int((now - random.uniform(5, 20) if random.random() < 0.05 else now) * 1000)

    fault_code = None
    voltage = random.uniform(380, 750)
    current_amp = 0.0
    power_kw = 0.0
    temperature_c = state.base_temp + random.uniform(-2.0, 2.5)

    if state.status == "CHARGING":
        load_factor = random.uniform(0.25, 1.0)
        power_kw = state.rated_power_kw * load_factor
        current_amp = power_kw * 1000 / max(voltage, 1)
        state.soc = min(100.0, state.soc + random.uniform(0.15, 0.9))
        state.meter_kwh += power_kw * EVENT_INTERVAL_SECONDS / 3600.0
        temperature_c += power_kw * 0.18 + random.uniform(0, 5)

        # 低概率制造过温和功率尖峰。
        if random.random() < 0.018:
            temperature_c += random.uniform(25, 45)
        if random.random() < 0.004:
            power_kw += random.uniform(60, 120)
        if random.random() < 0.006:
            power_kw = random.uniform(0.2, 1.5)
    elif state.status == "FAULT":
        fault_code = random.choice(FAULT_CODES)
        voltage = random.uniform(0, 380)
        current_amp = random.uniform(0, 5)
        power_kw = random.uniform(0, 2)
        temperature_c += random.uniform(5, 18)

    station = state.station
    return {
        "eventId": uuid.uuid4().hex,
        "eventTimeMillis": event_time_ms,
        "stationId": station["station_id"],
        "stationName": station["station_name"],
        "city": station["city"],
        "pileId": state.pile_id,
        "connectorId": state.connector_id,
        "status": state.status,
        "voltage": round(voltage, 2),
        "currentAmp": round(current_amp, 2),
        "powerKw": round(power_kw, 2),
        "temperatureC": round(temperature_c, 2),
        "soc": round(state.soc, 2),
        "meterKwh": round(state.meter_kwh, 3),
        "sessionId": state.session_id,
        "userId": state.user_id,
        "faultCode": fault_code,
        "lat": round(station["lat"] + random.uniform(-0.015, 0.015), 6),
        "lon": round(station["lon"] + random.uniform(-0.015, 0.015), 6),
    }


def main() -> int:
    random.seed()
    states = make_states()
    producer = connect_producer()
    print(f"Simulator started: piles={len(states)}, interval={EVENT_INTERVAL_SECONDS}s", flush=True)

    sent = 0
    while RUNNING:
        batch_start = time.time()
        for state in states:
            event = build_event(state)
            if event:
                producer.send(TOPIC, event)
                sent += 1
        producer.flush(timeout=5)
        if sent and sent % 500 == 0:
            print(f"sent={sent}", flush=True)
        elapsed = time.time() - batch_start
        time.sleep(max(0.1, EVENT_INTERVAL_SECONDS - elapsed))

    producer.flush(timeout=5)
    producer.close()
    print("Simulator stopped", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
