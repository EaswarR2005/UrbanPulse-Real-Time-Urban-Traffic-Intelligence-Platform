import json, os, random, uuid
from datetime import datetime, timedelta, timezone

import functions_framework
import requests
from google.cloud import pubsub_v1

publisher = pubsub_v1.PublisherClient()
TOPIC = publisher.topic_path(os.environ["PROJECT_ID"], "traffic-events")

# segment_id: (lat, lon, free_flow_kmph). Coordinates are approximate.
SEGMENTS = {
    "CHN-001": (13.0604, 80.2496, 45), "CHN-002": (13.0418, 80.2341, 35),
    "CHN-003": (13.0067, 80.2206, 55), "CHN-004": (13.0827, 80.2707, 40),
    "CHN-005": (13.0850, 80.2101, 45), "CHN-006": (13.0012, 80.2565, 40),
    "CHN-007": (12.9815, 80.2180, 50), "CHN-008": (12.9516, 80.1462, 60),
    "CHN-009": (13.0500, 80.2121, 40), "CHN-010": (13.0732, 80.2609, 40),
    "CHN-011": (12.9010, 80.2279, 60), "CHN-012": (13.1143, 80.2329, 45),
    "CHN-013": (13.0339, 80.2676, 40), "CHN-014": (13.0569, 80.2425, 45),
    "CHN-015": (12.9249, 80.1000, 50), "CHN-016": (13.0382, 80.1565, 55),
    "CHN-017": (13.1067, 80.2847, 40), "CHN-018": (12.9908, 80.2170, 50),
    "CHN-019": (13.0660, 80.2370, 40), "CHN-020": (12.9675, 80.2485, 55),
}


def current_rain():
    try:
        r = requests.get(
            "https://api.open-meteo.com/v1/forecast",
            params={"latitude": 13.08, "longitude": 80.27, "current": "precipitation"},
            timeout=5,
        )
        r.raise_for_status()
        return r.json()["current"]["precipitation"]
    except Exception as e:
        print(f"Weather unavailable: {e}")
        return None


def congestion_factor(now_utc):
    hour = (now_utc + timedelta(hours=5, minutes=30)).hour  # IST
    if 8 <= hour < 11 or 17 <= hour < 21:
        return 0.55
    if 11 <= hour < 17:
        return 0.75
    return 0.95


def publish(event):
    return publisher.publish(TOPIC, json.dumps(event).encode("utf-8"))


@functions_framework.http
def simulate(request):
    now = datetime.now(timezone.utc)
    stamp = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    rain = current_rain()
    incident = os.environ.get("INCIDENT_SEGMENT", "")
    futures = []

    for seg, (lat, lon, free_flow) in SEGMENTS.items():
        for source in ("gps", "sensor", "bus"):
            speed = free_flow * congestion_factor(now) * random.uniform(0.85, 1.15)
            if rain:
                speed *= 0.8
            if seg == incident:
                speed *= 0.25
            if source == "bus":
                speed *= 0.85
            event = {
                "event_id": str(uuid.uuid4()), "source": source,
                "segment_id": seg, "event_time": stamp,
                "speed_kmph": round(speed, 1),
                "vehicle_count": int(random.uniform(10, 40) * (free_flow / max(speed, 5))),
                "lat": lat, "lon": lon, "rain_mm": rain,
            }
            # Deliberately bad data (about 3%) to test validation
            if random.random() < 0.03:
                fault = random.choice(["negative", "missing", "duplicate"])
                if fault == "negative":
                    event["speed_kmph"] = -10
                elif fault == "missing":
                    del event["segment_id"]
                else:
                    futures.append(publish(event))
            futures.append(publish(event))

    if incident in SEGMENTS:
        futures.append(publish({
            "event_id": str(uuid.uuid4()), "source": "incident",
            "segment_id": incident, "event_time": stamp, "incident_type": "accident",
        }))

    for f in futures:
        f.result()
    return f"Published {len(futures)} messages"
