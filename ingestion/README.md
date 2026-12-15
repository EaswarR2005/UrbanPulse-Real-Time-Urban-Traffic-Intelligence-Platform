# UrbanPulse: Ingestion Layer

The entry point of UrbanPulse, a real-time traffic intelligence platform on Google Cloud. This layer generates traffic events for 20 road segments in Chennai, publishes them to Pub/Sub and keeps an untouched copy in BigQuery.

## Architecture

```mermaid
flowchart LR
    S[Cloud Scheduler<br/>every minute] --> F[Cloud Run function<br/>traffic-simulator]
    W[Open-Meteo API<br/>rainfall] --> F
    F --> P[Pub/Sub<br/>traffic-events]
    P --> R[(BigQuery<br/>urbanpulse_raw.events)]
    P --> D[Processing layer<br/>Dataflow]
```

## Contents

| File | Purpose |
|---|---|
| `main.py` | Traffic simulator (entry point: `simulate`) |
| `requirements.txt` | Python dependencies |
| `segments.csv` | Road reference data: ID, approximate coordinates, free-flow speed |

## Data sources

| Source | Type | Description |
|---|---|---|
| `gps` | Simulated | Vehicle speed readings |
| `sensor` | Simulated | Roadside sensor readings |
| `bus` | Simulated | Bus readings, 15% slower than other traffic |
| `incident` | Simulated | Accident reports, sent only while an incident is switched on |
| Weather | Live (Open-Meteo) | One city-wide rainfall value added to each reading |

## Event format

```json
{"event_id": "a1b2c3d4-...", "source": "gps", "segment_id": "CHN-001",
 "event_time": "2026-12-15T08:30:00Z", "speed_kmph": 18.5,
 "vehicle_count": 42, "lat": 13.0604, "lon": 80.2496, "rain_mm": 0.0}
```

| Field | Meaning |
|---|---|
| `event_id` | Unique ID, used to remove duplicates |
| `source` | `gps`, `sensor`, `bus` or `incident` |
| `segment_id` | `CHN-001` to `CHN-020` |
| `event_time` | UTC timestamp |
| `speed_kmph` | Speed on the segment |
| `vehicle_count` | Synthetic count that rises as speed falls |
| `lat`, `lon` | Segment location |
| `rain_mm` | Current precipitation, `null` if the weather call fails |

Incident events contain only `event_id`, `source`, `segment_id`, `event_time` and `incident_type`.

## Simulation rules

| Condition (IST) | Effect on free-flow speed |
|---|---|
| Peak: 08:00–11:00 and 17:00–21:00 | × 0.55 |
| Daytime: 11:00–17:00 | × 0.75 |
| All other hours | × 0.95 |
| Rain | × 0.80 |
| Incident on the segment | × 0.25 |

Each reading also varies randomly by ±15%. About 3% of readings are deliberately faulty (negative speed, missing `segment_id` or duplicate) to test data quality checks.

## Setup

All steps use the Google Cloud console, in region `asia-south1`.

1. **Enable APIs:** Pub/Sub, BigQuery, Cloud Storage, Cloud Run Admin, Cloud Build, Artifact Registry, Cloud Scheduler.
2. **Create topics:** `traffic-events` and `traffic-dead-letter`.
3. **Create a service account:** `traffic-sim`, with Pub/Sub Publisher and Cloud Run Invoker.
4. **Deploy the function:** name `traffic-simulator`, authentication required, service account `traffic-sim`, environment variable `PROJECT_ID`.
5. **Schedule it:** cron `* * * * *`, HTTP GET to the function URL, OIDC token using `traffic-sim`.
6. **Store raw data:** create datasets `urbanpulse_raw` and `urbanpulse_clean`, then table `urbanpulse_raw.events` with one `STRING` column, `data`. Give the Pub/Sub service agent BigQuery Data Editor and create the BigQuery subscription `traffic-raw-bq`.
7. **Load reference data:** upload `segments.csv` as `urbanpulse_clean.segments`.

## Verify

```sql
SELECT JSON_VALUE(data, '$.source') AS source, COUNT(*) AS events
FROM urbanpulse_raw.events
GROUP BY source;
```

## Demo: trigger an accident

Add the environment variable `INCIDENT_SEGMENT=CHN-003` to the function and redeploy. Remove it to clear the accident.

## Troubleshooting

| Symptom | Check |
|---|---|
| Scheduler shows 401 or 403 | OIDC service account has Cloud Run Invoker |
| `KeyError: 'PROJECT_ID'` | Environment variable is set |
| `PermissionDenied` in function logs | `traffic-sim` has Pub/Sub Publisher |
| Raw table stays empty | Subscription's topic and table, and the service agent's role |

## Cost control

Pause the Cloud Scheduler job when not testing.

## Limitations and next steps

- Traffic data is simulated, not measured.
- Historical data backfill is not yet built.
