# Ingestion and platform

A Cloud Run function simulates traffic data for 20 Chennai road segments every minute.

Cloud Scheduler -> Cloud Run function -> Pub/Sub (`traffic-events`) -> BigQuery (`urbanpulse_raw.events`)

## Files
- `main.py`: simulator (entry point `simulate`)
- `requirements.txt`: Python dependencies
- `segments.csv`: road reference data (approximate coordinates), loaded into `urbanpulse_clean.segments`

## Setup (region `asia-south1`)
1. Enable Pub/Sub, BigQuery, Cloud Storage, Cloud Run Admin, Cloud Build, Artifact Registry and Cloud Scheduler APIs.
2. Create the topics `traffic-events` and `traffic-dead-letter`.
3. Create a service account `traffic-sim` with Pub/Sub Publisher and Cloud Run Invoker.
4. Deploy the function as `traffic-simulator` (authentication required, service account `traffic-sim`, variable `PROJECT_ID`).
5. Create a Cloud Scheduler job (`* * * * *`, OIDC token, `traffic-sim`).
6. Create `urbanpulse_raw.events` (column `data` STRING) and a BigQuery subscription `traffic-raw-bq`. The Pub/Sub service agent needs BigQuery Data Editor.

## Event fields
`event_id, source, segment_id, event_time, speed_kmph, vehicle_count, lat, lon, rain_mm`

Incident events carry `incident_type` instead of the speed, count, location and rain fields.

## Testing
Set `INCIDENT_SEGMENT=CHN-003` to simulate an accident. About 3% of readings are deliberately faulty or duplicated.
