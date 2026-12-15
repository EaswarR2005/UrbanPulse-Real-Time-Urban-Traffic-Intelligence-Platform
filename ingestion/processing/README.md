# UrbanPulse: Processing Layer

Cleans the raw traffic stream and produces analytics-ready tables. Built with Apache Beam (Python) on Dataflow, region `asia-south1`.

## Flow

Pub/Sub `traffic-events` -> subscription `traffic-dataflow-sub` -> Dataflow job `urbanpulse-stream` -> BigQuery

## What the pipeline does

1. **Validate**: checks JSON, `event_time` format, `segment_id`, and speed (0 to 150 km/h). Bad records go to `rejected` with a reason.
2. **Split**: incident messages go to `incidents`.
3. **Deduplicate**: removes repeated `event_id` values within 1-minute windows.
4. **Aggregate**: 5-minute average speed and vehicle count per road segment.

## Output tables

| Table | Contents |
|---|---|
| `urbanpulse_clean.readings` | Valid, deduplicated readings (includes `rain_mm`) |
| `urbanpulse_clean.rejected` | Raw bad messages and the reason |
| `urbanpulse_clean.incidents` | Incident reports (appears when an incident is switched on) |
| `urbanpulse_analytics.segment_5min` | 5-minute averages per segment (`window_start` is UTC) |

## Setup

1. Create pull subscription `traffic-dataflow-sub` on topic `traffic-events` (never expire).
2. Compute Engine default service account needs: Dataflow Worker, BigQuery Data Editor, Pub/Sub Editor, Storage Object Admin.
3. In a BigQuery notebook run `!pip install -q "apache-beam[gcp]"`, restart the session, then run `pipeline.py` once. Set `PROJECT` first.
4. The job name is fixed, so do not run it twice while the job is alive.

## Stopping the job (cost control)

Dataflow -> Jobs -> `urbanpulse-stream` -> Stop -> **Drain**. Wait for **Drained** before starting it again. Messages keep collecting in the subscription (7 days) and are processed on the next start.

## Known limitations

- Windows use Pub/Sub arrival time, not `event_time`.
- A duplicate pair that straddles a 1-minute window boundary can slip through.
- `rejected` has no timestamp column.
- Historical batch processing is not built yet.
