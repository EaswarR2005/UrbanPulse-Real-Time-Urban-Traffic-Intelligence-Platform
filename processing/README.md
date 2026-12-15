# UrbanPulse: Processing Layer

This layer cleans the raw traffic stream and produces analytics-ready tables. It is built with Apache Beam (Python) and runs on Google Cloud Dataflow in region `asia-south1`.

**Owner:** Member B (processing and data quality)
**Input from:** Member A (ingestion layer)
**Output used by:** Member C (BigQuery analytics and dashboard)

---

## 1. Where this layer fits

```mermaid
flowchart LR
    SIM["Simulator<br/>(Member A)"] --> TOPIC["Pub/Sub topic<br/>traffic-events"]
    WEATHER["Open-Meteo<br/>rain API"] --> SIM

    TOPIC --> RAWSUB["traffic-raw-bq<br/>(Member A)"]
    RAWSUB --> RAW[("urbanpulse_raw.events<br/>untouched copy")]

    TOPIC --> DFSUB["traffic-dataflow-sub<br/>(Member B)"]
    DFSUB --> JOB["Dataflow job<br/>urbanpulse-stream"]

    JOB --> R[("clean.readings")]
    JOB --> REJ[("clean.rejected")]
    JOB --> INC[("clean.incidents")]
    JOB --> S5[("analytics.segment_5min")]

    R --> C["Analytics and dashboard<br/>(Member C)"]
    S5 --> C
    INC --> C
```

Each subscription gets its own copy of every message, so our pipeline never interferes with Member A's raw storage.

---

## 2. What the pipeline does

```mermaid
flowchart TD
    A["Read message from<br/>traffic-dataflow-sub"] --> B{"Valid JSON, valid<br/>event_time, has event_id<br/>and segment_id?"}
    B -- No --> REJ[("rejected<br/>raw message + reason")]
    B -- Yes --> C{"source = incident?"}
    C -- Yes --> INC[("incidents")]
    C -- No --> D{"Speed between<br/>0 and 150 km/h?"}
    D -- No --> REJ
    D -- Yes --> E["1-minute window<br/>group by event_id<br/>keep one copy"]
    E --> F[("readings")]
    E --> G["5-minute window<br/>group by segment_id<br/>average speed and count"]
    G --> H[("segment_5min")]
```

| Step | Plain explanation |
|---|---|
| Validate | Every message is checked. Broken or impossible records are not dropped silently; they go to `rejected` with the reason. |
| Split | Incident messages are sent to their own table. |
| Deduplicate | Messages with the same `event_id` inside a 1-minute window are reduced to one. |
| Aggregate | For each road, the average speed and vehicle count are calculated per 5-minute window. |

---

## 3. Output tables

| Table | Contents |
|---|---|
| `urbanpulse_clean.readings` | Valid, deduplicated readings: `event_id`, `source`, `segment_id`, `event_time`, `speed_kmph`, `vehicle_count`, `rain_mm` |
| `urbanpulse_clean.rejected` | `raw` (original message) and `reason` |
| `urbanpulse_clean.incidents` | `event_id`, `segment_id`, `event_time`, `incident_type`. Created only when the first incident arrives. |
| `urbanpulse_analytics.segment_5min` | `segment_id`, `window_start` (UTC), `avg_speed_kmph`, `avg_vehicle_count`, `readings` |

The pipeline creates these tables itself on the first write (`CREATE_IF_NEEDED`). The datasets must already exist.

---

## 4. Setup steps (what we did, in order)

```mermaid
flowchart TD
    S1["1. Create pull subscription<br/>traffic-dataflow-sub"] --> S2["2. Grant roles to the Compute Engine<br/>default service account"]
    S2 --> S3["3. Open a BigQuery notebook<br/>and install Apache Beam"]
    S3 --> S4["4. Paste and run pipeline.py once"]
    S4 --> S5["5. Wait for the Dataflow job<br/>to show Running"]
    S5 --> S6["6. Check the output tables"]
    S6 --> S7["7. Drain the job"]
    S7 --> S8["8. Hand over to Member C"]
```

### Step 1: Create the subscription
Pub/Sub -> Subscriptions -> Create subscription.
- ID: `traffic-dataflow-sub`
- Topic: `traffic-events`
- Delivery type: Pull
- Expiration: Never expire

### Step 2: Grant roles
The Dataflow workers run as the Compute Engine default service account (`<number>-compute@developer.gserviceaccount.com`). It needs:

| Role | Why |
|---|---|
| Dataflow Worker | Run as a Dataflow worker |
| Pub/Sub Editor | Read from `traffic-dataflow-sub` |
| BigQuery Data Editor | Write to the output tables |
| Storage Object Admin | Use the bucket for temp and staging files |

Changing IAM needs the Owner or Project IAM Admin role. The Editor role is not enough, so the Owner (Member A) added these.

### Step 3: Notebook and Beam
In BigQuery Studio, create a notebook and run:

```python
!pip install -q "apache-beam[gcp]"
```

Restart the session, then check the install:

```python
import apache_beam
print(apache_beam.__version__)   # we used 2.78.0
```

The red "dependency conflict" messages from pip are warnings about unrelated notebook packages and can be ignored.

### Step 4: Run the pipeline
Open `pipeline.py`, set `PROJECT = "etl-gcp-practice"`, and run it in one notebook cell. It uses `save_main_session=True` so the Dataflow workers can see the functions defined in the notebook.

Run it only once. The job name `urbanpulse-stream` is fixed, so a second run while the job is alive gives a "job already exists" error.

### Step 5: Confirm the job is running
Dataflow -> Jobs -> `urbanpulse-stream`. The status should be **Running**. On the Job graph, the **Read** step should show elements being added. The yellow `httplib2 transport` warnings in the logs are harmless.

A streaming job never finishes by itself. It runs until it is drained.

### Step 6: Check the tables
Tables appear only when the first rows reach them, so give it a few minutes. `segment_5min` appears last because a 5-minute window must close first.

```sql
-- Clean readings arriving?
SELECT COUNT(*) AS rows_count, MAX(event_time) AS latest
FROM `etl-gcp-practice.urbanpulse_clean.readings`;

-- What was rejected?
SELECT reason, COUNT(*) AS n
FROM `etl-gcp-practice.urbanpulse_clean.rejected`
GROUP BY reason;

-- 5-minute averages
SELECT *
FROM `etl-gcp-practice.urbanpulse_analytics.segment_5min`
ORDER BY window_start DESC
LIMIT 20;

-- Duplicates (expect no rows)
SELECT event_id, COUNT(*) AS c
FROM `etl-gcp-practice.urbanpulse_clean.readings`
GROUP BY event_id
HAVING c > 1;
```

Our result: all tables were created and filled, and the duplicate check returned no rows.

### Step 7: Drain the job (cost control)
Dataflow -> Jobs -> `urbanpulse-stream` -> **Stop** -> **Drain** -> Stop job.

Drain makes the job finish the messages it already has and close its open windows before stopping, so no data is lost. It usually takes several minutes. Wait for the status **Drained** before starting the job again under the same name.

---

## 5. What happens when the job is stopped

```mermaid
flowchart LR
    SIM["Simulator keeps publishing"] --> TOPIC["traffic-events"]
    TOPIC --> RAW[("raw.events<br/>keeps filling")]
    TOPIC --> SUB["traffic-dataflow-sub<br/>keeps messages for 7 days"]
    SUB -. "job stopped" .-> X["No cleaning,<br/>clean tables stop growing"]
    SUB -- "job restarted" --> CATCH["Backlog is processed,<br/>gap is filled"]
```

Stopping the job does not stop the data. Existing rows stay in BigQuery. To refresh the tables, run `pipeline.py` again and the job catches up from the subscription.

---

## 6. Data notes

- The traffic data is simulated by Member A: 3 sources (gps, sensor, bus) for each of 20 Chennai road segments, every minute.
- About 3% of readings are deliberately bad (negative speed, missing `segment_id`, or duplicate). Negative speeds and missing IDs end up in `rejected`; duplicates are removed by the dedup step.
- `rain_mm` is a single city-wide value from the Open-Meteo API, added by the simulator. The pipeline only carries it through. It is `NULL` when the weather call fails.
- `window_start` in `segment_5min` is in UTC. Chennai is UTC+5:30.

---

## 7. Known limitations

- Windows use Pub/Sub arrival time, not `event_time`. This will matter for historical data.
- A duplicate pair that falls on opposite sides of a 1-minute window boundary can slip through.
- `rejected` has no timestamp column.
- `incidents` does not exist until an incident is switched on (`INCIDENT_SEGMENT` in Member A's function).

## 8. Next step

Batch processing of historical data, once Member A finishes the backfill. It will need event-time windows and past weather data (Open-Meteo has a free historical API).
