# UrbanPulse-Real-Time-Urban-Traffic-Intelligence-Platform
 
> An end-to-end, real-time data pipeline on **Google Cloud** that simulates traffic on 20 roads in Chennai, cleans the stream, stores it in BigQuery, and turns it into congestion, anomaly and incident insights on a live dashboard.
 
| | |
|---|---|
| **Cloud project** | `etl-gcp-practice` |
| **Region** | `asia-south1` |
| **Built by** | A team of three, one part each (see [Team](#team)) |
| **Tech** | Cloud Functions, Pub/Sub, Dataflow (Apache Beam), BigQuery, Looker Studio |
| **Dashboard** | _add your Looker Studio link here_ |
 
---
 
## Table of contents
 
1. [What is UrbanPulse?](#what-is-urbanpulse)
2. [Architecture](#architecture)
3. [How the data flows](#how-the-data-flows)
4. [The three parts](#the-three-parts)
5. [BigQuery datasets and tables](#bigquery-datasets-and-tables)
6. [The simulated data](#the-simulated-data)
7. [Dashboard](#dashboard)
8. [Key results](#key-results)
9. [Running the project](#running-the-project)
10. [Repository structure](#repository-structure)
11. [Cost control](#cost-control)
12. [Known limitations](#known-limitations)
13. [Possible next steps](#possible-next-steps)
14. [Team](#team)
 
---
 
## What is UrbanPulse?
 
Cities collect traffic data from many sources: GPS devices, road sensors and buses. That data arrives constantly, contains mistakes and duplicates, and is only useful if someone can see what it means quickly.
 
UrbanPulse is a working model of that whole journey:
 
1. **Collect:** traffic readings arrive every minute for 20 road segments, from three sources.
2. **Clean:** a streaming pipeline checks every record, rejects bad ones, and removes duplicates.
3. **Analyse:** SQL views label how congested each road is and flag unusual slowdowns.
4. **Show:** a dashboard displays the current state, trends, and roads with active incidents.
 
Because real city data is not freely available, the input is **simulated** with realistic rules (rush hours, rain, incidents). This also makes it easy to test the platform on purpose, for example by injecting bad data or switching an accident on.
 
## Architecture
 
```
┌────────────────────┐   ┌──────────────┐   ┌──────────────────────────────┐
│  PART A: INGESTION │   │              │   │  PART B: PROCESSING          │
│                    │   │   Pub/Sub    │   │                              │
│  Cloud Function    │──►│   topic:     │──►│  Dataflow streaming job      │
│  (traffic          │   │ traffic-     │   │  • parse and validate        │
│   simulator)       │   │  events      │   │  • reject bad records        │
│        ▲           │   │              │   │  • remove duplicates         │
│        │           │   └──────────────┘   │  • 1-min and 5-min windows   │
│  Open-Meteo        │                      └───────────────┬──────────────┘
│  weather API       │                                      │
└────────────────────┘                                      ▼
                                          ┌──────────────────────────────────┐
                                          │            BigQuery              │
                                          │  urbanpulse_raw        (raw copy)│
                                          │  urbanpulse_clean      (clean)   │
                                          │  urbanpulse_analytics  (insights)│
                                          └───────────────┬──────────────────┘
                                                          │
                                          ┌───────────────▼──────────────────┐
                                          │  PART C: ANALYTICS & DASHBOARD   │
                                          │  • congestion levels             │
                                          │  • anomaly detection             │
                                          │  • trends (hour, road, rain)     │
                                          │  • incident view                 │
                                          │  Looker Studio dashboard         │
                                          └──────────────────────────────────┘
```
 
## How the data flows
 
1. **Every minute**, the simulator function generates one reading per road from each of three sources (gps, sensor, bus), fetches the current rainfall for Chennai, and publishes each reading as a JSON message to the Pub/Sub topic `traffic-events`.
2. **The Dataflow job** reads those messages from a subscription, validates each one, and sorts it into one of three outputs: valid readings, rejected records (with the reason), or incident events.
3. **Valid readings** are de-duplicated and written to `urbanpulse_clean.readings`. The same stream is grouped into 5-minute averages per road and written to `urbanpulse_analytics.segment_5min`.
4. **BigQuery views** compare each road with its free-flow speed, look for unusual drops, and summarise trends and incidents.
5. **Looker Studio** reads those views and displays them, refreshing every minute.
 
A sample message from the simulator:
 
```json
{
  "event_id": "b1c5…",
  "source": "gps",
  "segment_id": "CHN-005",
  "event_time": "2026-12-15T06:30:00Z",
  "speed_kmph": 24.3,
  "vehicle_count": 31,
  "lat": 13.085,
  "lon": 80.2101,
  "rain_mm": 0.05
}
```
 
## The three parts
 
### Part A: Ingestion (Cloud Function and Pub/Sub)
 
A Python Cloud Function (`simulate`) that acts as the traffic feed.
 
- Covers **20 road segments** (`CHN-001` to `CHN-020`), each with coordinates and a free-flow speed.
- Produces **3 readings per road per minute**, from `gps`, `sensor` and `bus`.
- Slows traffic by **time of day** (IST): rush hour 08:00–11:00 and 17:00–21:00 at ×0.55, daytime 11:00–17:00 at ×0.75, other hours at ×0.95.
- Reads **live rainfall** from the Open-Meteo API. Rain slows traffic by ×0.8. If the weather call fails, `rain_mm` is `null`.
- Slows **bus readings** by a further 15% and adds random noise of ±15%.
- Can switch on an **incident** on any road by setting the environment variable `INCIDENT_SEGMENT`. That road is slowed to a quarter of its speed and an incident event is published.
- **Injects deliberately bad data** (about 3% of readings): negative speeds, missing road IDs and duplicate messages. This exists to test the validation in Part B.
 
### Part B: Processing and data quality (Dataflow)
 
An Apache Beam streaming pipeline (job name `urbanpulse-stream`) running on Dataflow.
 
- **Validates** each message: it must be valid JSON, have a correctly formatted timestamp, have an event ID and road ID, and a speed between 0 and 150 km/h.
- **Routes** messages to three outputs: valid readings, rejected records (stored with the reason they failed) and incident events.
- **De-duplicates** valid readings by `event_id` within 1-minute windows.
- **Aggregates** readings into 5-minute averages per road (speed, vehicle count, number of readings).
- **Writes** to BigQuery: `readings`, `segment_5min`, `rejected` and `incidents`.
 
### Part C: Analytics and dashboard (BigQuery and Looker Studio)
 
Four SQL views and a two-page dashboard. Full details are in the Part C README (see [Repository structure](#repository-structure)).
 
| View | What it does |
|---|---|
| `segment_congestion` | Divides each road's speed by its free-flow speed (the *speed ratio*) and labels it **free** (≥ 0.80), **moderate** (≥ 0.50), **heavy** (≥ 0.30) or **severe** |
| `segment_anomalies` | Compares each road with the city median in the same 5-minute window and flags roads below 75% of it, so time of day and rain cancel out and only road-specific problems stand out |
| `hourly_trends` | Averages speed by hour, road and rain status (`rain`, `dry`, `unknown`) |
| `incident_summary` | Lists roads with incidents, marks them *active* if seen in the last 15 minutes, and adds each road's latest congestion state |
 
## BigQuery datasets and tables
 
| Dataset | Table / view | Owner | Description |
|---|---|---|---|
| `urbanpulse_raw` | `events` | B | Untouched raw copy of every message (one text column) |
| `urbanpulse_clean` | `readings` | B | Valid, de-duplicated readings |
| `urbanpulse_clean` | `rejected` | B | Bad records and the reason they were rejected |
| `urbanpulse_clean` | `incidents` | B / C | Incident events. Created empty by Part C so the incident view can be tested early |
| `urbanpulse_clean` | `segments` | A / B | Road reference table: road ID, latitude, longitude, free-flow speed |
| `urbanpulse_analytics` | `segment_5min` | B | 5-minute average speed and traffic per road |
| `urbanpulse_analytics` | `segment_congestion` | C | View: congestion labels |
| `urbanpulse_analytics` | `segment_anomalies` | C | View: unusual slowdowns |
| `urbanpulse_analytics` | `hourly_trends` | C | View: trends by hour, road and rain |
| `urbanpulse_analytics` | `incident_summary` | C | View: roads with incidents |
 
All timestamps are stored in **UTC** and converted to **IST** (UTC+5:30) for display.
 
## The simulated data
 
| Aspect | Behaviour |
|---|---|
| Roads | 20 segments around Chennai |
| Frequency | 3 readings per road per minute (60 per minute in total) |
| Sources | `gps`, `sensor`, `bus` (bus readings are about 15% slower) |
| Time of day | Rush hour ×0.55, daytime ×0.75, other ×0.95 |
| Rain | ×0.8 slower. One city-wide value, the same for every road |
| Incident | ×0.25 on one chosen road |
| Bad data | About 3% of readings are deliberately faulty to test validation |
 
Because the same slowdown applies to every road, the roads look very similar to each other. A road only stands out when an incident is switched on.
 
## Dashboard
 
A Looker Studio report with two pages.
 
**Page 1, Overview**
- Road filter (drop-down) that updates every chart
- Average speed vs free flow over time (line chart, in IST)
- Speed vs free flow for each of the 20 roads (bar chart)
- Congestion levels (donut chart)
- Unusual slowdowns (table, from the anomaly view)
 
**Page 2, Trends and incidents**
- Speed vs free flow by hour of day (column chart)
- Speed vs free flow, rain vs dry (column chart)
- Roads with incidents (table)
 
_Add screenshots here, for example:_
 
```
![Overview](docs/images/dashboard-overview.png)
![Trends and incidents](docs/images/dashboard-trends.png)
```
 
## Key results
 
From a captured snapshot of about 3.5 hours (15 Dec 2026, 10:57 to 14:19 IST):
 
- **11,862 valid readings** across 20 roads and 820 five-minute windows.
- **Congestion:** 97.6% of windows were *moderate* and 2.4% *heavy*. The heavy ones were the end of the morning rush hour. Speeds were steady at about 57% of free-flow speed for the rest of the day.
- **Anomalies:** none flagged, which is correct, because no incident was switched on. Normal variation between roads stayed within about 8% of the city median, well inside the 25% threshold.
- **Rain:** it rained for the entire snapshot, so there was no dry period to compare against. The 179 readings with a failed weather call are labelled *unknown*, not *dry*.
- **Incident handling** was tested with a temporary test row, and the incident view and dashboard table picked it up as *active*.
 
## Running the project
 
> This is a high-level summary. Each part has its own details and settings.
 
**Prerequisites**
- A Google Cloud project with billing enabled and the Pub/Sub, Cloud Functions, Dataflow and BigQuery APIs turned on.
- BigQuery datasets `urbanpulse_raw`, `urbanpulse_clean` and `urbanpulse_analytics` in `asia-south1`, with the tables above.
- A Cloud Storage bucket for Dataflow temporary files (the pipeline expects `gs://<project-id>-raw`).
 
**Steps**
 
1. **Part A:** deploy the simulator as an HTTP Cloud Function with the environment variable `PROJECT_ID`, and make sure the Pub/Sub topic `traffic-events` exists. Arrange for the function to be called every minute.
2. **Part B:** set `PROJECT` in `pipeline.py` to your project ID, make sure the subscription `traffic-dataflow-sub` exists on the topic, and run the script to start the streaming job.
3. **Part C:** run the SQL for the four views in BigQuery (in the order: `segment_congestion`, `segment_anomalies`, `hourly_trends`, `incident_summary`) and connect Looker Studio to them.
4. **To demo an incident:** set `INCIDENT_SEGMENT` on the function to a road ID (for example `CHN-005`). After about 10 minutes, the road should show as *severe* with an active incident on the dashboard.
5. **When finished:** drain the Dataflow job and stop whatever triggers the function (see below).
 
## Repository structure
 
_Adjust the names to match your repo._
 
```
urbanpulse/
├── README.md                  # this file (project summary)
├── part-a-ingestion/
│   ├── main.py                # Cloud Function: traffic simulator
│   └── README.md
├── part-b-processing/
│   ├── pipeline.py            # Dataflow streaming pipeline
│   └── README.md
├── part-c-analytics/
│   ├── README.md              # detailed analytics and dashboard docs
│   └── sql/                   # the four views
└── docs/
    └── images/                # dashboard screenshots
```
 
## Cost control
 
Streaming jobs keep running (and costing money) until stopped, so:
 
- The Dataflow job is configured with a small footprint: one `e2-standard-2` worker maximum.
- **Drain** the Dataflow job when you are not demoing. A drained job finishes its in-flight data and stops.
- **Stop the trigger** that calls the simulator when not in use.
- The BigQuery views are very small, and each dashboard query processes well under 1 MB.
- Because the job is usually stopped, BigQuery holds a **fixed snapshot** of data until the job is restarted before a demo.
 
## Known limitations
 
- **The data is simulated**, so roads behave almost identically until an incident is switched on.
- **Rain vs dry** can only be compared when data from both a dry and a rainy period exists.
- **Thresholds are hand-set** for the simulator (congestion labels and the 75% anomaly limit) and would need tuning for real data.
- **The anomaly check compares roads with each other**, so an event that slows the whole city at once would not be flagged.
- **A rare duplicate can still get through** at a 1-minute window boundary, because de-duplication works within windows.
- **The dashboard uses a single-worker pipeline**, which is fine for 60 messages a minute but would need scaling for real city volumes.
 
## Possible next steps
 
- Replace the simulator with real traffic feeds.
- Compare each road with its own history by hour and weekday, once several days of data exist.
- Send an alert (email or chat message) when an incident becomes active.
- Add a map visualisation using the stored latitude and longitude.
- Deploy the infrastructure with Terraform so the whole platform can be recreated with one command.
- Schedule the Dataflow start and drain automatically around working hours.
 
## Team
 
| Part | Role | Responsibility |
|---|---|---|
| **A** | Ingestion | Traffic simulator and Pub/Sub |
| **B** | Processing and data quality | Dataflow pipeline, validation, de-duplication, clean tables |
| **C** | Analytics and dashboard | BigQuery views, congestion and anomaly logic, Looker Studio dashboard |
 
_Replace the part letters with names or GitHub handles if you like._
 
