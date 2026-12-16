[README.md](https://github.com/user-attachments/files/36415442/README.md)
# UrbanPulse: Analytics & Dashboard

> BigQuery analytics layer and Looker Studio dashboard for **UrbanPulse**, a real-time urban traffic data platform on Google Cloud, built around 20 simulated road segments in Chennai.

This folder documents **Part C** of the project: congestion logic, anomaly detection, trend analysis, the incident view, and the dashboard. It sits on top of the ingestion work (Part A) and the Dataflow processing work (Part B).

| | |
|---|---|
| **Google Cloud project** | `etl-gcp-practice` |
| **Region** | `asia-south1` |
| **Dataset for this part** | `urbanpulse_analytics` |
| **Dashboard tool** | Looker Studio (formerly Data Studio) |
| **Dashboard link** | _add your Looker Studio share link here_ |

---

## Table of contents

1. [Project overview](#1-project-overview)
2. [Where this part fits](#2-where-this-part-fits)
3. [Inputs I depend on](#3-inputs-i-depend-on)
4. [What I built](#4-what-i-built)
5. [The logic, explained](#5-the-logic-explained)
6. [SQL for every view](#6-sql-for-every-view)
7. [Dashboard](#7-dashboard)
8. [How to reproduce this](#8-how-to-reproduce-this)
9. [Results from the data snapshot](#9-results-from-the-data-snapshot)
10. [Testing and validation](#10-testing-and-validation)
11. [Known limitations](#11-known-limitations)
12. [Demo-day checklist](#12-demo-day-checklist)
13. [Cost notes](#13-cost-notes)
14. [Team](#14-team)

---

## 1. Project overview

UrbanPulse simulates a city traffic feed and turns it into something a city operator could actually use:

1. **A simulator** publishes a traffic reading for every road, from three different sources, every minute.
2. **A streaming pipeline** validates and de-duplicates those readings and writes clean tables to BigQuery.
3. **An analytics layer and dashboard** (this part) labels congestion, flags unusual slowdowns, shows trends, and lists roads with incidents.

## 2. Where this part fits

```
 Part A                    Part B                         Part C (this folder)
 ───────                   ───────                        ────────────────────
 Cloud Function            Dataflow streaming job         BigQuery views
 (simulator)      ──►      (validate, de-duplicate,  ──►  (congestion, anomalies,
 publishes to              5-minute windows)               trends, incidents)
 Pub/Sub                                                          │
 every minute              BigQuery clean tables                  ▼
                                                           Looker Studio dashboard
```

## 3. Inputs I depend on

These tables are produced by Part B and Part A. I only read from them and never change them, apart from creating the empty `incidents` table described below.

| Table | Dataset | Description |
|---|---|---|
| `readings` | `urbanpulse_clean` | Valid, de-duplicated readings: `event_id`, `source` (gps / sensor / bus), `segment_id`, `event_time` (UTC), `speed_kmph`, `vehicle_count`, `rain_mm` (NULL if the weather call failed) |
| `segment_5min` | `urbanpulse_analytics` | 5-minute averages per road: `segment_id`, `window_start` (UTC), `avg_speed_kmph`, `avg_vehicle_count`, `readings` |
| `segments` | `urbanpulse_clean` | Road reference table: `segment_id`, `lat`, `lon`, `free_flow_kmph` for CHN-001 to CHN-020 |
| `incidents` | `urbanpulse_clean` | `event_id`, `segment_id`, `event_time`, `incident_type`. Only filled when an incident is switched on in the simulator |
| `rejected` | `urbanpulse_clean` | Bad records, used for data-quality checks only (not used by this part) |

> **About `incidents`:** the table does not exist until the pipeline receives its first incident event. I created it empty, with exactly the same four columns and types as the Dataflow pipeline writes, so the incident view can be built and tested ahead of time. The pipeline simply appends to it.

### Facts about the data that shaped the design

- The data is **simulated**: 3 sources × 20 roads × 1 reading per minute.
- Bus readings are about 15% slower than gps and sensor readings.
- The simulator slows traffic by time of day (IST = UTC+5:30): peak 08:00–11:00 and 17:00–21:00 (×0.55), daytime 11:00–17:00 (×0.75), other hours (×0.95). Rain applies ×0.8 and an incident ×0.25.
- `rain_mm` is a single city-wide value, identical for all roads at a given moment.
- All timestamps are stored in **UTC** and converted to **IST** for display.

## 4. What I built

Four BigQuery views in `urbanpulse_analytics`, one new table in `urbanpulse_clean`, and a two-page Looker Studio dashboard.

| Object | Type | Purpose |
|---|---|---|
| `segment_congestion` | View | Compares each road's 5-minute speed with its free-flow speed and labels it free / moderate / heavy / severe |
| `segment_anomalies` | View | Flags roads that are unusually slow compared with the rest of the city at the same moment |
| `hourly_trends` | View | Speed by hour, by road and by rain status |
| `incident_summary` | View | One row per road with an incident, whether it is active, and its latest traffic state |
| `incidents` | Table (`urbanpulse_clean`) | Empty table with the pipeline's schema, so incident logic can be built and tested |

**Why views and not tables?** A view re-runs its query every time it is read, so the dashboard updates automatically when the pipeline adds new data. There is nothing to schedule or refresh in BigQuery. At this data size the cost is negligible (each query processes well under 1 MB).

## 5. The logic, explained

### 5.1 Congestion

```
speed_ratio = avg_speed_kmph / free_flow_kmph
```

A ratio of 1.0 means the road is moving at its normal free-flow speed. Using a ratio instead of raw km/h makes roads with different speed limits comparable.

| Speed ratio | Label | What it typically corresponds to |
|---|---|---|
| ≥ 0.80 | **free** | Night or quiet hours |
| 0.50 to < 0.80 | **moderate** | Daytime, or daytime with rain |
| 0.30 to < 0.50 | **heavy** | Rush hour |
| < 0.30 | **severe** | Incident |

The thresholds were chosen by working backwards from the simulator's slowdown factors (see section 3), so that normal daytime traffic in the rain is not labelled "heavy" by default.

### 5.2 Anomalies

The anomaly check compares a road with **all other roads in the same 5-minute window**:

```
vs_city    = road speed_ratio / median speed_ratio of all roads in that window
is_anomaly = vs_city < 0.75
```

Why this approach:

- Time of day and rain slow down **every** road at once, so they cancel out when comparing a road to the city median.
- Only a problem specific to one road, such as an incident, pushes `vs_city` down.
- Normal random noise in the data keeps `vs_city` within roughly 0.92 to 1.07, so a threshold of 0.75 leaves a wide margin and gives no false alarms.
- Windows with fewer than 5 readings are skipped, because averages from very few readings are noisy.

### 5.3 Trends

`hourly_trends` aggregates the raw `readings` by **road × hour × rain status**. Rain status is derived as:

| `rain_status` | Rule |
|---|---|
| `rain` | `rain_mm > 0` |
| `dry` | `rain_mm = 0` |
| `unknown` | `rain_mm IS NULL` (the weather call failed) |

`unknown` is deliberately **not** treated as dry. When the weather call fails, the simulator skips the rain slowdown, so those readings look faster than rainy ones even though they say nothing about dry weather.

### 5.4 Incidents

An incident is **active** if its latest event is less than 15 minutes old. While an incident is switched on, the simulator sends an event for it every minute, so a 15-minute gap means it has ended. For each road with an incident, the view also joins the road's most recent congestion state and coordinates.

## 6. SQL for every view

Replace `etl-gcp-practice` with your own project ID if you run this elsewhere. Run these in order, because later views depend on earlier ones.

### 6.1 `segment_congestion`

```sql
CREATE OR REPLACE VIEW `etl-gcp-practice.urbanpulse_analytics.segment_congestion` AS
SELECT
  s.segment_id,
  s.window_start,
  DATETIME(s.window_start, 'Asia/Kolkata') AS window_start_ist,
  s.avg_speed_kmph,
  f.free_flow_kmph,
  SAFE_DIVIDE(s.avg_speed_kmph, f.free_flow_kmph) AS speed_ratio,
  CASE
    WHEN SAFE_DIVIDE(s.avg_speed_kmph, f.free_flow_kmph) >= 0.80 THEN 'free'
    WHEN SAFE_DIVIDE(s.avg_speed_kmph, f.free_flow_kmph) >= 0.50 THEN 'moderate'
    WHEN SAFE_DIVIDE(s.avg_speed_kmph, f.free_flow_kmph) >= 0.30 THEN 'heavy'
    ELSE 'severe'
  END AS congestion_level,
  s.avg_vehicle_count,
  s.readings,
  f.lat,
  f.lon
FROM `etl-gcp-practice.urbanpulse_analytics.segment_5min` AS s
JOIN `etl-gcp-practice.urbanpulse_clean.segments` AS f
  USING (segment_id);
```

### 6.2 `segment_anomalies`

```sql
CREATE OR REPLACE VIEW `etl-gcp-practice.urbanpulse_analytics.segment_anomalies` AS
WITH base AS (
  SELECT
    *,
    PERCENTILE_CONT(speed_ratio, 0.5) OVER (PARTITION BY window_start) AS city_median_ratio
  FROM `etl-gcp-practice.urbanpulse_analytics.segment_congestion`
  WHERE readings >= 5
)
SELECT
  segment_id,
  window_start,
  window_start_ist,
  avg_speed_kmph,
  speed_ratio,
  city_median_ratio,
  SAFE_DIVIDE(speed_ratio, city_median_ratio) AS vs_city,
  SAFE_DIVIDE(speed_ratio, city_median_ratio) < 0.75 AS is_anomaly,
  congestion_level,
  lat,
  lon
FROM base;
```

### 6.3 `hourly_trends`

```sql
CREATE OR REPLACE VIEW `etl-gcp-practice.urbanpulse_analytics.hourly_trends` AS
SELECT
  r.segment_id,
  TIMESTAMP_TRUNC(r.event_time, HOUR) AS hour_utc,
  DATETIME(TIMESTAMP_TRUNC(r.event_time, HOUR), 'Asia/Kolkata') AS hour_ist,
  EXTRACT(HOUR FROM DATETIME(r.event_time, 'Asia/Kolkata')) AS ist_hour_of_day,
  CASE
    WHEN r.rain_mm IS NULL THEN 'unknown'
    WHEN r.rain_mm > 0 THEN 'rain'
    ELSE 'dry'
  END AS rain_status,
  ROUND(AVG(r.speed_kmph), 1) AS avg_speed_kmph,
  ROUND(AVG(SAFE_DIVIDE(r.speed_kmph, s.free_flow_kmph)), 3) AS speed_ratio,
  ROUND(AVG(r.vehicle_count), 1) AS avg_vehicle_count,
  COUNT(*) AS readings
FROM `etl-gcp-practice.urbanpulse_clean.readings` AS r
JOIN `etl-gcp-practice.urbanpulse_clean.segments` AS s
  USING (segment_id)
GROUP BY segment_id, hour_utc, hour_ist, ist_hour_of_day, rain_status;
```

### 6.4 `incidents` table and `incident_summary`

Create the empty table first. This is safe to run even if the pipeline has already created it.

```sql
CREATE TABLE IF NOT EXISTS `etl-gcp-practice.urbanpulse_clean.incidents` (
  event_id      STRING,
  segment_id    STRING,
  event_time    TIMESTAMP,
  incident_type STRING
);
```

Then the view:

```sql
CREATE OR REPLACE VIEW `etl-gcp-practice.urbanpulse_analytics.incident_summary` AS
WITH inc AS (
  SELECT
    segment_id,
    incident_type,
    MIN(event_time) AS first_seen,
    MAX(event_time) AS last_seen,
    COUNT(DISTINCT event_id) AS reports
  FROM `etl-gcp-practice.urbanpulse_clean.incidents`
  GROUP BY segment_id, incident_type
),
latest AS (
  SELECT *
  FROM `etl-gcp-practice.urbanpulse_analytics.segment_congestion`
  QUALIFY ROW_NUMBER() OVER (PARTITION BY segment_id ORDER BY window_start DESC) = 1
)
SELECT
  i.segment_id,
  i.incident_type,
  DATETIME(i.first_seen, 'Asia/Kolkata') AS first_seen_ist,
  DATETIME(i.last_seen, 'Asia/Kolkata') AS last_seen_ist,
  i.reports,
  i.last_seen >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 15 MINUTE) AS is_active,
  l.avg_speed_kmph AS latest_speed_kmph,
  l.speed_ratio AS latest_speed_ratio,
  l.congestion_level AS latest_congestion_level,
  l.lat,
  l.lon
FROM inc AS i
LEFT JOIN latest AS l
  USING (segment_id);
```

## 7. Dashboard

The Looker Studio report reads directly from the four views above. Every data source is set to a **data freshness of 1 minute**, so new data shows up quickly during a live demo.

### Page 1: Overview

| Component | Data source | Setup |
|---|---|---|
| Road filter (drop-down) | `segment_congestion` | Control field `segment_id`. Filters every chart on the page |
| Record count scorecard | `segment_congestion` | Number of 5-minute windows (820 in the snapshot) |
| **Average speed vs free flow** (line chart) | `segment_congestion` | X: `window_start_ist`, Y: `speed_ratio` (average). Missing data set to linear interpolation, gradient off, Y axis 0.3 to 0.8 |
| **Speed vs free flow, by road** (bar chart) | `segment_congestion` | Dimension `segment_id`, metric `speed_ratio` (average), all 20 bars shown |
| **Congestion levels** (donut chart) | `segment_congestion` | Dimension `congestion_level`, metric Record Count |
| **Unusual slowdowns** (table) | `segment_anomalies` | Filter: include `is_anomaly = true`. Shows `segment_id`, `window_start_ist`, `vs_city`, `avg_speed_kmph` |

### Page 2: Trends & incidents

| Component | Data source | Setup |
|---|---|---|
| **Speed vs free flow, by hour of day (IST)** | `hourly_trends` | Dimension `ist_hour_of_day` (sorted ascending), metric `weighted_speed_ratio` |
| **Speed vs free flow, rain vs dry** | `hourly_trends` | Dimension `rain_status`, metric `weighted_speed_ratio`, filter: exclude `rain_status = unknown` |
| **Roads with incidents** (table) | `incident_summary` | Shows `segment_id`, `incident_type`, `is_active`, `last_seen_ist`, `latest_congestion_level`, `latest_speed_kmph` |

### Calculated field: `weighted_speed_ratio`

The `hourly_trends` view has several rows for the same road and hour when that hour contains more than one rain status. Looker Studio's plain average would treat a row built from 3,400 readings the same as a row built from 120. This field weights each row by its number of readings, which gives the correct average:

```
SUM(speed_ratio * readings) / SUM(readings)
```

It is defined on the `hourly_trends` data source in Looker Studio.

### Screenshots

_Add screenshots of the dashboard here, for example:_

```
![Overview page](docs/images/dashboard-overview.png)
![Trends and incidents page](docs/images/dashboard-trends.png)
```

## 8. How to reproduce this

**Prerequisites**

- Parts A and B have run at least once, so `readings`, `segment_5min` and `segments` exist and contain data.
- You have BigQuery access to the project and permission to create views in `urbanpulse_analytics`.
- You have a Google account with access to Looker Studio.

**Steps**

1. Open the Google Cloud console, then **BigQuery → BigQuery Studio**, and check that the project selector shows `etl-gcp-practice`.
2. Run the SQL from [section 6](#6-sql-for-every-view) in order: `segment_congestion`, `segment_anomalies`, `hourly_trends`, the `incidents` table, then `incident_summary`.
3. Check that the views work (see [section 10](#10-testing-and-validation)).
4. Go to [lookerstudio.google.com](https://lookerstudio.google.com), choose **Create → Report**, and select the **BigQuery** connector.
5. Add the four views as data sources: `segment_congestion`, `segment_anomalies`, `hourly_trends`, `incident_summary`.
6. Build the charts as described in [section 7](#7-dashboard), and add the `weighted_speed_ratio` calculated field to `hourly_trends`.
7. Under **Resource → Manage added data sources**, set **Data freshness** to **1 minute** for all four sources.
8. Share the report with your teammates (**Share** button, top right).

> **Tip:** by default, a Looker Studio report reads BigQuery with the **owner's** credentials, so viewers do not need their own BigQuery permissions.

## 9. Results from the data snapshot

The dashboard was built and checked against a fixed snapshot, because the Dataflow job had been drained to save cost.

| Measure | Value |
|---|---|
| Time covered | 15 Dec 2026, 05:27 to 08:49 UTC (about 10:57 to 14:19 IST) |
| Roads | 20 |
| Total valid readings | 11,862 |
| Readings with rain (`rain_mm > 0`) | 11,683 |
| Readings with unknown rain (`NULL`) | 179 |
| Readings with no rain (`rain_mm = 0`) | 0 |
| 5-minute windows | 820 (20 roads × about 41 windows) |
| Anomalies flagged | 0 |
| Incidents | 0 |

What the data showed:

- **Congestion:** 97.6% of windows were *moderate* and 2.4% *heavy*. The heavy windows are the 10:00 IST hour, the tail end of the morning peak (average speed ratio about 0.42). From 11:00 to 14:00 IST, the ratio was steady at about 0.57. There were no *free* or *severe* windows.
- **Roads are almost identical.** The simulator applies the same slowdown to every road, so the road-by-road chart is nearly flat. This is a property of the simulated data, not a bug.
- **Anomalies:** 0, which is correct. Every road stayed within about 0.92 to 1.07 of the city median, comfortably above the 0.75 threshold.
- **Rain comparison:** it rained during the whole snapshot, so there was no dry data to compare against. The rain chart shows a single bar and will show a second one once data from a dry period exists.
- **Incidents:** none in the snapshot. The incident table is empty until one is switched on (see section 10).

## 10. Testing and validation

### Quick health check of all views

```sql
SELECT 'segment_congestion' AS view_name, COUNT(*) AS row_count
FROM `etl-gcp-practice.urbanpulse_analytics.segment_congestion`
UNION ALL
SELECT 'segment_anomalies', COUNT(*)
FROM `etl-gcp-practice.urbanpulse_analytics.segment_anomalies`
UNION ALL
SELECT 'hourly_trends', COUNT(*)
FROM `etl-gcp-practice.urbanpulse_analytics.hourly_trends`
UNION ALL
SELECT 'incident_summary', COUNT(*)
FROM `etl-gcp-practice.urbanpulse_analytics.incident_summary`;
```

For the snapshot above, the expected counts are **820, 820, 200 and 0**.

### Consistency checks done

- The reading counts in `hourly_trends` (rain 11,683 + unknown 179) add up to 11,862, which matches `readings`, so the join to `segments` loses no rows.
- `segment_anomalies` returned 820 windows, none flagged, with `vs_city` between 0.92 and 1.07.

### Testing the incident view with a fake incident

The snapshot has no incidents, so the incident view was tested by inserting a single labelled row, then removing it:

```sql
-- Insert one test incident
INSERT INTO `etl-gcp-practice.urbanpulse_clean.incidents`
  (event_id, segment_id, event_time, incident_type)
VALUES ('TEST-001', 'CHN-005', CURRENT_TIMESTAMP(), 'accident');

-- Check it appears (is_active should be true)
SELECT * FROM `etl-gcp-practice.urbanpulse_analytics.incident_summary`;

-- Remove it again
DELETE FROM `etl-gcp-practice.urbanpulse_clean.incidents`
WHERE event_id = 'TEST-001';
```

> **Warning:** always keep the `WHERE` clause on the `DELETE`. Without it, every row in the table would be removed. Only run this test while the pipeline is stopped or you are sure that no real incident data is being written.

## 11. Known limitations

- **Simulated data.** Real traffic would show differences between roads that the simulator does not produce, so the dashboard looks flat until an incident is switched on.
- **Fixed thresholds.** Congestion labels (0.80 / 0.50 / 0.30) and the anomaly threshold (0.75) are set by hand based on the simulator's behaviour. Real data would need them tuned.
- **Anomaly logic only catches road-specific drops.** A city-wide event (for example a flood that slows every road) is invisible to it, because the comparison is against the city median. A comparison against each road's own history would need more days of data than the snapshot holds.
- **Rain vs dry** cannot be shown until a dry period is captured.
- **`incident_summary` merges repeated incidents.** If the same road has the same incident type twice at different times, they appear as one row. This is acceptable for a demo.
- **Averages of averages.** Congestion is calculated from Part B's 5-minute averages, so a rare duplicate that slips through at a window boundary can slightly affect a window's average.
- **Partial hours.** The first and last hours of any snapshot (10:00 and 14:00 IST here) contain fewer readings and should not be over-interpreted.

## 12. Demo-day checklist

Coordinate these steps with Parts A and B.

1. **Part B:** restart the Dataflow job (`urbanpulse-stream`). It takes a few minutes to start.
2. **Part A:** confirm the simulator is publishing every minute.
3. After about 10 minutes, confirm that data is flowing:
   ```sql
   SELECT MAX(event_time) AS latest_utc, COUNT(*) AS total_rows
   FROM `etl-gcp-practice.urbanpulse_clean.readings`;
   ```
   `latest_utc` should be within the last few minutes.
4. **Part A:** switch an incident on by setting the simulator's `INCIDENT_SEGMENT` environment variable to a road, for example `CHN-005`. Wait about 10 minutes.
5. Check the incident view:
   ```sql
   SELECT * FROM `etl-gcp-practice.urbanpulse_analytics.incident_summary`;
   ```
   The road should have `is_active = true` and a `latest_congestion_level` of **severe**.
6. In the dashboard, use **⋮ → Refresh data** and check that:
   - one road is far shorter than the rest in the road bar chart
   - the anomaly table lists that road
   - the incident table shows it as active
   - the donut now has *heavy* and *severe* slices
7. If it is still raining, the rain chart will only show a **rain** bar, which is expected.
8. **After the demo:** drain the Dataflow job, pause the simulator's scheduler, and clear `INCIDENT_SEGMENT`.

## 13. Cost notes

- The views are tiny. Each query in this part processes well under 1 MB.
- Setting the dashboard's data freshness to 1 minute does not cause noticeable cost at this size. If the data grows a lot, raise the freshness interval.
- The main cost drivers are the Dataflow job and the simulator's scheduler (Parts A and B). Stop them when not demoing.

## 14. Team

| Role | Responsibility |
|---|---|
| **Member A** | Ingestion: simulator and Pub/Sub |
| **Member B** | Processing and data quality: Dataflow pipeline and clean tables |
| **Member C** | BigQuery analytics, congestion and anomaly logic, Looker Studio dashboard (this folder) |

_Replace "Member A/B/C" with names or GitHub handles if you like._
