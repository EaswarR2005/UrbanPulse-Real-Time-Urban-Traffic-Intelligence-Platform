import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.transforms import window

PROJECT = "etl-gcp-practice"
REGION = "asia-south1"


def parse(message):
    import json
    from datetime import datetime
    text = message.decode("utf-8", errors="replace")
    try:
        e = json.loads(text)
        datetime.strptime(e["event_time"], "%Y-%m-%dT%H:%M:%SZ")
        if not e.get("event_id") or not e.get("segment_id"):
            raise ValueError("missing id")
        if e["source"] == "incident":
            row = {k: e[k] for k in ("event_id", "segment_id", "event_time", "incident_type")}
            yield beam.pvalue.TaggedOutput("incidents", row)
            return
        speed = float(e["speed_kmph"])
        if not 0 <= speed <= 150:
            raise ValueError(f"speed out of range: {speed}")
        rain = e.get("rain_mm")
        yield {
            "event_id": e["event_id"], "source": e["source"],
            "segment_id": e["segment_id"], "event_time": e["event_time"],
            "speed_kmph": speed, "vehicle_count": int(e["vehicle_count"]),
            "rain_mm": None if rain is None else float(rain),
        }
    except Exception as err:
        yield beam.pvalue.TaggedOutput("rejected", {"raw": text, "reason": repr(err)})


class Summarise(beam.DoFn):
    def process(self, item, win=beam.DoFn.WindowParam):
        segment_id, rows = item
        rows = list(rows)
        yield {
            "segment_id": segment_id,
            "window_start": win.start.to_utc_datetime().strftime("%Y-%m-%d %H:%M:%S"),
            "avg_speed_kmph": sum(r["speed_kmph"] for r in rows) / len(rows),
            "avg_vehicle_count": sum(r["vehicle_count"] for r in rows) / len(rows),
            "readings": len(rows),
        }


def to_bq(table, schema):
    return beam.io.WriteToBigQuery(
        f"{PROJECT}:{table}", schema=schema,
        create_disposition="CREATE_IF_NEEDED", write_disposition="WRITE_APPEND")


options = PipelineOptions(
    runner="DataflowRunner", project=PROJECT, region=REGION,
    job_name="urbanpulse-stream", streaming=True,
    save_main_session=True,
    temp_location=f"gs://{PROJECT}-raw/temp",
    staging_location=f"gs://{PROJECT}-raw/staging",
    machine_type="e2-standard-2", max_num_workers=1,
    enable_streaming_engine=True,
)

p = beam.Pipeline(options=options)

parsed = (
    p
    | "Read" >> beam.io.ReadFromPubSub(
        subscription=f"projects/{PROJECT}/subscriptions/traffic-dataflow-sub")
    | "Validate" >> beam.FlatMap(parse).with_outputs("rejected", "incidents", main="valid")
)

unique = (
    parsed.valid
    | "Window1m" >> beam.WindowInto(window.FixedWindows(60))
    | "KeyById" >> beam.Map(lambda r: (r["event_id"], r))
    | "GroupById" >> beam.GroupByKey()
    | "TakeOne" >> beam.Map(lambda kv: list(kv[1])[0])
)

unique | "WriteClean" >> to_bq(
    "urbanpulse_clean.readings",
    "event_id:STRING,source:STRING,segment_id:STRING,event_time:TIMESTAMP,"
    "speed_kmph:FLOAT,vehicle_count:INTEGER,rain_mm:FLOAT")

(unique
 | "Window5m" >> beam.WindowInto(window.FixedWindows(300))
 | "KeyBySegment" >> beam.Map(lambda r: (r["segment_id"], r))
 | "GroupBySegment" >> beam.GroupByKey()
 | "Summarise" >> beam.ParDo(Summarise())
 | "Write5m" >> to_bq(
     "urbanpulse_analytics.segment_5min",
     "segment_id:STRING,window_start:TIMESTAMP,avg_speed_kmph:FLOAT,"
     "avg_vehicle_count:FLOAT,readings:INTEGER"))

parsed.rejected | "WriteRejected" >> to_bq(
    "urbanpulse_clean.rejected", "raw:STRING,reason:STRING")

parsed.incidents | "WriteIncidents" >> to_bq(
    "urbanpulse_clean.incidents",
    "event_id:STRING,segment_id:STRING,event_time:TIMESTAMP,incident_type:STRING")

result = p.run()
print("Job submitted. Check the Dataflow page.")
