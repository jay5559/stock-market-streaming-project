import json
import apache_beam as beam

from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.io.gcp.bigquery import WriteToBigQuery
from apache_beam.transforms.window import FixedWindows

# ------------------------------------------------
# Project Configuration
# ------------------------------------------------

PROJECT_ID = "Your-Project-ID"

SUBSCRIPTION = (
    f"projects/{PROJECT_ID}/subscriptions/stock-market-sub"
)

RAW_TABLE = (
    f"{PROJECT_ID}:stock_market_ds.stock_raw_data"
)

ANALYTICS_TABLE = (
    f"{PROJECT_ID}:stock_market_ds.stock_analytics"
)

# ------------------------------------------------
# BigQuery Schemas
# ------------------------------------------------

RAW_SCHEMA = {
    "fields": [
        {"name": "symbol", "type": "STRING"},
        {"name": "price", "type": "FLOAT"},
        {"name": "volume", "type": "INTEGER"},
        {"name": "event_time", "type": "TIMESTAMP"},
        {"name": "source", "type": "STRING"}
    ]
}

ANALYTICS_SCHEMA = {
    "fields": [
        {"name": "symbol", "type": "STRING"},
        {"name": "avg_price", "type": "FLOAT"},
        {"name": "total_volume", "type": "INTEGER"},
        {"name": "window_start", "type": "TIMESTAMP"},
        {"name": "window_end", "type": "TIMESTAMP"}
    ]
}

# ------------------------------------------------
# Parse Pub/Sub Messages
# ------------------------------------------------

class ParseMessage(beam.DoFn):

    def process(self, element):

        try:

            row = json.loads(element.decode("utf-8"))

            yield {
                "symbol": row["symbol"],
                "price": float(row["price"]),
                "volume": int(row["volume"]),
                "event_time": row["event_time"],
                "source": row["source"]
            }

        except Exception as e:

            print("Parse Error:", e)

# ------------------------------------------------
# Filter Invalid Records
# ------------------------------------------------

def filter_valid_records(row):

    return (
        row["price"] > 0 and
        row["volume"] > 0
    )

# ------------------------------------------------
# Create Key-Value Pair
# ------------------------------------------------

def create_kv(row):

    return (
        row["symbol"],
        {
            "price": row["price"],
            "volume": row["volume"]
        }
    )

# ------------------------------------------------
# Calculate Window Metrics
# ------------------------------------------------

class CalculateMetrics(beam.DoFn):

    def process(
        self,
        element,
        window=beam.DoFn.WindowParam
    ):

        symbol, values = element

        values = list(values)

        avg_price = (
            sum(v["price"] for v in values)
            / len(values)
        )

        total_volume = sum(
            v["volume"] for v in values
        )

        yield {
            "symbol": symbol,
            "avg_price": avg_price,
            "total_volume": total_volume,
            "window_start": str(
                window.start.to_utc_datetime()
            ),
            "window_end": str(
                window.end.to_utc_datetime()
            )
        }

# ------------------------------------------------
# Pipeline Options
# ------------------------------------------------

pipeline_options = PipelineOptions(
    streaming=True,
    save_main_session=True
)

# ------------------------------------------------
# Build Pipeline
# ------------------------------------------------

with beam.Pipeline(options=pipeline_options) as pipeline:

    # --------------------------------------------
    # Read Messages from Pub/Sub
    # --------------------------------------------

    parsed_data = (

        pipeline

        | "Read From PubSub"
        >> beam.io.ReadFromPubSub(
            subscription=SUBSCRIPTION
        )

        | "Parse JSON"
        >> beam.ParDo(ParseMessage())

    )

    # --------------------------------------------
    # Filter Invalid Data
    # --------------------------------------------

    valid_data = (

        parsed_data

        | "Filter Invalid Records"
        >> beam.Filter(filter_valid_records)

    )

    # --------------------------------------------
    # Write Raw Data to BigQuery
    # --------------------------------------------

    (

        valid_data

        | "Write Raw Data"
        >> WriteToBigQuery(

            table=RAW_TABLE,

            schema=RAW_SCHEMA,

            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,

            create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED

        )

    )

    # --------------------------------------------
    # Windowed Aggregation
    # --------------------------------------------

    aggregated_data = (

        valid_data

        | "Window Into 1 Minute"
        >> beam.WindowInto(
            FixedWindows(60)
        )

        | "Create KV"
        >> beam.Map(create_kv)

        | "Group By Symbol"
        >> beam.GroupByKey()

        | "Calculate Metrics"
        >> beam.ParDo(CalculateMetrics())

    )

    # --------------------------------------------
    # Write Analytics Data to BigQuery
    # --------------------------------------------

    (

        aggregated_data

        | "Write Analytics Data"
        >> WriteToBigQuery(

            table=ANALYTICS_TABLE,

            schema=ANALYTICS_SCHEMA,

            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,

            create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED

        )

    )

print("Streaming pipeline started...")