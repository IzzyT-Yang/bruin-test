"""@bruin
name: ingestion.trips
type: python
image: python:3.11
connection: duckdb-default

materialization:
  type: table
  strategy: append

columns:
  - name: VendorID
    type: integer
    description: TLC vendor code
  - name: tpep_pickup_datetime
    type: timestamp
    description: Yellow pickup (raw TLC)
  - name: tpep_dropoff_datetime
    type: timestamp
    description: Yellow dropoff (raw TLC)
  - name: lpep_pickup_datetime
    type: timestamp
    description: Green pickup (raw TLC)
  - name: lpep_dropoff_datetime
    type: timestamp
    description: Green dropoff (raw TLC)
  - name: passenger_count
    type: integer
    description: Passenger count
  - name: trip_distance
    type: float
    description: Trip distance
  - name: RatecodeID
    type: integer
    description: Rate code
  - name: store_and_fwd_flag
    type: string
    description: Store and forward flag
  - name: PULocationID
    type: integer
    description: Pickup location ID
  - name: DOLocationID
    type: integer
    description: Dropoff location ID
  - name: payment_type
    type: integer
    description: Payment type code
  - name: fare_amount
    type: float
    description: Fare amount
  - name: extra
    type: float
    description: Extra charges
  - name: mta_tax
    type: float
    description: MTA tax
  - name: tip_amount
    type: float
    description: Tip amount
  - name: tolls_amount
    type: float
    description: Tolls
  - name: ehail_fee
    type: float
    description: E-hail fee (green)
  - name: improvement_surcharge
    type: float
    description: Improvement surcharge
  - name: total_amount
    type: float
    description: Total charged
  - name: trip_type
    type: integer
    description: Trip type (green)
  - name: congestion_surcharge
    type: float
    description: Congestion surcharge
  - name: airport_fee
    type: float
    description: Airport fee (yellow)
  - name: pickup_datetime
    type: timestamp
    description: Coalesced pickup for time windows (staging incremental_key)
  - name: dropoff_datetime
    type: timestamp
    description: Coalesced dropoff
  - name: taxi_type
    type: string
    description: yellow or green
  - name: source_file
    type: string
    description: TLC parquet filename
  - name: extracted_at
    type: timestamp
    description: Extraction timestamp
@bruin"""

from __future__ import annotations

import io
import json
import os
from datetime import date, datetime, timedelta
from typing import Iterable

import pandas as pd
import requests

# README: https://d37ci6vzurychx.cloudfront.net/trip-data/<taxi_type>_tripdata_<year>-<month>.parquet
BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"

OUTPUT_COLUMNS = [
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "lpep_pickup_datetime",
    "lpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "RatecodeID",
    "store_and_fwd_flag",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "ehail_fee",
    "improvement_surcharge",
    "total_amount",
    "trip_type",
    "congestion_surcharge",
    "airport_fee",
    "pickup_datetime",
    "dropoff_datetime",
    "taxi_type",
    "source_file",
    "extracted_at",
]


def _parse_date(s: str) -> date:
    return datetime.strptime(s[:10], "%Y-%m-%d").date()


def _months_in_run_window(start_s: str, end_s: str) -> Iterable[tuple[int, int]]:
    """
    Yields all (year, month) tuples for full calendar months that may contain pickups 
    within the range [start_s, end_s) (end exclusive).

    For example, if start_s = "2022-01-15" and end_s = "2022-03-05", the function will yield:
    (2022, 1), (2022, 2), (2022, 3)
    because pickups could be present in those months.

    This is useful for constructing information about which monthly source files need to be
    downloaded to cover the required date range.
    """
    # Convert input strings to date objects, ignoring time components if present
    start_d = _parse_date(start_s)
    end_d = _parse_date(end_s)
    # If the run window is empty or reversed, return nothing
    if end_d <= start_d:
        return
    # Subtract one day because the range is end-exclusive; use the last possible real date
    last_d = end_d - timedelta(days=1)
    # Track current year/month and the final year/month
    y, m = start_d.year, start_d.month
    end_y, end_m = last_d.year, last_d.month
    # Loop over months, yielding (year, month) for each
    while (y, m) <= (end_y, end_m):
        yield y, m
        if m == 12:
            y, m = y + 1, 1
        else:
            m += 1


def _fetch_parquet(url: str) -> pd.DataFrame:
    r = requests.get(url, timeout=300)
    if r.status_code == 404:
        return pd.DataFrame()
    r.raise_for_status()
    return pd.read_parquet(io.BytesIO(r.content))


def _coalesce_pickup(raw: pd.DataFrame) -> pd.Series:
    if "tpep_pickup_datetime" in raw.columns and "lpep_pickup_datetime" in raw.columns:
        return raw["tpep_pickup_datetime"].fillna(raw["lpep_pickup_datetime"])
    if "tpep_pickup_datetime" in raw.columns:
        return raw["tpep_pickup_datetime"]
    return raw["lpep_pickup_datetime"]


def _coalesce_dropoff(raw: pd.DataFrame) -> pd.Series:
    if "tpep_dropoff_datetime" in raw.columns and "lpep_dropoff_datetime" in raw.columns:
        return raw["tpep_dropoff_datetime"].fillna(raw["lpep_dropoff_datetime"])
    if "tpep_dropoff_datetime" in raw.columns:
        return raw["tpep_dropoff_datetime"]
    return raw["lpep_dropoff_datetime"]


def materialize() -> pd.DataFrame:
    """
    Loads TLC taxi trip data for a specified period and set of taxi types, combining monthly parquet files into
    a single DataFrame with standardized fields and tracking columns for data lineage.

    Process Explanation:
    1. Reads the pipeline execution window (start and end dates) and taxi types from environment variables.
    2. For each requested taxi type (e.g., 'yellow', 'green') and for each month in the run window:
        a. Constructs the expected filename and download URL for the TLC trip data parquet file.
        b. Attempts to download and load the parquet file. If not found (404 or request error), skips to next file.
        c. If file is empty, skips.
        d. Ensures the 'store_and_fwd_flag' column (if present) is of type string.
        e. Adds/standardizes the following columns:
            - 'pickup_datetime' (coalesced from different raw columns)
            - 'dropoff_datetime' (coalesced from different raw columns)
            - 'taxi_type' (current taxi type, e.g., 'yellow')
            - 'source_file' (filename of the parquet source)
            - 'extracted_at' (timestamp of extraction)
        f. Filters rows to only include pickups within the execution window [start_ts, end_ts).
        g. Fills with null values any columns required in OUTPUT_COLUMNS that are missing from the file.
        h. Appends the processed DataFrame for this batch to a list.
    3. After processing all months/types:
        a. If no valid frames, returns an empty DataFrame with the correct columns.
        b. Otherwise, concatenates all processed DataFrames into a single DataFrame and returns it.
    """
    start_date = os.environ["BRUIN_START_DATE"]
    end_date = os.environ["BRUIN_END_DATE"]
    raw_vars = os.environ.get("BRUIN_VARS", "{}")
    taxi_types = json.loads(raw_vars).get("taxi_types", ["yellow"])
    if isinstance(taxi_types, str):
        taxi_types = [taxi_types]

    extracted_at = pd.Timestamp.now()
    start_ts = pd.Timestamp(start_date[:10])
    end_ts = pd.Timestamp(end_date[:10])

    frames: list[pd.DataFrame] = []
    for taxi_type in taxi_types:
        tt = str(taxi_type).strip().lower()
        for year, month in _months_in_run_window(start_date, end_date):
            fname = f"{tt}_tripdata_{year}-{month:02d}.parquet"
            url = f"{BASE_URL}/{fname}"
            try:
                raw = _fetch_parquet(url)
            except requests.RequestException:
                continue
            if raw.empty:
                continue

            raw = raw.copy()
            if "store_and_fwd_flag" in raw.columns:
                raw["store_and_fwd_flag"] = raw["store_and_fwd_flag"].astype("string")

            raw["pickup_datetime"] = _coalesce_pickup(raw)
            raw["dropoff_datetime"] = _coalesce_dropoff(raw)
            raw["taxi_type"] = tt
            raw["source_file"] = fname
            raw["extracted_at"] = extracted_at

            raw = raw[(raw["pickup_datetime"] >= start_ts) & (raw["pickup_datetime"] < end_ts)]
            if raw.empty:
                continue

            for col in OUTPUT_COLUMNS:
                if col not in raw.columns:
                    raw[col] = pd.NA

            frames.append(raw[OUTPUT_COLUMNS])

    if not frames:
        return pd.DataFrame(columns=OUTPUT_COLUMNS)

    return pd.concat(frames, axis=0, ignore_index=True)
