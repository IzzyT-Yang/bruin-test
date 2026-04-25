/* @bruin

name: staging.trips
type: duckdb.sql

depends:
  - ingestion.trips
  - ingestion.payment_lookup

materialization:
  type: table
  strategy: time_interval
  incremental_key: pickup_datetime
  time_granularity: timestamp

columns:
  - name: VendorID
    type: integer
    description: TLC vendor code
    primary_key: true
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
    primary_key: true
  - name: trip_distance
    type: float
    description: Trip distance
    primary_key: true
    checks:
      - name: non_negative
  - name: RatecodeID
    type: integer
    description: Rate code
  - name: store_and_fwd_flag
    type: string
    description: Store and forward flag
  - name: PULocationID
    type: integer
    description: Pickup location ID
    primary_key: true
  - name: DOLocationID
    type: integer
    description: Dropoff location ID
    primary_key: true
  - name: payment_type
    type: integer
    description: TLC payment type code
    primary_key: true
  - name: payment_type_name
    type: string
    description: Payment label from ingestion.payment_lookup
    checks:
      - name: not_null
  - name: fare_amount
    type: float
    description: Fare amount
    primary_key: true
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
    primary_key: true
    checks:
      - name: non_negative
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
    description: Coalesced pickup (incremental key)
    primary_key: true
    checks:
      - name: not_null
  - name: dropoff_datetime
    type: timestamp
    description: Coalesced dropoff
    primary_key: true
  - name: taxi_type
    type: string
    description: yellow or green
    primary_key: true
  - name: source_file
    type: string
    description: TLC parquet filename
  - name: extracted_at
    type: timestamp
    description: Extraction timestamp

custom_checks:
  - name: no_duplicate_dedup_keys_in_window
    description: >
      After ROW_NUMBER deduplication, natural keys used in the dedup partition
      must appear at most once per time window.
    query: |
      SELECT COUNT(*)::INTEGER
      FROM (
        SELECT 1
        FROM staging.trips
        WHERE pickup_datetime >= '{{ start_datetime }}'
          AND pickup_datetime < '{{ end_datetime }}'
        GROUP BY
          VendorID,
          pickup_datetime,
          dropoff_datetime,
          PULocationID,
          DOLocationID,
          passenger_count,
          trip_distance,
          fare_amount,
          total_amount,
          payment_type,
          taxi_type
        HAVING COUNT(*) > 1
      ) AS dup_groups
    value: 0

@bruin */

WITH base AS (
  SELECT
    t.*,
    COALESCE(pl.payment_type_name, 'unknown') AS payment_type_name
  FROM ingestion.trips AS t
  LEFT JOIN ingestion.payment_lookup AS pl
    ON t.payment_type = pl.payment_type_id
  WHERE t.pickup_datetime >= '{{ start_datetime }}'
    AND t.pickup_datetime < '{{ end_datetime }}'
),
ranked AS (
  SELECT
    base.*,
    ROW_NUMBER() OVER (
      PARTITION BY
    
        VendorID,
        pickup_datetime,
        dropoff_datetime,
        PULocationID,
        DOLocationID,
        passenger_count,
        trip_distance,
        fare_amount,
        total_amount,
        payment_type,
        taxi_type
      ORDER BY extracted_at DESC, source_file DESC
    ) AS rn
  FROM base
)
SELECT
  VendorID,
  tpep_pickup_datetime,
  tpep_dropoff_datetime,
  lpep_pickup_datetime,
  lpep_dropoff_datetime,
  passenger_count,
  trip_distance,
  RatecodeID,
  store_and_fwd_flag,
  PULocationID,
  DOLocationID,
  payment_type,
  payment_type_name,
  fare_amount,
  extra,
  mta_tax,
  tip_amount,
  tolls_amount,
  ehail_fee,
  improvement_surcharge,
  total_amount,
  trip_type,
  congestion_surcharge,
  airport_fee,
  pickup_datetime,
  dropoff_datetime,
  taxi_type,
  source_file,
  extracted_at
FROM ranked
WHERE rn = 1