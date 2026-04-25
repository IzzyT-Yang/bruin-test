/* @bruin

name: reports.trips_report
type: duckdb.sql

depends:
  - staging.trips

materialization:
  type: table
  strategy: time_interval
  incremental_key: trip_date
  time_granularity: date

columns:
  - name: trip_date
    type: date
    description: Pickup calendar date (report grain)
    primary_key: true
    checks:
      - name: not_null
  - name: taxi_type
    type: string
    description: yellow or green
    primary_key: true
    checks:
      - name: not_null
  - name: payment_type
    type: integer
    description: TLC payment type code
    primary_key: true
  - name: payment_type_name
    type: string
    description: Payment label from staging join
    checks:
      - name: not_null
  - name: trip_count
    type: bigint
    description: Number of trips in the group
    checks:
      - name: non_negative
  - name: sum_fare_amount
    type: float
    description: Sum of fare_amount
    checks:
      - name: non_negative
  - name: sum_total_amount
    type: float
    description: Sum of total_amount
    checks:
      - name: non_negative
  - name: sum_tip_amount
    type: float
    description: Sum of tip_amount

@bruin */

SELECT
  CAST(pickup_datetime AS DATE) AS trip_date,
  taxi_type,
  payment_type,
  MAX(payment_type_name) AS payment_type_name,
  COUNT(*) AS trip_count,
  SUM(fare_amount) AS sum_fare_amount,
  SUM(total_amount) AS sum_total_amount,
  SUM(tip_amount) AS sum_tip_amount
FROM staging.trips
WHERE pickup_datetime >= '{{ start_datetime }}'
  AND pickup_datetime < '{{ end_datetime }}'
GROUP BY
  CAST(pickup_datetime AS DATE),
  taxi_type,
  payment_type
