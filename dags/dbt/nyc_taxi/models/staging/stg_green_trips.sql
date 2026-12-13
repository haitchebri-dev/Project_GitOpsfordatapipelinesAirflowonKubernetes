-- Nettoyage : types, durée, filtres sur les valeurs aberrantes
with source as (
    select * from {{ source('raw', 'green_trips') }}
)

select
    trip_month,
    vendor_id,
    pickup_at,
    dropoff_at,
    pu_location_id,
    do_location_id,
    coalesce(passenger_count, 1)::int                         as passenger_count,
    trip_distance,
    fare_amount,
    tip_amount,
    total_amount,
    coalesce(payment_type, 5)::int                            as payment_type,
    extract(epoch from (dropoff_at - pickup_at)) / 60.0       as duration_min
from source
where fare_amount >= 0
  and trip_distance >= 0
  and dropoff_at >= pickup_at
