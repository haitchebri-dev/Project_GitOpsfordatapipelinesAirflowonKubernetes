-- Indicateurs journaliers
select
    date_trunc('day', pickup_at)::date                  as trip_date,
    count(*)                                            as trips,
    round(avg(trip_distance)::numeric, 2)               as avg_distance_mi,
    round(avg(duration_min)::numeric, 1)                as avg_duration_min,
    round(sum(total_amount)::numeric, 2)                as revenue,
    round((sum(tip_amount) / nullif(sum(fare_amount), 0))::numeric, 4) as tip_rate
from {{ ref('stg_green_trips') }}
group by 1
