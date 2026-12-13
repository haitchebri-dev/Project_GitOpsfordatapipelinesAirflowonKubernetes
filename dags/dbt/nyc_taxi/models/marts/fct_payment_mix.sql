-- Répartition mensuelle des moyens de paiement
select
    trip_month,
    case payment_type
        when 1 then 'carte' when 2 then 'especes' when 3 then 'gratuit'
        when 4 then 'litige' when 6 then 'annule' else 'inconnu'
    end                                   as payment_method,
    count(*)                              as trips,
    round(sum(total_amount)::numeric, 2)  as revenue
from {{ ref('stg_green_trips') }}
group by 1, 2
