-- Two sessions of the same vessel whose windows intersect (the old model stored 58 such pairs).

select a.mmsi, a.loiter_event_id, b.loiter_event_id as overlapping_event_id
from {{ ref('vessel_loitering') }} a
join {{ ref('vessel_loitering') }} b
  on  a.mmsi = b.mmsi
  and a.loiter_event_id < b.loiter_event_id
  and a.window_start <= b.window_end
  and b.window_start <= a.window_end
