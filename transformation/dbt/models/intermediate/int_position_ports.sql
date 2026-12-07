{{ config(
    incremental_strategy='insert_overwrite',
    partition_by={'field': 'event_date', 'data_type': 'date'},
    cluster_by=['mmsi']
) }}

{#
    The nearest World Port Index port (seed world_port_index) within port_radius_km of each staged position.
    Only positions near a port get a row. A cross join of every position with every port would compare millions of
    positions a day with 3.7k ports, so both sides get a cell of a 0.1 degree grid first: each port is copied into
    every cell its radius touches (more longitude cells towards the poles), each position falls in one cell, and the
    geodesic distance is computed only for the ports of the position's cell. Longitude cells wrap at the antimeridian.
#}

{% set cell_deg = 0.1 %}
{% set lon_cells = (360 / cell_deg) | int %}
{# 110 km per degree is a little short of the real 110.6-111.7, so the copied cells always cover the radius. #}
{% set radius_deg = var('port_radius_km') ~ " / 110.0" %}

with ports as (
    select
        port_id,
        port_name,
        port_country,
        harbor_size,
        latitude,
        longitude,
        st_geogpoint(longitude, latitude)                                                       as port_point,
        {{ radius_deg }}                                                                        as lat_radius_deg,
        least({{ radius_deg }} / greatest(cos(latitude * acos(-1) / 180), 0.01), 180)           as lon_radius_deg
    from {{ ref('world_port_index') }}
    where latitude is not null and longitude is not null
),

port_cells as (
    select
        p.port_id,
        p.port_name,
        p.port_country,
        p.harbor_size,
        p.port_point,
        lat_cell,
        mod(lon_index + {{ lon_cells }}, {{ lon_cells }}) as lon_cell
    from ports p,
        unnest(generate_array(
            cast(floor((p.latitude - p.lat_radius_deg) / {{ cell_deg }}) as int64),
            cast(floor((p.latitude + p.lat_radius_deg) / {{ cell_deg }}) as int64))) as lat_cell,
        unnest(generate_array(
            cast(floor((p.longitude - p.lon_radius_deg) / {{ cell_deg }}) as int64),
            cast(floor((p.longitude + p.lon_radius_deg) / {{ cell_deg }}) as int64))) as lon_index
),

positions as (
    select
        mmsi,
        event_timestamp,
        partition_date                                                                          as event_date,
        st_geogpoint(longitude, latitude)                                                       as position_point,
        cast(floor(latitude / {{ cell_deg }}) as int64)                                         as lat_cell,
        mod(cast(floor(longitude / {{ cell_deg }}) as int64) + {{ lon_cells }}, {{ lon_cells }}) as lon_cell
    from {{ ref('stg_vessel_positions') }}
    where latitude is not null and longitude is not null
    {% if is_incremental() %}
      and partition_date >= {{ incremental_cutoff_date('event_date') }}
    {% endif %}
),

candidates as (
    select
        pos.mmsi,
        pos.event_timestamp,
        pos.event_date,
        pc.port_id,
        pc.port_name,
        pc.port_country,
        pc.harbor_size,
        st_distance(pos.position_point, pc.port_point) as distance_m
    from positions pos
    join port_cells pc using (lat_cell, lon_cell)
)

select
    mmsi,
    event_timestamp,
    event_date,
    port_id,
    port_name,
    port_country,
    harbor_size,
    round(distance_m / 1000.0, 3) as distance_to_port_km
from candidates
where distance_m <= {{ var('port_radius_km') }} * 1000
qualify row_number() over (partition by mmsi, event_timestamp order by distance_m, port_id) = 1
