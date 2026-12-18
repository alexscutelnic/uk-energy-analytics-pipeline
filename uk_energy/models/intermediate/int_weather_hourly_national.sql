with weather as (

    select * from {{ ref('stg_weather') }}

),

aggregated as (

    select
        observed_at,
        avg(temperature_c)      as avg_temperature_c,
        min(temperature_c)      as min_temperature_c,
        max(temperature_c)      as max_temperature_c,
        avg(wind_speed_kmh)     as avg_wind_speed_kmh,
        avg(cloud_cover_pct)    as avg_cloud_cover_pct,
        avg(precipitation_mm)   as avg_precipitation_mm,
        count(*)                as city_count
    from weather
    group by observed_at

)

select * from aggregated