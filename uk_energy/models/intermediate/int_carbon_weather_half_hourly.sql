with carbon as (

    select * from {{ ref('stg_carbon_intensity') }}

),

weather as (

    select * from {{ ref('int_weather_hourly_national') }}

),

joined as (

    select
        carbon.reading_from_at,
        carbon.reading_to_at,
        carbon.forecast_gco2_per_kwh,
        carbon.actual_gco2_per_kwh,
        carbon.intensity_band,
        weather.avg_temperature_c,
        weather.min_temperature_c,
        weather.max_temperature_c,
        weather.avg_wind_speed_kmh,
        weather.avg_cloud_cover_pct,
        weather.avg_precipitation_mm,
        weather.city_count          as weather_city_count
    from carbon
    left join weather
        on timestamp_trunc(carbon.reading_from_at, hour) = weather.observed_at

)

select * from joined