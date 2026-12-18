with base as (

    select * from {{ ref('int_carbon_weather_half_hourly') }}

),

enriched as (

    select
        -- keys and timestamps
        reading_from_at,
        reading_to_at,
        datetime(reading_from_at, 'Europe/London')                      as reading_from_local,
        date(reading_from_at, 'Europe/London')                          as reading_date_local,

        -- time attributes, in UK local time
        extract(hour from datetime(reading_from_at, 'Europe/London'))   as hour_local,
        format_date('%A', date(reading_from_at, 'Europe/London'))       as day_name,
        extract(dayofweek from date(reading_from_at, 'Europe/London'))  as day_of_week_num,
        extract(dayofweek from date(reading_from_at, 'Europe/London'))
            in (1, 7)                                                   as is_weekend,
        extract(month from date(reading_from_at, 'Europe/London'))      as month_num,
        format_date('%B', date(reading_from_at, 'Europe/London'))       as month_name,
        extract(year from date(reading_from_at, 'Europe/London'))       as year,
        case
            when extract(month from date(reading_from_at, 'Europe/London')) in (12, 1, 2) then 'Winter'
            when extract(month from date(reading_from_at, 'Europe/London')) in (3, 4, 5)  then 'Spring'
            when extract(month from date(reading_from_at, 'Europe/London')) in (6, 7, 8)  then 'Summer'
            else 'Autumn'
        end                                                             as season,

        -- carbon measures
        actual_gco2_per_kwh,
        forecast_gco2_per_kwh,
        actual_gco2_per_kwh - forecast_gco2_per_kwh                     as forecast_error_gco2,
        abs(actual_gco2_per_kwh - forecast_gco2_per_kwh)                as abs_forecast_error_gco2,
        intensity_band,

        -- weather context
        avg_temperature_c,
        min_temperature_c,
        max_temperature_c,
        avg_wind_speed_kmh,
        avg_cloud_cover_pct,
        avg_precipitation_mm,
        weather_city_count

    from base

)

select * from enriched