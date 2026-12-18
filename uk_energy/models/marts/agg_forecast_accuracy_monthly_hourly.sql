with scored as (

    select * from {{ ref('fct_carbon_intensity_half_hourly') }}
    where forecast_error_gco2 is not null

),

aggregated as (

    select
        date_trunc(reading_date_local, month)                           as month_start,
        hour_local,

        -- additive parts: safe to sum when re-aggregating
        count(*)                                                        as scored_readings,
        sum(forecast_error_gco2)                                        as sum_error_gco2,
        sum(abs_forecast_error_gco2)                                    as sum_abs_error_gco2,

        -- ready-made metrics at this grain
        avg(forecast_error_gco2)                                        as bias_gco2,
        avg(abs_forecast_error_gco2)                                    as mae_gco2,
        approx_quantiles(abs_forecast_error_gco2, 100)[offset(90)]      as p90_abs_error_gco2,
        avg(safe_divide(abs_forecast_error_gco2, actual_gco2_per_kwh))  as mape

    from scored
    group by month_start, hour_local

)

select * from aggregated