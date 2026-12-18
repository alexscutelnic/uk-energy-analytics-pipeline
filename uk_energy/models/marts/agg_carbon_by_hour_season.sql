with fact as (

    select * from {{ ref('fct_carbon_intensity_half_hourly') }}
    where actual_gco2_per_kwh is not null

),

aggregated as (

    select
        season,
        hour_local,
        count(*)                                                        as reading_count,
        avg(actual_gco2_per_kwh)                                        as avg_actual_gco2_per_kwh,
        approx_quantiles(actual_gco2_per_kwh, 100)[offset(10)]          as p10_actual_gco2_per_kwh,
        approx_quantiles(actual_gco2_per_kwh, 100)[offset(50)]          as median_actual_gco2_per_kwh,
        approx_quantiles(actual_gco2_per_kwh, 100)[offset(90)]          as p90_actual_gco2_per_kwh,
        safe_divide(
            countif(intensity_band in ('low', 'very low')),
            count(*)
        )                                                               as share_low_carbon
    from fact
    group by season, hour_local

),

ranked as (

    select
        *,
        rank() over (partition by season order by avg_actual_gco2_per_kwh asc)  as cleanest_rank
    from aggregated

)

select * from ranked