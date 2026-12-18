select
    partition_date,
    count(*) as readings
from {{ ref('stg_carbon_intensity') }}
group by partition_date
having count(*) != 48