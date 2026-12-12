-- Ensure streaming orders remain cleanly distinguishable from historical Olist batch orders
select
    order_id,
    source_system
from {{ ref('mart_fact_orders') }}
where (order_id like 'stream_%' and source_system != 'kinesis_stream')
   or (order_id not like 'stream_%' and source_system = 'kinesis_stream')
