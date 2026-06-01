with layout_dynamic as (
    select * from {{ref('stg_circuit_animated')}}
)

select * from layout_dynamic