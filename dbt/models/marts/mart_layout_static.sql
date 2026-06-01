with layout_static as (
    select * from {{ref('stg_circuit_layout')}}
)

select * from layout_static