-- Point-in-time join check: the customer version on every order must hold the address the
-- customer gave for that order. Any row returned is an order linked to the wrong version.
select orders.order_id, customers.zip_code_prefix as order_zip, versions.zip_code_prefix as version_zip
from {{ ref('fct_orders') }} as orders
join {{ ref('stg_orders') }} as latest using (order_id)
join {{ ref('stg_customers') }} as customers using (customer_id)
join {{ ref('dim_customer') }} as versions on versions.customer_sk = orders.customer_sk
where (customers.zip_code_prefix, customers.city, customers.state)
      is distinct from (versions.zip_code_prefix, versions.city, versions.state)
