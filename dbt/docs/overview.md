{% docs __overview__ %}
# Olist e-commerce analytics warehouse

Built from Olist's public Brazilian e-commerce dataset (about 100k orders, Sep 2016 to Oct 2018),
replayed one business day at a time so the pipeline loads it incrementally, like production data.

**Layers**

- `staging` (PostgreSQL, written by Python): typed and validated rows; orders keep every version
- `stg` (views): renamed, cleaned source tables and per-order summaries
- `warehouse` (tables): star schema with an SCD Type 2 customer dimension and an accumulating snapshot of orders
- `marts` (tables): ten business tables, one per stakeholder question

Start with `fct_orders` and `dim_customer` in the lineage graph to see how the pieces connect.
{% enddocs %}
