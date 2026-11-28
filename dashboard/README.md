# Power BI Dashboard

A Power BI Desktop file is a Windows binary, so it is built by hand from this guide. Save it here as `olist.pbix` and put page screenshots in `docs/dashboard/`.

# Connect

---

1. Power BI Desktop → Get data → PostgreSQL database
2. Server: `localhost` (Postgres on the same Windows machine), Database: `olist`, Data Connectivity mode: Import
3. Select the 10 tables in the `marts` schema, plus `warehouse.dim_date`
4. Theme: View → Themes → Browse for themes → `olist_theme.json`

# Pages

---

| Ordinal Number | Page | Visuals | Source |
| -------------- | ---- | ------- | ------ |
| 1 | Executive overview | KPI cards (GMV, orders, average order value, freight share); GMV by month (line); GMV by state (filled map); GMV by category group (bar) | `mart_sales_daily` (filter `grouping_level`) |
| 2 | Customers | Cohort retention heatmap (matrix: cohort_month × months_since_first, values retention_rate, conditional formatting); RFM segments (bar: customers and share of spend); repeat rate card | `mart_customer_cohorts`, `mart_customer_rfm`, `mart_customer_ltv` |
| 3 | Delivery and reviews | Late rate by customer state (map); median and p90 delivery days by month (line); average score and negative share by delivery delay bucket (column + line) | `mart_delivery_performance`, `mart_review_drivers` |
| 4 | Sellers and categories | Pareto curve (line of cumulative GMV share by seller rank); scorecard table (seller, GMV, late rate, cancel rate, rating); category growth (bar of yoy_growth); basket pairs table (lift, support) | `mart_seller_scorecard`, `mart_category_performance`, `mart_basket_pairs` |

# Measures (DAX)

---

```DAX
GMV = CALCULATE ( SUM ( mart_sales_daily[gmv] ), mart_sales_daily[grouping_level] = "day" )

Orders = CALCULATE ( SUM ( mart_sales_daily[orders] ), mart_sales_daily[grouping_level] = "day" )

Average Order Value = DIVIDE ( [GMV], [Orders] )

Freight Share =
VAR freight = CALCULATE ( SUM ( mart_sales_daily[freight] ), mart_sales_daily[grouping_level] = "day" )
VAR revenue = CALCULATE ( SUM ( mart_sales_daily[revenue_incl_freight] ), mart_sales_daily[grouping_level] = "day" )
RETURN DIVIDE ( freight, revenue )

Repeat Rate = DIVIDE (
    CALCULATE ( COUNTROWS ( mart_customer_ltv ), mart_customer_ltv[is_repeat_customer] = TRUE () ),
    COUNTROWS ( mart_customer_ltv ) )

Late Rate =
VAR delivered = SUM ( mart_delivery_performance[delivered_orders] )
VAR on_time = SUMX ( mart_delivery_performance, mart_delivery_performance[on_time_rate] * mart_delivery_performance[delivered_orders] )
RETURN 1 - DIVIDE ( on_time, delivered )
```

Use the `state` columns as Location in the map visuals, with Location type set to State or Province and the country set to Brazil.
