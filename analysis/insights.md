# Olist Insights Memo

**Scope:** Orders placed between January 2017 and August 2018 (the 20 full months in the dataset), excluding canceled and unavailable orders. Every figure below comes from a mart in the `marts` schema, with the query that produced it. GMV is the sum of item prices in Brazilian reais (BRL), excluding freight.

**Dataset version:** the review figures were computed on the 100,000-row version of `olist_order_reviews_dataset.csv`. The current Kaggle file has 99,224 rows, so rerunning the queries can shift review numbers slightly. All other tables are identical.

# Summary

---

| Ordinal Number | Stakeholder | Finding | Recommendation |
| -------------- | ----------- | ------- | -------------- |
| 1 | Head of Customer Experience | A delivery 4 or more days late turns 68 to 79% of reviews negative, against 9% for early deliveries | Treat late delivery as the main CX problem, ahead of price or freight |
| 2 | Head of Operations | Northeast customers get late orders twice as often as the Southeast (12.8% vs 6.1%) | Pad estimates or add carriers for AL, MA, SE, PI and CE |
| 3 | Head of Growth | Only 3.0% of customers ever order twice; month-1 retention is 0.5% | Build a second-purchase programme before buying more first orders |
| 4 | Head of Marketplace | 17.5% of sellers make 80% of GMV; the long tail cancels 6.7x more often | Tier sellers and tighten onboarding for the tail |
| 5 | Head of Merchandising | Baby, watches_gifts and health_beauty grew 3 to 6x year on year; cool_stuff and perfumery lagged the market | Shift promotion budget toward the fast growers |
| 6 | CFO | 78% of payment value is credit card, and two thirds of card payments use installments | Keep installment options visible; they carry the larger baskets |

# 1. Late deliveries drive bad reviews

---

Delay against the estimated date is by far the strongest driver of 1 and 2-star reviews. Freight cost hardly matters.

| Ordinal Number | Delivery vs estimate | Reviews | Avg score | Share of 1-2 stars |
| -------------- | -------------------- | ------- | --------- | ------------------ |
| 1 | 8+ days early | 71,456 | 4.31 | 9.2% |
| 2 | 1-7 days early | 17,420 | 4.19 | 10.6% |
| 3 | On the estimated day | 1,302 | 4.01 | 12.9% |
| 4 | 1-3 days late | 1,873 | 3.28 | 32.5% |
| 5 | 4-7 days late | 1,810 | 2.09 | 68.1% |
| 6 | 8+ days late | 2,877 | 1.70 | 79.4% |
| 7 | Not delivered | 2,910 | 1.76 | 77.5% |

- Freight as a share of the price barely moves the score: 4.12 under 10% against 4.05 at 50% or more.
- Orders split across 2 or more sellers score 2.84 (47.8% negative) against 4.11 for one seller, probably because they arrive in separate parcels.

```sql
select driver, bucket, reviews, avg_review_score, negative_share
from marts.mart_review_drivers
where driver in ('delivery_delay', 'freight_ratio', 'sellers_per_order')
order by driver, bucket_order;
```

# 2. Where deliveries are late

---

93.2% of delivered orders arrived on time. Olist promises 24.3 days on average but delivers in 12.5 (median 10.2, 90th percentile 23.1 days), so estimates carry about 12 days of padding. Even so, some regions miss them often.

| Ordinal Number | Customer region | Delivered orders | Late rate | Median delivery days |
| -------------- | --------------- | ---------------- | --------- | -------------------- |
| 1 | Northeast | 9,015 | 12.8% | 18.2 |
| 2 | North | 1,791 | 8.6% | 21.5 |
| 3 | Center-West | 5,610 | 6.5% | 13.8 |
| 4 | Southeast | 66,020 | 6.1% | 9.3 |
| 5 | South | 13,767 | 5.9% | 12.7 |

- The worst states (300+ orders) are Alagoas (21.5% late), Maranhão (17.5%), Sergipe (15.4%), Piauí (13.9%) and Ceará (13.8%).
- Orders shipped within the same state are late 4.5% of the time, against 8.1% across states.
- Lateness spikes after demand peaks: 12.4% in November 2017 (Black Friday) and 14.1% and 19.0% in February and March 2018.

```sql
select customer_region,
       sum(delivered_orders) as delivered,
       round(1 - sum(on_time_rate * delivered_orders) / sum(delivered_orders), 4) as late_rate
from marts.mart_delivery_performance
group by customer_region
order by late_rate desc;
```

# 3. Customers rarely come back

---

Of 94,707 customers, only 3.0% placed a second order. Average monthly retention is 0.48% one month after the first purchase and 0.26% after six months. Customers who do return wait 80 days on average between orders.

| Ordinal Number | RFM segment | Customers | Avg spend (BRL) | Share of spend |
| -------------- | ----------- | --------- | --------------- | -------------- |
| 1 | Promising | 29,633 | 96.78 | 18.3% |
| 2 | At risk | 21,292 | 239.93 | 32.6% |
| 3 | Hibernating | 15,563 | 55.72 | 5.5% |
| 4 | Needs attention | 15,053 | 95.33 | 9.2% |
| 5 | Big spenders | 10,291 | 439.08 | 28.8% |
| 6 | Loyal | 1,879 | 273.53 | 3.3% |
| 7 | Champions | 996 | 373.79 | 2.4% |

- The "At risk" segment (single purchase, not recent, mid to high spend) holds a third of all spend. It's the best target for a win-back campaign.
- Repeat customers (Loyal and Champions) are 3.0% of customers and 5.7% of spend. The business runs almost entirely on first orders.

```sql
select segment, count(*) as customers, round(avg(monetary), 2) as avg_spend,
       round(sum(monetary) / sum(sum(monetary)) over (), 4) as share_of_spend
from marts.mart_customer_rfm
group by segment
order by customers desc;
```

# 4. A few sellers carry the marketplace

---

537 sellers (17.5%) make 80% of GMV (Pareto class A). 1,781 sellers (58%) share the last 5% (class C).

| Ordinal Number | Pareto class | Sellers | Share of sellers | Share of GMV | Cancel rate | Late rate |
| -------------- | ------------ | ------- | ---------------- | ------------ | ----------- | --------- |
| 1 | A | 537 | 17.5% | 80.0% | 0.29% | 6.8% |
| 2 | B | 750 | 24.5% | 15.0% | 0.43% | 6.9% |
| 3 | C | 1,781 | 58.1% | 5.0% | 1.94% | 5.8% |

Class C sellers cancel 6.7 times as often as class A sellers, though their deliveries are not later.

```sql
with sellers as (select distinct seller_id, pareto_class, alltime_gmv from marts.mart_seller_scorecard)
select pareto_class, count(*) as sellers,
       round(sum(alltime_gmv) / sum(sum(alltime_gmv)) over (), 4) as share_of_gmv
from sellers
group by pareto_class
order by pareto_class;
```

# 5. Category growth

---

Marketplace GMV grew 2.8x from the first half of 2017 (BRL 2.02M) to the first half of 2018 (BRL 5.61M). Categories growing faster than that are gaining share.

| Ordinal Number | Category | H1 2017 GMV | H1 2018 GMV | Growth |
| -------------- | -------- | ----------- | ----------- | ------ |
| 1 | baby | 34,865 | 212,106 | 6.1x |
| 2 | watches_gifts | 134,509 | 539,816 | 4.0x |
| 3 | health_beauty | 162,874 | 544,009 | 3.3x |
| 4 | housewares | 86,702 | 274,771 | 3.2x |
| 5 | bed_bath_table | 138,715 | 421,573 | 3.0x |
| 6 | cool_stuff | 135,370 | 193,046 | 1.4x |
| 7 | perfumery | 97,479 | 130,655 | 1.3x |

- The most valuable categories overall are health_beauty (BRL 1.25M), watches_gifts (1.19M) and bed_bath_table (1.04M).
- Cross-selling is almost absent: only 786 of 98,666 orders (0.8%) mix two categories, and even the most common pair (bed_bath_table with furniture_decor, 68 orders) occurs less often than chance would predict (lift 0.11). Bundles and "bought together" recommendations would start almost from zero.

```sql
select category,
       sum(gmv) filter (where order_month between '2017-01-01' and '2017-06-01') as h1_2017,
       sum(gmv) filter (where order_month between '2018-01-01' and '2018-06-01') as h1_2018
from marts.mart_category_performance
group by category
order by h1_2018 desc;
```

# 6. How customers pay

---

| Ordinal Number | Payment type | Payments | Share of value | Value per order (BRL) |
| -------------- | ------------ | -------- | -------------- | --------------------- |
| 1 | credit_card | 75,676 | 78.5% | 163.01 |
| 2 | boleto | 19,479 | 18.0% | 144.65 |
| 3 | voucher | 5,590 | 2.2% | 93.44 |
| 4 | debit_card | 1,514 | 1.4% | 140.24 |

66.8% of credit card payments are split into installments, and the average payment grows with the number of installments: BRL 96 at 1x, BRL 331 at 7 to 10x.

```sql
select payment_type, installment_band, payments, avg_payment_value, share_within_type
from marts.mart_payment_behavior
order by payment_type, installment_band;
```

# Other notes

---

- **Black Friday:** 24 November 2017 was the busiest day in the data, with 1,166 orders and BRL 152,654 GMV, about 5x a normal day at the time.
- **Data quality:** 303 orders have payments that don't match items plus freight (beyond BRL 0.01). The dbt reconciliation test reports them as a warning, and they stay in the data.
