-- =====================================================================
-- Taco Bueno – Promo KPIs as a Unity Catalog metric view
-- Path in repo: src/metric_views/promo_metrics.sql
--
-- What it is: the business metrics of this project defined ONCE, so ROI,
-- discount dependency, revenue and orders are calculated the same way in
-- every dashboard, query and Genie space.
--
-- Source: workspace.taco_bueno.st_sales_cleaned (silver, from the pipeline)
-- Run in: SQL Editor (Databricks SQL), after the pipeline has run.
-- If the YAML is rejected (format differs by version), create it from
-- Catalog > workspace > taco_bueno > st_sales_cleaned > Create > Metric view
-- with the same dimensions and measures.
-- =====================================================================

CREATE OR REPLACE VIEW workspace.taco_bueno.promo_metrics
WITH METRICS
LANGUAGE YAML
AS $$
version: 1.1
comment: "Taco Bueno promo KPIs: revenue, discount spend, discount ROI and discount dependency"
source: workspace.taco_bueno.st_sales_cleaned
dimensions:
  - name: Menu Item
    expr: menu_item
  - name: Sales Channel
    expr: sales_channel
  - name: Store
    expr: store_id
  - name: Month
    expr: DATE_TRUNC('MONTH', business_date)
  - name: Day of Week
    expr: day_of_week
  - name: Hour
    expr: order_hour
  - name: Daypart
    expr: daypart
measures:
  - name: Revenue
    expr: SUM(line_revenue)
  - name: Discount Spend
    expr: SUM(discount_amount)
  - name: Units
    expr: SUM(quantity)
  - name: Orders
    expr: COUNT(DISTINCT order_id)
  - name: Orders With Promo
    expr: COUNT(DISTINCT CASE WHEN has_discount THEN order_id END)
  - name: Revenue per Discount Dollar
    expr: SUM(line_revenue) / NULLIF(SUM(discount_amount), 0)
  - name: Discount Dependency Pct
    expr: 100 * SUM(CASE WHEN has_discount THEN quantity ELSE 0 END) / NULLIF(SUM(quantity), 0)
  - name: Promo Order Share Pct
    expr: 100 * COUNT(DISTINCT CASE WHEN has_discount THEN order_id END) / NULLIF(COUNT(DISTINCT order_id), 0)
$$;

-- ---------------------------------------------------------------------
-- Test queries (measures are read with MEASURE(`name`))
-- ---------------------------------------------------------------------

-- 1. ROI and dependency per item: should match mv_promo_roi
--    (Steak Soft Taco ≈ $1.53 per $1 and ≈ 53% on discount)
SELECT * FROM (
  SELECT `Menu Item`,
         MEASURE(`Units`)                       AS units,
         MEASURE(`Revenue`)                     AS revenue_usd,
         MEASURE(`Discount Spend`)              AS discount_usd,
         MEASURE(`Revenue per Discount Dollar`) AS revenue_per_discount_dollar,
         MEASURE(`Discount Dependency Pct`)     AS discount_dependency_pct
  FROM workspace.taco_bueno.promo_metrics
  GROUP BY `Menu Item`
)
WHERE units > 1000 AND discount_usd > 0
ORDER BY revenue_per_discount_dollar ASC;

-- 2. Promo usage by hour (seasonality): ~10% at 22h vs ~5% at noon
SELECT `Hour`,
       MEASURE(`Orders`)                AS orders,
       MEASURE(`Promo Order Share Pct`) AS pct_orders_with_promo
FROM workspace.taco_bueno.promo_metrics
GROUP BY `Hour`
ORDER BY `Hour`;
