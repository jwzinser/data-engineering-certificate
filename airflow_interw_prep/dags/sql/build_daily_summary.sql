-- "Delete + insert" for the partition = another idempotency pattern.
DELETE FROM analytics.daily_sales_summary WHERE sale_date = '{{ ds }}';

INSERT INTO analytics.daily_sales_summary
    (sale_date, store_id, orders, units, revenue, avg_ticket, top_category)
WITH cat_rank AS (
    SELECT store_id, category,
           ROW_NUMBER() OVER (PARTITION BY store_id ORDER BY SUM(revenue) DESC) AS rn
    FROM analytics.fact_sales
    WHERE sale_date = '{{ ds }}'
    GROUP BY store_id, category
)
SELECT
    f.sale_date,
    f.store_id,
    COUNT(*)                         AS orders,
    SUM(f.quantity)                  AS units,
    SUM(f.revenue)                   AS revenue,
    ROUND(AVG(f.revenue), 2)         AS avg_ticket,
    MAX(c.category)                  AS top_category
FROM analytics.fact_sales f
LEFT JOIN cat_rank c ON c.store_id = f.store_id AND c.rn = 1
WHERE f.sale_date = '{{ ds }}'
GROUP BY f.sale_date, f.store_id;
