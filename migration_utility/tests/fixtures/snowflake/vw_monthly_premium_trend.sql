CREATE OR REPLACE VIEW INSURANCE.ECOM.VW_MONTHLY_PREMIUM_TREND AS
WITH m AS (
    SELECT DATE_TRUNC('MONTH', due_date) AS premium_month, SUM(amount_due) AS amount_due, SUM(amount_paid) AS amount_paid
    FROM INSURANCE.ECOM.PREMIUMS GROUP BY 1
)
SELECT premium_month, amount_due, amount_paid,
       ROUND(100 * DIV0NULL(amount_paid, amount_due), 2) AS collection_rate_pct,
       LAG(amount_due) OVER (ORDER BY premium_month) AS prev_month_due,
       SUM(amount_paid) OVER (PARTITION BY YEAR(premium_month) ORDER BY premium_month) AS ytd_paid
FROM m
