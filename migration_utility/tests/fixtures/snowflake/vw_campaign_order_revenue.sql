CREATE OR REPLACE VIEW INSURANCE.ECOM.VW_CAMPAIGN_ORDER_REVENUE AS
WITH o AS (
    SELECT campaign_id, COUNT(*) AS order_count, SUM(order_amount - discount_amount) AS net_revenue
    FROM INSURANCE.ECOM.ORDERS WHERE status IN ('PAID', 'COMPLETED') GROUP BY 1
)
SELECT cp.campaign_id, cp.campaign_name, cp.channel, cp.target_line, cp.spend,
       o.order_count, o.net_revenue, ROUND(DIV0NULL(o.net_revenue, cp.spend), 2) AS roas
FROM INSURANCE.ECOM.CAMPAIGNS cp
JOIN o ON o.campaign_id = cp.campaign_id
