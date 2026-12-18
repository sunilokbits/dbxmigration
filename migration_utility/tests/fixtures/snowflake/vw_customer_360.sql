CREATE OR REPLACE VIEW INSURANCE.ECOM.VW_CUSTOMER_360 AS
WITH pol AS (SELECT customer_id, COUNT(*) AS policy_count, SUM(annual_premium) AS total_premium FROM INSURANCE.ECOM.POLICIES GROUP BY 1),
     clm AS (SELECT customer_id, COUNT(*) AS claim_count, SUM(claim_amount) AS total_claimed FROM INSURANCE.ECOM.CLAIMS GROUP BY 1),
     ord AS (SELECT customer_id, COUNT(*) AS order_count, SUM(order_amount) AS total_order_value FROM INSURANCE.ECOM.ORDERS GROUP BY 1)
SELECT c.customer_id, c.customer_name, c.email, c.state, c.loyalty_tier, c.credit_score,
       COALESCE(pol.policy_count, 0) AS policy_count, COALESCE(pol.total_premium, 0) AS total_premium,
       COALESCE(clm.claim_count, 0) AS claim_count, COALESCE(clm.total_claimed, 0) AS total_claimed,
       COALESCE(ord.order_count, 0) AS order_count, COALESCE(ord.total_order_value, 0) AS total_order_value
FROM INSURANCE.ECOM.CUSTOMERS c
LEFT JOIN pol ON pol.customer_id = c.customer_id
LEFT JOIN clm ON clm.customer_id = c.customer_id
LEFT JOIN ord ON ord.customer_id = c.customer_id
