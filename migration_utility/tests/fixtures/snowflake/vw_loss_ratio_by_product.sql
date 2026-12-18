CREATE OR REPLACE VIEW INSURANCE.ECOM.VW_LOSS_RATIO_BY_PRODUCT AS
WITH clm AS (SELECT policy_id, SUM(approved_amount) AS approved FROM INSURANCE.ECOM.CLAIMS GROUP BY 1)
SELECT pr.line_of_business, pr.plan_tier,
       SUM(p.annual_premium) AS earned_premium, SUM(COALESCE(clm.approved, 0)) AS incurred_losses,
       ROUND(100 * DIV0NULL(SUM(COALESCE(clm.approved, 0)), SUM(p.annual_premium)), 2) AS loss_ratio_pct
FROM INSURANCE.ECOM.POLICIES p
JOIN INSURANCE.ECOM.PRODUCTS pr ON pr.product_id = p.product_id
LEFT JOIN clm ON clm.policy_id = p.policy_id
GROUP BY pr.line_of_business, pr.plan_tier
