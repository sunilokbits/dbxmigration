CREATE OR REPLACE VIEW INSURANCE.ECOM.VW_POLICY_RENEWAL_PIPELINE AS
SELECT p.policy_id, p.policy_number, p.customer_id, p.agent_id, p.end_date, p.annual_premium,
       DATEDIFF('day', CURRENT_DATE(), p.end_date) AS days_to_renewal,
       CASE WHEN DATEDIFF('day', CURRENT_DATE(), p.end_date) <= 30 THEN 'DUE_30'
            WHEN DATEDIFF('day', CURRENT_DATE(), p.end_date) <= 60 THEN 'DUE_60'
            ELSE 'DUE_90' END AS renewal_bucket
FROM INSURANCE.ECOM.POLICIES p
WHERE p.status = 'ACTIVE' AND p.end_date BETWEEN CURRENT_DATE() AND DATEADD('day', 90, CURRENT_DATE())
