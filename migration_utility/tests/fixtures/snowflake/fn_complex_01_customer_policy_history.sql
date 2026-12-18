CREATE OR REPLACE FUNCTION INSURANCE.ECOM.FN_COMPLEX_01_CUSTOMER_POLICY_HISTORY(CUST_ID NUMBER)
RETURNS TABLE (POLICY_ID NUMBER, POLICY_NUMBER VARCHAR, LINE_OF_BUSINESS VARCHAR, STATUS VARCHAR, START_DATE DATE, ANNUAL_PREMIUM NUMBER, RUNNING_PREMIUM NUMBER, POLICY_SEQ NUMBER, CLAIM_COUNT NUMBER, APPROVED_LOSSES NUMBER)
LANGUAGE SQL
AS
$$
WITH pol AS (
        SELECT p.policy_id, p.policy_number, pr.line_of_business, p.status, p.start_date, p.annual_premium
        FROM INSURANCE.ECOM.POLICIES p
        JOIN INSURANCE.ECOM.PRODUCTS pr ON pr.product_id = p.product_id
        WHERE p.customer_id = CUST_ID
    ), clm AS (
        SELECT policy_id, COUNT(*) AS claim_count, SUM(approved_amount) AS approved_losses
        FROM INSURANCE.ECOM.CLAIMS
        WHERE policy_id IN (SELECT policy_id FROM pol)
        GROUP BY policy_id
    )
    SELECT pol.policy_id, pol.policy_number, pol.line_of_business, pol.status, pol.start_date, pol.annual_premium,
           SUM(pol.annual_premium) OVER (ORDER BY pol.start_date, pol.policy_id ROWS UNBOUNDED PRECEDING),
           ROW_NUMBER() OVER (ORDER BY pol.start_date, pol.policy_id),
           COALESCE(clm.claim_count, 0), COALESCE(clm.approved_losses, 0)
    FROM pol LEFT JOIN clm ON clm.policy_id = pol.policy_id
$$;
