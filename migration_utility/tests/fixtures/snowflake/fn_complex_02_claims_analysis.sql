CREATE OR REPLACE FUNCTION INSURANCE.ECOM.FN_COMPLEX_02_CLAIMS_ANALYSIS(START_DATE DATE, END_DATE DATE)
RETURNS TABLE (CLAIM_TYPE VARCHAR, CLAIM_COUNT NUMBER, TOTAL_CLAIMED NUMBER, TOTAL_APPROVED NUMBER, APPROVAL_RATE_PCT FLOAT, SHARE_OF_CLAIMED_PCT FLOAT, SEVERITY_RANK NUMBER)
LANGUAGE SQL
AS
$$
WITH c AS (
        SELECT claim_type, COUNT(*) AS claim_count, SUM(claim_amount) AS total_claimed, SUM(approved_amount) AS total_approved
        FROM INSURANCE.ECOM.CLAIMS
        WHERE claim_date BETWEEN START_DATE AND END_DATE
        GROUP BY claim_type
    )
    SELECT claim_type, claim_count, total_claimed, total_approved,
           ROUND(100 * DIV0NULL(total_approved, total_claimed), 2)::FLOAT,
           ROUND(100 * RATIO_TO_REPORT(total_claimed) OVER (), 2)::FLOAT,
           RANK() OVER (ORDER BY total_claimed DESC)
    FROM c
$$;
