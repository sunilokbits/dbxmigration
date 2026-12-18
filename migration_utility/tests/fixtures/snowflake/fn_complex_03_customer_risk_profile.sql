CREATE OR REPLACE FUNCTION INSURANCE.ECOM.FN_COMPLEX_03_CUSTOMER_RISK_PROFILE(CUST_ID NUMBER)
RETURNS TABLE (CUSTOMER_ID NUMBER, CREDIT_SCORE NUMBER, CLAIM_COUNT NUMBER, TOTAL_CLAIMED NUMBER, FRAUD_ALERTS NUMBER, MAX_FRAUD_SCORE FLOAT, RISK_SCORE FLOAT, RISK_BAND VARCHAR)
LANGUAGE SQL
AS
$$
WITH c AS (
        SELECT customer_id, credit_score FROM INSURANCE.ECOM.CUSTOMERS WHERE customer_id = CUST_ID
    ), cl AS (
        SELECT COUNT(*) AS claim_count, COALESCE(SUM(claim_amount), 0) AS total_claimed
        FROM INSURANCE.ECOM.CLAIMS WHERE customer_id = CUST_ID
    ), fa AS (
        SELECT COUNT(*) AS fraud_alerts, COALESCE(MAX(risk_score), 0)::FLOAT AS max_fraud_score
        FROM INSURANCE.ECOM.FRAUD_ALERTS WHERE customer_id = CUST_ID
    ), s AS (
        SELECT c.customer_id, c.credit_score, cl.claim_count, cl.total_claimed, fa.fraud_alerts, fa.max_fraud_score,
               ROUND(LEAST(100, (850 - c.credit_score) / 11 + cl.claim_count * 5 + fa.fraud_alerts * 3 + fa.max_fraud_score * 20), 1)::FLOAT AS risk_score
        FROM c CROSS JOIN cl CROSS JOIN fa
    )
    SELECT customer_id, credit_score, claim_count, total_claimed, fraud_alerts, max_fraud_score, risk_score,
           CASE WHEN risk_score >= 70 THEN 'HIGH' WHEN risk_score >= 40 THEN 'MEDIUM' ELSE 'LOW' END
    FROM s
$$;
