CREATE OR REPLACE PROCEDURE INSURANCE.ECOM.SP_COMPLEX_02_FLAG_HIGH_RISK_CLAIMS(MIN_RISK FLOAT, MIN_EXPOSURE NUMBER)
RETURNS TABLE ()
LANGUAGE SQL
AS
$$
DECLARE
    invalid_param EXCEPTION (-20001, 'MIN_RISK must be between 0 and 1 and MIN_EXPOSURE must be >= 0');
    res RESULTSET;
BEGIN
    IF (MIN_RISK IS NULL OR MIN_RISK < 0 OR MIN_RISK > 1 OR MIN_EXPOSURE IS NULL OR MIN_EXPOSURE < 0) THEN
        RAISE invalid_param;
    END IF;

    CREATE OR REPLACE TEMPORARY TABLE INSURANCE.ECOM.TMP_HIGH_RISK_CLAIMS AS
    WITH fa AS (
        SELECT claim_id, MAX(risk_score) AS max_risk, COUNT(*) AS alert_count, SUM(exposure_amount) AS total_exposure
        FROM INSURANCE.ECOM.FRAUD_ALERTS
        WHERE risk_score >= :MIN_RISK AND status IN ('NEW', 'INVESTIGATING')
        GROUP BY claim_id
    )
    SELECT c.claim_id, c.claim_type, c.claim_amount, fa.max_risk, fa.alert_count, fa.total_exposure
    FROM INSURANCE.ECOM.CLAIMS c
    JOIN fa ON fa.claim_id = c.claim_id
    WHERE fa.total_exposure >= :MIN_EXPOSURE;

    res := (SELECT claim_type, COUNT(*), SUM(claim_amount), ROUND(AVG(max_risk), 4)::FLOAT, SUM(total_exposure),
                   RANK() OVER (ORDER BY COUNT(*) DESC)
            FROM INSURANCE.ECOM.TMP_HIGH_RISK_CLAIMS
            GROUP BY claim_type
            ORDER BY 2 DESC);
    RETURN TABLE(res);
END;
$$;
