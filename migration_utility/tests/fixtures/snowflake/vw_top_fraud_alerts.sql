CREATE OR REPLACE VIEW INSURANCE.ECOM.VW_TOP_FRAUD_ALERTS AS
SELECT f.alert_id, f.alert_ts, f.alert_type, f.risk_score, f.detection_source, f.status, f.exposure_amount,
       c.claim_id, c.claim_number, c.claim_amount, c.status AS claim_status
FROM INSURANCE.ECOM.FRAUD_ALERTS f
JOIN INSURANCE.ECOM.CLAIMS c ON c.claim_id = f.claim_id
WHERE f.risk_score >= 0.95 AND f.status IN ('NEW', 'INVESTIGATING')
