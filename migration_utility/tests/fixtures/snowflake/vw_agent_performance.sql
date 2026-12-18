CREATE OR REPLACE VIEW INSURANCE.ECOM.VW_AGENT_PERFORMANCE AS
WITH perf AS (
    SELECT agent_id, COUNT(*) AS policies_written, SUM(annual_premium) AS premium_written
    FROM INSURANCE.ECOM.POLICIES GROUP BY 1
)
SELECT a.agent_id, a.agent_name, a.agent_level, a.commission_rate,
       COALESCE(perf.policies_written, 0) AS policies_written, COALESCE(perf.premium_written, 0) AS premium_written,
       ROUND(COALESCE(perf.premium_written, 0) * a.commission_rate / 100, 2) AS est_commission,
       RANK() OVER (ORDER BY COALESCE(perf.premium_written, 0) DESC) AS premium_rank
FROM INSURANCE.ECOM.AGENTS a
LEFT JOIN perf ON perf.agent_id = a.agent_id
