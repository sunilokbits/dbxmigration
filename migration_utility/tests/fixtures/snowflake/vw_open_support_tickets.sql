CREATE OR REPLACE VIEW INSURANCE.ECOM.VW_OPEN_SUPPORT_TICKETS AS
SELECT t.ticket_id, t.opened_ts, t.category, t.priority, t.status, t.channel,
       DATEDIFF('day', t.opened_ts, CURRENT_TIMESTAMP()) AS age_days,
       c.customer_id, c.customer_name, c.loyalty_tier
FROM INSURANCE.ECOM.SUPPORT_TICKETS t
JOIN INSURANCE.ECOM.CUSTOMERS c ON c.customer_id = t.customer_id
WHERE t.status IN ('OPEN', 'IN_PROGRESS', 'ESCALATED')
