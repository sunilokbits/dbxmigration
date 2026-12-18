CREATE OR REPLACE PROCEDURE INSURANCE.ECOM.SP_MEDIUM_01_CUSTOMER_SUMMARY(CUST_ID NUMBER)
RETURNS VARCHAR
LANGUAGE SQL
AS
$$
DECLARE
    cust_name VARCHAR;
    tier VARCHAR;
    policy_count NUMBER;
    active_policies NUMBER;
    claim_count NUMBER;
    claimed NUMBER(18,2);
BEGIN
    SELECT MAX(customer_name), MAX(loyalty_tier) INTO :cust_name, :tier
    FROM INSURANCE.ECOM.CUSTOMERS WHERE customer_id = :CUST_ID;

    IF (cust_name IS NULL) THEN
        RETURN 'Customer ' || CUST_ID || ' not found';
    END IF;

    SELECT COUNT(*), COUNT_IF(status = 'ACTIVE') INTO :policy_count, :active_policies
    FROM INSURANCE.ECOM.POLICIES WHERE customer_id = :CUST_ID;

    SELECT COUNT(*), COALESCE(SUM(claim_amount), 0) INTO :claim_count, :claimed
    FROM INSURANCE.ECOM.CLAIMS WHERE customer_id = :CUST_ID;

    RETURN cust_name || ' (' || tier || '): ' || policy_count || ' policies (' || active_policies || ' active), '
           || claim_count || ' claims totalling ' || claimed;
END;
$$;
