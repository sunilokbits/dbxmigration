CREATE OR REPLACE PROCEDURE INSURANCE.ECOM.SP_MEDIUM_03_RENEW_POLICY(POLICY_ID_IN NUMBER, EXTEND_MONTHS NUMBER)
RETURNS VARCHAR
LANGUAGE SQL
AS
$$
DECLARE
    cur_status VARCHAR;
    cur_end DATE;
    new_end DATE;
BEGIN
    IF (EXTEND_MONTHS IS NULL OR EXTEND_MONTHS NOT BETWEEN 1 AND 60) THEN
        RETURN 'EXTEND_MONTHS must be between 1 and 60';
    END IF;

    SELECT MAX(status), MAX(end_date) INTO :cur_status, :cur_end
    FROM INSURANCE.ECOM.POLICIES WHERE policy_id = :POLICY_ID_IN;

    IF (cur_status IS NULL) THEN
        RETURN 'Policy ' || POLICY_ID_IN || ' not found';
    ELSEIF (cur_status = 'CANCELLED') THEN
        RETURN 'Policy ' || POLICY_ID_IN || ' is CANCELLED and cannot be renewed';
    END IF;

    new_end := DATEADD('month', EXTEND_MONTHS, GREATEST(cur_end, CURRENT_DATE()));

    UPDATE INSURANCE.ECOM.POLICIES
       SET end_date = :new_end, status = 'ACTIVE'
     WHERE policy_id = :POLICY_ID_IN;

    RETURN 'Policy ' || POLICY_ID_IN || ' renewed: ' || cur_status || ' -> ACTIVE, end date ' || cur_end || ' -> ' || new_end;
END;
$$;
