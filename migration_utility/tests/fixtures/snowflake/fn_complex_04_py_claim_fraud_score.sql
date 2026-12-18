CREATE OR REPLACE FUNCTION INSURANCE.ECOM.FN_COMPLEX_04_PY_CLAIM_FRAUD_SCORE(CLAIM_AMOUNT FLOAT, SUM_INSURED FLOAT, DAYS_SINCE_POLICY_START NUMBER, PRIOR_CLAIMS NUMBER, CLAIM_TYPE VARCHAR)
RETURNS OBJECT
LANGUAGE PYTHON
AS
$$
HIGH_RISK_TYPES = {"THEFT": 15, "FIRE": 12, "LIABILITY": 8, "ACCIDENT": 5}


def score(claim_amount, sum_insured, days_since_policy_start, prior_claims, claim_type):
    reasons = []
    points = 0.0
    ratio = (claim_amount or 0) / sum_insured if sum_insured else 0
    if ratio >= 0.8:
        points += 35
        reasons.append("claim near or above sum insured")
    elif ratio >= 0.4:
        points += 15
        reasons.append("large claim relative to coverage")
    if days_since_policy_start is not None and days_since_policy_start < 60:
        points += 25
        reasons.append("claim filed within 60 days of policy start")
    prior = prior_claims or 0
    if prior >= 3:
        points += min(30, prior * 6)
        reasons.append(f"{prior} prior claims")
    type_points = HIGH_RISK_TYPES.get((claim_type or "").upper(), 0)
    if type_points:
        points += type_points
        reasons.append(f"high-risk claim type {claim_type.upper()}")
    total = round(min(points, 100.0), 1)
    band = "HIGH" if total >= 60 else "MEDIUM" if total >= 30 else "LOW"
    return {"score": total, "band": band, "reasons": reasons}
$$;
