"""Unit tests for Utility360 entity matching similarity and thresholds."""


def levenshtein(a: str, b: str) -> int:
    if len(a) < len(b):
        return levenshtein(b, a)
    if not b:
        return len(a)
    prev = list(range(len(b) + 1))
    for i, ca in enumerate(a):
        curr = [i + 1]
        for j, cb in enumerate(b):
            ins = prev[j + 1] + 1
            dele = curr[j] + 1
            sub = prev[j] + (ca != cb)
            curr.append(min(ins, dele, sub))
        prev = curr
    return prev[-1]


def similarity_score(a: str | None, b: str | None) -> float:
    if not a or not b:
        return 0.0
    max_len = max(len(a), len(b))
    if max_len == 0:
        return 0.0
    return 1.0 - (levenshtein(a, b) / max_len)


def compute_match_score(erp_meter: str, ops_meter: str, erp_name: str, ops_name: str, erp_addr: str, ops_addr: str) -> float:
    m = 1.0 if erp_meter == ops_meter else 0.0
    n = similarity_score(erp_name, ops_name)
    a = similarity_score(erp_addr, ops_addr)
    return round(0.50 * m + 0.30 * n + 0.20 * a, 4)


def test_erp001_naming_variation_scores_high_confidence():
    score = compute_match_score(
        "MTR1001", "MTR1001",
        "ABC UTILITIES", "ABC UTILITY SERVICES",
        "10 MAIN ROAD", "10 MAIN ROAD",
    )
    assert score >= 0.85


def test_erp003_naming_variation_routes_to_review():
    score = compute_match_score(
        "MTR1003", "MTR1003",
        "CITY POWER", "CITYPOWER LIMITED",
        "30 MAIN ROAD", "30 MAIN ROAD",
    )
    assert 0.60 <= score < 0.85
    assert score == 0.8412


def test_different_meter_cannot_be_high_confidence():
    score = compute_match_score(
        "MTR1001", "MTR9999",
        "ABC UTILITIES", "ABC UTILITIES",
        "10 MAIN ROAD", "10 MAIN ROAD",
    )
    assert score < 0.85
    assert score == 0.50
