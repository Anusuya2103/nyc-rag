import json, os
def test_ge_results():
    p = "data/quality/results.json"
    if os.path.exists(p):
        d = json.load(open(p))
        assert d.get("silver", {}).get("success", False) is True
