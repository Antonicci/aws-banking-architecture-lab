import json
from src.lambdas.transaction_api.handler import handler

def event(method="POST", path="/transactions", body=None):
    return {"requestContext": {"http": {"method": method}}, "rawPath": path, "body": body}

def test_health():
    assert handler(event("GET", "/health"), None)["statusCode"] == 200

def test_acceptance():
    result = handler(event(body=json.dumps({"reference": "demo-1", "amount": "10.25"})), None)
    assert result["statusCode"] == 202
    assert json.loads(result["body"])["amount"] == "10.25"

def test_reject_bad_amount():
    assert handler(event(body=json.dumps({"reference": "demo", "amount": "-1"})), None)["statusCode"] == 422

def test_reject_extra_precision():
    assert handler(event(body=json.dumps({"reference": "demo", "amount": "1.001"})), None)["statusCode"] == 422

def test_reject_invalid_json():
    assert handler(event(body="{broken"), None)["statusCode"] == 400

def test_reject_bad_reference():
    assert handler(event(body=json.dumps({"amount": "10"})), None)["statusCode"] == 422

def test_unknown_route():
    assert handler(event("GET", "/other"), None)["statusCode"] == 404
