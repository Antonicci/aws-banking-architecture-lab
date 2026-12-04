"""Simulated transaction intake - never transfers money."""
import json
import re
import uuid
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

def reply(status, payload):
    return {"statusCode": status, "headers": {"content-type": "application/json"}, "body": json.dumps(payload)}

def handler(event, context):
    method = (event.get("requestContext") or {}).get("http", {}).get("method")
    path = event.get("rawPath")
    if method == "GET" and path == "/health":
        return reply(200, {"status": "ok"})
    if method != "POST" or path != "/transactions":
        return reply(404, {"error": "not_found"})
    try:
        data = json.loads(event.get("body") or "{}")
    except (ValueError, TypeError):
        return reply(400, {"error": "invalid_json"})
    if not isinstance(data, dict):
        return reply(422, {"error": "invalid_payload"})
    reference = data.get("reference")
    raw_amount = data.get("amount")
    if not isinstance(reference, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", reference):
        return reply(422, {"error": "invalid_reference"})
    if isinstance(raw_amount, bool) or not isinstance(raw_amount, (str, int, float)):
        return reply(422, {"error": "invalid_amount"})
    try:
        amount = Decimal(str(raw_amount))
    except InvalidOperation:
        return reply(422, {"error": "invalid_amount"})
    if not amount.is_finite() or amount <= 0 or amount > 1000000 or amount.as_tuple().exponent < -2:
        return reply(422, {"error": "invalid_amount"})
    transaction_id = str(uuid.uuid4())
    print(json.dumps({"event": "transaction_received", "transaction_id": transaction_id}))
    return reply(202, {
        "transactionId": transaction_id, "reference": reference,
        "amount": f"{amount:.2f}", "currency": "BRL",
        "status": "ACCEPTED", "receivedAt": datetime.now(timezone.utc).isoformat(),
        "disclaimer": "Simulated only. No durable storage or financial transfer."
    })
