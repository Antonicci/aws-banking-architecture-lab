import json
import re
from decimal import Decimal, InvalidOperation

def transform(raw):
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise ValueError("INVALID_OBJECT")
    ref = data.get("reference")
    if not isinstance(ref, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", ref):
        raise ValueError("INVALID_REFERENCE")
    if data.get("color") not in ("blue", "purple"):
        raise ValueError("INVALID_COLOR")
    try:
        amount = Decimal(str(data.get("amount")))
        if not amount.is_finite() or not 0 < amount <= 1000000 or amount != amount.quantize(Decimal("0.01")):
            raise ValueError("INVALID_AMOUNT")
    except InvalidOperation:
        raise ValueError("INVALID_AMOUNT") from None
    return {"reference": ref, "color": data["color"], "amount": str(amount.quantize(Decimal("0.01"))), "currency": "BRL", "status": "COMPLETED"}
