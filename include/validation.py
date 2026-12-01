from decimal import Decimal, InvalidOperation


def clean_row(row):
    """Return (clean_row, None) if valid, else (None, reason)."""
    order_id_text = (row.get("order_id") or "").strip()
    customer_id = (row.get("customer_id") or "").strip()
    amount_text = (row.get("amount") or "").strip()


    try:
        order_id = int(order_id_text)
    except ValueError:
        return None, "bad order_id"

    if not customer_id:
        return None, "missing customer_id"


    try:
        amount = Decimal(amount_text)
    except InvalidOperation:
        return None, "amount not a number"
    if not amount.is_finite() or amount <= 0:
        return None, "amount not greater than zero"

    
    return {
        "order_id": order_id,
        "customer_id": customer_id,
        "order_date": (row.get("order_date") or "").strip(),
        "amount": str(amount),
        "status": (row.get("status") or "").strip().upper(),
    }, None