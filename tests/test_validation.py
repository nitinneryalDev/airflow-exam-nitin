from include.validation import clean_row


def make_row(**changes):
    # A valid row; each test changes one field.
    row = {"order_id": "1001", "customer_id": "C01", "order_date": "2026-11-01",
           "amount": "250.00", "status": "delivered"}
    row.update(changes)
    return row


def test_valid_row_is_cleaned():
    good, reason = clean_row(make_row())
    assert reason is None
    assert good["order_id"] == 1001
    assert good["status"] == "DELIVERED"


def test_status_is_trimmed_and_uppercased():
    good, _ = clean_row(make_row(status="  Delivered "))
    assert good["status"] == "DELIVERED"


def test_missing_order_id_rejected():
    good, reason = clean_row(make_row(order_id=""))
    assert good is None and reason == "bad order_id"


def test_non_integer_order_id_rejected():
    good, reason = clean_row(make_row(order_id="12ab"))
    assert good is None and reason == "bad order_id"


def test_empty_customer_rejected():
    good, reason = clean_row(make_row(customer_id="  "))
    assert good is None and reason == "missing customer_id"


def test_amount_not_a_number_rejected():
    good, reason = clean_row(make_row(amount="abc"))
    assert good is None and reason == "amount not a number"


def test_zero_and_negative_amount_rejected():
    for bad in ("0", "-15.00"):
        good, reason = clean_row(make_row(amount=bad))
        assert good is None and reason == "amount not greater than zero"
