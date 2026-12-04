"""Metering Marketplace (json-1.1) — one operation, BatchMeterUsage.

robotocore (the merged PR #554's endpoint contract is different) serves
this through the native metering_marketplace module; LocalStack offers
no parity route. The fork's live answer rides moto's backend: the
subscription maps are unreachable, so every record lands
CustomerNotSubscribed with a dash-free record id.
"""

import pytest

from tests.compatibility.conftest import make_client


@pytest.fixture
def mm():
    client = make_client("meteringmarketplace")
    try:
        yield client
    finally:
        client.close()


def test_batch_meter_usage_rides_the_fork_semantics(mm):
    response = mm.batch_meter_usage(
        ProductCode="prod-parity",
        UsageRecords=[
            {
                "Timestamp": "2026-12-07T00:00:00Z",
                "CustomerIdentifier": "cust-parity-1",
                "Dimension": "users",
                "Quantity": 1,
            }
        ],
    )
    results = response["Results"]
    assert len(results) == 1
    record = results[0]
    assert record["Status"] == "CustomerNotSubscribed"
    assert record["MeteringRecordId"], "dash-free record id always minted"
    assert record["UsageRecord"]["CustomerIdentifier"] == "cust-parity-1"
    assert record["UsageRecord"]["Dimension"] == "users"
    assert record["UsageRecord"]["Quantity"] == 1
    # moto's datetime round-trip: iso-T Z stamps re-emit with the
    # trailing +00:00 and a space separator. botocore's json-1.1 client
    # hands a datetime back, so assert on the wire shape via its repr.
    assert str(record["UsageRecord"]["Timestamp"]).endswith("+00:00")
    assert " " in str(record["UsageRecord"]["Timestamp"])
    assert response["UnprocessedRecords"] == []


def test_batch_meter_usage_empty_batch(mm):
    response = mm.batch_meter_usage(ProductCode="prod-parity", UsageRecords=[])
    assert response["Results"] == []
    assert response["UnprocessedRecords"] == []
