"""Accounts metadata discovery preserves the existing SuiteQL field contract."""

import json

import pytest
import requests

from tap_netsuite_rest import tap as tap_module
from tap_netsuite_rest.tap import TapNetSuite


@pytest.mark.parametrize("remove_unauthorized_streams", [True, False])
def test_accounts_metadata_discovery(monkeypatch, remove_unauthorized_streams):
    monkeypatch.setattr(tap_module, "include_streams", ["AccountsStream"])

    def send(session, request, **kwargs):
        response = requests.Response()
        response.status_code = 200
        response.request = request
        if request.method == "GET":
            data = {"properties": {
                "id": {"type": "integer"},
                "balance": {"type": "number"},
                "sspecacct": {"type": "object"},
                "cseg_region": {"type": "object"},
                "cseg_channel": {"type": "object"},
                "openingbalance": {"type": "number"},
                "billableexpensesacct": {"type": "object"},
                "acctname": {"type": "string"},
                "isinactive": {"type": "boolean"},
            }}
        else:
            data = {"items": [{"id": "7"}], "hasMore": False, "offset": 0}
        response._content = json.dumps(data).encode()
        return response

    monkeypatch.setattr(requests.Session, "send", send)
    tap = TapNetSuite(config={
        "ns_account": "test",
        "ns_consumer_key": "test",
        "ns_consumer_secret": "test",
        "ns_token_key": "test",
        "ns_token_secret": "test",
        "remove_unauthorized_streams": remove_unauthorized_streams,
    })

    catalog = tap.catalog_dict
    assert len(catalog["streams"]) == 1
    accounts = catalog["streams"][0]
    assert accounts["key_properties"] == ["id"]
    properties = accounts["schema"]["properties"]
    string_fields = {
        "id", "parent", "accttype", "acctnumber", "class", "department",
        "currency", "generalrate", "fullname", "balance", "fxbalance",
        "sspecacct", "cashflowrate", "location", "subsidiary",
        "cseg_region", "cseg_channel",
    }
    assert set(properties) == string_fields | {
        "openingbalance", "billableexpensesacct", "acctname", "isinactive",
    }
    for field in string_fields | {"acctname"}:
        assert properties[field] == {"type": ["string", "null"]}
    assert properties["openingbalance"] == {"type": ["number", "null"]}
    assert properties["billableexpensesacct"] == {"type": ["object", "string", "null"]}
    assert properties["isinactive"] == {"type": ["boolean", "null"]}
