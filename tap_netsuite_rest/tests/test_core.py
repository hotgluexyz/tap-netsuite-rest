"""Tests standard tap features using the built-in SDK tests library."""

import datetime
import json
from urllib.parse import parse_qs, urlsplit

import requests

from hotglue_singer_sdk.testing import get_standard_tap_tests

from tap_netsuite_rest import tap as tap_module
from tap_netsuite_rest.tap import TapNetSuite

SAMPLE_CONFIG = {
    "start_date": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d")
    # TODO: Initialize minimal tap config
}


# Run standard built-in tap tests from the SDK:
def test_standard_tap_tests():
    """Run standard tap tests from the SDK."""
    tests = get_standard_tap_tests(TapNetSuite, config=SAMPLE_CONFIG)
    for test in tests:
        test()


def test_discovery_preserves_custom_fields_across_pages(monkeypatch):
    """Discovery includes typed custom fields beyond the first and second pages."""
    fields = [
        {"scriptid": f"custbody_example_{i}", "fieldvaluetype": "Integer Number"}
        for i in range(201)
    ]
    seen_offsets = set()

    def send(session, request, **kwargs):
        query = json.loads(request.body)["q"]
        if query == "SELECT * FROM customfield":
            params = parse_qs(urlsplit(request.url).query)
            offset, limit = int(params["offset"][0]), int(params["limit"][0])
            assert offset not in seen_offsets, "Custom-field discovery repeated a page"
            seen_offsets.add(offset)
            items = fields[offset:offset + limit]
            has_more = offset + limit < len(fields)
        else:
            offset, items, has_more = 0, [{"id": "1"}], False
        response = requests.Response()
        response.status_code = 200
        response._content = json.dumps({
            "items": items, "offset": offset, "hasMore": has_more,
        }).encode()
        return response

    monkeypatch.setattr(requests.Session, "send", send)
    monkeypatch.setattr(tap_module, "include_streams", ["BillsStream"])
    tap = TapNetSuite(config={
        "start_date": "2000-01-01T00:00:00Z",
        "ns_account": "test-account",
        "ns_consumer_key": "test-key", "ns_consumer_secret": "test-secret",
        "ns_token_key": "test-token", "ns_token_secret": "test-secret",
        "_discover_api_page_size": 100,
        "remove_unauthorized_streams": False,
    })
    properties = tap.catalog_dict["streams"][0]["schema"]["properties"]
    assert {name for name in properties if name.startswith("custbody_")} == {
        f"custbody_example_{i}" for i in range(201)
    }
    assert all("integer" in properties[f"custbody_example_{i}"]["type"] for i in range(201))
