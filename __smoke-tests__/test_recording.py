"""Offline regressions for request-aware attachment sanitization."""

import importlib.util
import json
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from threading import Thread
from urllib.parse import parse_qs, urlsplit

import pytest
import requests
import yaml
from faker import Faker
from vcr.errors import CannotOverwriteExistingCassetteException
from vcr.request import Request


spec = importlib.util.spec_from_file_location("record_vcr", Path(__file__).with_name("record-vcr.py"))
record_vcr = importlib.util.module_from_spec(spec)
spec.loader.exec_module(record_vcr)


@pytest.fixture
def runner(tmp_path):
    case = tmp_path / "attachment_test"
    (case / "fixtures").mkdir(parents=True)
    (case / "config.json").write_text(json.dumps({
        "bill_attachments_suitelet_url": "http://127.0.0.1/download?script=118&ns-at=private-token",
        "bill_attachments_restlet_url": "http://127.0.0.1/list?download_token=private-token",
    }))
    return record_vcr.NetsuiteTestRunner(case.name, str(tmp_path))


def test_capture_sanitize_and_offline_replay(runner):
    """Only real download requests get placeholders; errors retain scrubbed structure."""
    payloads = {
        "pdf": (200, "Application/PDF; charset=UTF-8", b"%PDF-1.4\n\xffPrivate document"),
        "text": (200, "text/plain;charset=utf-8", b"Private document"),
        "markup": (200, "text/plain", b"<html>Private document</html>"),
        "error": (403, "application/json", b'{"message":"Private error","id":"42"}'),
        "api": (200, "application/json", b'{"name":"Private customer","id":"71"}'),
    }

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            query = parse_qs(urlsplit(self.path).query)
            key = query["fileId"][0] if "fileId" in query else "api"
            status, content_type, body = payloads[key]
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{server.server_port}"
    config_path = Path(runner.test_case_path) / "config.json"
    config = json.loads(config_path.read_text())
    config["bill_attachments_suitelet_url"] = base + "/download?script=118&ns-at=private-token"
    config_path.write_text(json.dumps(config))
    runner = record_vcr.NetsuiteTestRunner(runner.test_case, runner.script_dir)
    urls = [
        base + f"/download?script=118&ns-at=private-token&fileId={key}"
        "&requestId=random&download_token=private-token"
        for key in ("pdf", "text", "markup", "error")
    ] + [base + "/api"]
    try:
        with runner.vcr_use_cassette(["requestId"]):
            for url in urls:
                requests.get(url, timeout=5)
    finally:
        server.shutdown()
        server.server_close()
        thread.join()

    # Assert capture independently, before post-record sanitization can mask a hook bug.
    cassette = yaml.safe_load(Path(runner.vcr_cassette_path).read_text())
    captured = [i["response"]["body"]["string"] for i in cassette["interactions"]]
    assert captured[:3] == [
        "%PDF-1.4\n% Fake smoke-test attachment\n%%EOF\n",
        "Synthetic smoke-test attachment\n",
        "Synthetic smoke-test attachment\n",
    ]
    assert captured[3:] == [payloads["error"][2].decode(), payloads["api"][2].decode()]

    runner.sanitize_cassette()
    assert "private-token" not in Path(runner.vcr_cassette_path).read_text()
    assert "private-token" not in config_path.read_text()
    # The HTTP server is stopped: these requests must replay without contacting it.
    with runner.vcr_use_cassette(["requestId"]):
        replay = [requests.get(url.replace("private-token", "fake-token"), timeout=5) for url in urls]
    assert replay[0].content == b"%PDF-1.4\n% Fake smoke-test attachment\n%%EOF\n"
    assert [r.content for r in replay[1:3]] == [b"Synthetic smoke-test attachment\n"] * 2
    assert replay[3].status_code == 403
    assert replay[3].json()["id"] == "42"
    assert replay[3].json()["message"] != "Private error"
    assert replay[4].json()["id"] == "71"
    assert replay[4].json()["name"] != "Private customer"


def test_replay_rejects_changed_suiteql(runner):
    url = "https://1234567.suitetalk.api.netsuite.com/services/rest/query/v1/suiteql?offset=0&limit=1000"
    Path(runner.vcr_cassette_path).write_text(yaml.safe_dump({"version": 1, "interactions": [{
        "request": {"method": "POST", "uri": url, "headers": {},
                    "body": json.dumps({"q": "SELECT id FROM t WHERE d>1"})},
        "response": {"status": {"code": 200, "message": "OK"},
                     "headers": {"Content-Type": ["application/json"]}, "body": {"string": "{}"}},
    }]}))

    with runner.vcr_use_cassette([]):
        assert requests.post(url, json={"q": "SELECT id FROM t WHERE d>1"}).json() == {}
    with runner.vcr_use_cassette([]), pytest.raises(CannotOverwriteExistingCassetteException):
        requests.post(url, json={"q": "SELECT id FROM t WHERE d>=1"})


@pytest.mark.parametrize("uri,method,status", [
    ("http://127.0.0.1/api", "GET", 200),
    ("http://127.0.0.1/download?script=118&fileId=1&download_token=x", "GET", 403),
    ("http://127.0.0.1/download?script=999&fileId=1&download_token=x", "GET", 200),
    ("http://127.0.0.1/download?script=118&fileId=1&download_token=x", "POST", 200),
    ("http://127.0.0.1/download?script=118", "GET", 200),
])
def test_non_download_text_keeps_normal_fail_closed_scrubbing(runner, uri, method, status):
    request = {"uri": uri, "method": method}
    response = {
        "body": {"string": b"Private text, not a document"},
        "headers": {"content-type": ["text/plain"]},
        "status": {"code": status},
    }
    runner.before_record_request(Request(method, uri, None, {}))
    assert runner.before_record_response(response)["body"]["string"] == b"Private text, not a document"
    with pytest.raises(NotImplementedError, match="refusing to leave HTML/plain text unscrubbed"):
        runner.scrub_response_body("Private text, not a document", Faker(), {}, request, response)
