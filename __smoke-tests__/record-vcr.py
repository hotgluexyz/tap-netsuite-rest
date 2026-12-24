"""Offline-replayable NetSuite smoke cases and narrowly scoped scrub rules."""

import base64
import json
import os
import re
import sys
from pathlib import Path
from urllib.parse import parse_qs, urlsplit, urlunsplit

import vcr
import xmltodict
from faker import Faker
from hotglue_smoke_test.vcr.sanitize import (
    _apply_body_scrub,
    _update_content_length,
    load_cassette,
    scrub_request_body,
    write_cassette,
)
from hotglue_smoke_test.vcr.tap import VCRTapTestRunner


def same_suiteql(r1, r2):
    """SuiteQL pages share one URL; the window and filters live only in the query text."""
    if r1.path.endswith("/suiteql") and r2.path.endswith("/suiteql"):
        q1, q2 = json.loads(r1.body)["q"], json.loads(r2.body)["q"]
        assert q1 == q2, f"{q1} != {q2}"


vcr.default_vcr.register_matcher("suiteql", same_suiteql)
vcr.default_vcr.match_on = (*vcr.default_vcr.match_on, "suiteql")


class NetsuiteTestRunner(VCRTapTestRunner):
    """Replay NetSuite fixtures offline and scrub newly recorded customer data."""

    FAKE_ATTACHMENT = "%PDF-1.4\n% Fake smoke-test attachment\n%%EOF\n"
    FAKE_TEXT_ATTACHMENT = "Synthetic smoke-test attachment\n"

    # Pagination controls, relational IDs used in child queries, and dynamic field types.
    PRESERVE_KEYS = {
        "count", "hasMore", "offset", "totalResults", "id", "internalid", "transaction",
        "mainaddress", "returnaddress",
        "defaultshippingaddress", "defaultbillingaddress", "scriptid", "fieldvaluetype",
        "fieldtype", "file_id", "recordid", "nkey", "accountingbook",
        "subscriptionchangeorder", "subscriptionline", "detail",
    }
    PRESERVE_VALUES = {"T", "F", True, False}
    TOKEN_KEYS = [
        *VCRTapTestRunner.TOKEN_KEYS, "consumerKey", "signature", "nonce",
        "download_token", "redirect_uri",
    ]
    FILTER_HEADERS = [
        *VCRTapTestRunner.FILTER_HEADERS, "cookie", "x-n-operationid", "x-n-identifier",
        "report-to", "nel", "content-disposition",
    ]

    def __init__(self, test_case, script_dir):
        super().__init__(test_case, script_dir)
        config = json.loads((Path(self.test_case_path) / "config.json").read_text())
        self.attachment_download_url = config.get("bill_attachments_suitelet_url", "")
        self._recording_request = None

    def module(self):
        """Return the tap's importable module name."""
        return "tap_netsuite_rest"

    def launch(self):
        """Import and run the tap after the harness configures its environment."""
        from tap_netsuite_rest.tap import TapNetSuite

        TapNetSuite.cli()

    def sanitize_cassette(self):
        """Keep request/response context while using the harness's body scrubbers."""
        faker = Faker()
        Faker.seed(hash(self.test_case) & 0xFFFFFFFF)
        cache = {}
        cassette = load_cassette(self.vcr_cassette_path)
        for interaction in cassette.get("interactions", []):
            request, response = interaction["request"], interaction["response"]
            if request.get("body") is not None:
                request["body"] = _apply_body_scrub(
                    request["body"], lambda body: scrub_request_body(body, set(self.TOKEN_KEYS))
                )
                _update_content_length(request.get("headers", {}), request["body"])
            if response.get("body") is not None:
                # Replace binary downloads before the harness decodes response bytes.
                placeholder = self.attachment_placeholder(request, response)
                if placeholder is not None:
                    response["body"]["string"] = placeholder
                response["body"] = _apply_body_scrub(
                    response["body"],
                    lambda body: self.scrub_response_body(body, faker, cache, request, response),
                )
                _update_content_length(response.get("headers", {}), response["body"])
            request["uri"] = self.scrub_uri(request["uri"])
        write_cassette(self.vcr_cassette_path, cassette)
        config_path = Path(self.test_case_path) / "config.json"
        config = json.loads(config_path.read_text())
        for key in ("bill_attachments_restlet_url", "bill_attachments_suitelet_url"):
            if key in config:
                config[key] = self.scrub_uri(config[key])
        config_path.write_text(json.dumps(config, indent=4) + "\n")

    def before_record_request(self, request):
        """Remember the download request; the inherited transport lock serializes sends."""
        self._recording_request = {"method": request.method, "uri": request.uri}
        return super().before_record_request(request)

    def attachment_placeholder(self, request, response):
        """Identify successful Suitelet downloads, not arbitrary text or API errors."""
        if request is None or request["method"] != "GET" or not self.attachment_download_url:
            return None
        configured = urlsplit(self.attachment_download_url)
        actual = urlsplit(request["uri"])
        if (actual.scheme, actual.netloc, actual.path) != (
            configured.scheme, configured.netloc, configured.path
        ):
            return None
        query = parse_qs(actual.query, keep_blank_values=True)
        for key, values in parse_qs(configured.query, keep_blank_values=True).items():
            if key not in {"ns-at", "h", "download_token"} and query.get(key) != values:
                return None
        # requestId is deliberately filtered out by the RESTlet replay case.
        if not {"fileId", "download_token"} <= query.keys():
            return None
        if not 200 <= response["status"]["code"] < 300:
            return None
        headers = response.get("headers", {})
        content_type = next((v[0] for k, v in headers.items() if k.lower() == "content-type"), "")
        if "type=error" in content_type.lower():
            return None
        if content_type.split(";", 1)[0].strip().lower() == "application/pdf":
            return self.FAKE_ATTACHMENT
        return self.FAKE_TEXT_ATTACHMENT

    def before_record_response(self, response):
        """Replace only download payloads, selecting PDF or neutral synthetic content."""
        response = super().before_record_response(response)
        placeholder = self.attachment_placeholder(self._recording_request, response)
        if placeholder is not None:
            body = response["body"]["string"]
            response["body"]["string"] = (
                placeholder.encode("utf-8") if isinstance(body, bytes) else placeholder
            )
        return response

    def scrub_uri(self, uri):
        """Replace attachment download tokens."""
        parts = urlsplit(uri)
        query = re.sub(r"(?i)(download_token|ns-at|h)=([^&]*)", r"\1=fake-token", parts.query)
        return urlunsplit(parts._replace(query=query))

    def scrub_response_body(self, body, faker, cache, request=None, response=None):
        """Fake response data while retaining protocol and incremental controls."""
        if request is not None and response is not None:
            placeholder = self.attachment_placeholder(request, response)
            if placeholder is not None:
                return placeholder
        scrubbed = super().scrub_response_body(body, faker, cache)
        if body.lstrip().startswith(("{", "[")):
            return json.dumps(self.restore_controls(json.loads(body), json.loads(scrubbed)))
        scrubbed = xmltodict.unparse(self.restore_controls(
            xmltodict.parse(body), xmltodict.parse(scrubbed)
        ))
        # SOAP content is base64 encoded; random strings are not a valid replacement file.
        return re.sub(
            r"(<docFileCab:content[^>]*>).*?(</docFileCab:content>)",
            lambda m: m[1] + base64.b64encode(b"Fake smoke-test attachment\n").decode() + m[2],
            scrubbed, flags=re.DOTALL,
        )

    def restore_controls(self, original, scrubbed, in_address=False):
        """Restore structural values needed for pagination, schemas, and fallbacks."""
        if isinstance(original, dict):
            # Vendor metadata schemas drive types and field selection, not customer records.
            if "properties" in original and original.get("type") == "object":
                return original
            restored = {
                key: self.restore_controls(
                    value, scrubbed[key],
                    in_address or key.lower() in {
                        "billingaddress", "shippingaddress", "addr1", "addr2", "addr3",
                        "addrtext", "addressee",
                    },
                )
                for key, value in original.items()
            }
            for key, value in original.items():
                if key == "download_token":
                    restored[key] = "fake-token"
                # Personal dates are not transaction/replication boundaries.
                if key.lower() in {"hiredate", "birthdate", "dateofbirth", "dob"} and value:
                    restored[key] = "2000-01-01"
                # Keep numeric address references, not formatted addresses.
                if (
                    key.lower() in {"billingaddress", "shippingaddress"}
                    and isinstance(value, (str, int))
                    and re.fullmatch(r"-?\d+", str(value))
                ):
                    restored[key] = value
            return restored
        if isinstance(original, list):
            return [self.restore_controls(value, fake, in_address)
                    for value, fake in zip(original, scrubbed)]
        # NetSuite infers dates as incremental boundaries; address text is never one.
        if not in_address and isinstance(original, str) and re.fullmatch(
            r"(?:\d{4}-\d{2}-\d{2}|\d{1,2}/\d{1,2}/\d{4})(?:[T ].*)?", original
        ):
            return original
        return scrubbed


if __name__ == "__main__":
    # get_schema builds the TO_CHAR column list from a set; a fixed seed keeps SuiteQL text stable across record/replay.
    if os.environ.get("PYTHONHASHSEED") != "0":
        os.execve(sys.executable, [sys.executable, *sys.argv], {**os.environ, "PYTHONHASHSEED": "0"})
    NetsuiteTestRunner.main()
