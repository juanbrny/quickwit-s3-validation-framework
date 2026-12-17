"""HTTP 429 (Too Many Requests) counts as throttling, and the clients retry it as BYOC does.

Some stores, for example Oracle Cloud Infrastructure (OCI) Object Storage,
answer 429 TooManyRequests where AWS S3 answers 503 SlowDown.
"""

import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from src.qw_s3_client import (
    MAX_ATTEMPTS, QwS3Client, QwS3Config, _retry_too_many_requests, is_throttle,
)
from src.synthetic_pass import _is_throttle

TOO_MANY = b"<?xml version='1.0'?><Error><Code>TooManyRequests</Code><Message>slow down</Message></Error>"


@pytest.mark.parametrize("code", ["SlowDown", "503", "429", "TooManyRequests", "TooManyRequestsException",
                                  "toomanyrequests", "RequestLimitExceeded", "ThrottlingException"])
def test_slow_down_answers_count_as_throttling(code):
    assert is_throttle(code)
    assert _is_throttle(code)


@pytest.mark.parametrize("code", [None, "", "NoSuchKey", "AccessDenied", "500", "InternalError"])
def test_other_errors_are_not_throttling(code):
    assert not is_throttle(code)


class _Answer:
    def __init__(self, status, code=None):
        self.status_code = status
        self.code = code


def _retry(status, code=None, attempts=1):
    parsed = {"Error": {"Code": code}} if code else {}
    return _retry_too_many_requests(response=(_Answer(status), parsed), attempts=attempts)


def test_429_is_retried_until_the_last_attempt():
    for attempts in range(1, MAX_ATTEMPTS):
        delay = _retry(429, "TooManyRequests", attempts)
        assert delay is not None and 0 <= delay <= 2 ** (attempts - 1)
    assert _retry(429, "TooManyRequests", MAX_ATTEMPTS) is None


def test_other_answers_are_left_to_the_standard_retry_handler():
    for status, code in [(200, None), (404, "NoSuchKey"), (403, "AccessDenied"), (503, "SlowDown")]:
        assert _retry(status, code) is None
    assert _retry_too_many_requests(response=None, attempts=1) is None


class _TooManyThenOk(BaseHTTPRequestHandler):
    """Answers 429 to the first `fail` GET requests, then the object."""

    fail = 2
    seen = 0

    def do_GET(self):  # noqa: N802 (the name comes from BaseHTTPRequestHandler)
        type(self).seen += 1
        if type(self).seen <= type(self).fail:
            body, status = TOO_MANY, 429
        else:
            body, status = b"hello", 200
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_args):
        pass


@pytest.fixture
def too_many_server():
    _TooManyThenOk.seen = 0
    server = ThreadingHTTPServer(("127.0.0.1", 0), _TooManyThenOk)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield server
    server.shutdown()


def _client(server):
    endpoint = f"http://127.0.0.1:{server.server_address[1]}"
    return QwS3Client(QwS3Config.from_flavor("none", endpoint, "testing", "testing", "us-east-1"))


def test_the_client_retries_429_and_then_succeeds(too_many_server):
    _TooManyThenOk.fail = MAX_ATTEMPTS - 1
    result = _client(too_many_server).get_full("bucket", "key")
    assert result["ok"], result
    assert _TooManyThenOk.seen == MAX_ATTEMPTS


def test_the_client_gives_up_after_the_last_attempt(too_many_server):
    _TooManyThenOk.fail = 100
    result = _client(too_many_server).get_full("bucket", "key")
    assert not result["ok"]
    assert is_throttle(result["error"]), result
    assert _TooManyThenOk.seen == MAX_ATTEMPTS
