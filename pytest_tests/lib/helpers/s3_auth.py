import http.client
import ssl
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from xml.etree import ElementTree

import base58
import botocore.auth
import pytest
from botocore.auth import S3SigV4Auth, S3SigV4QueryAuth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials
from botocore.exceptions import ClientError

UNSIGNED_PAYLOAD_TRAILER = "STREAMING-UNSIGNED-PAYLOAD-TRAILER"
SIGNED_PAYLOAD_TRAILER = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER"
UNSUPPORTED_SUBRESOURCES = ("analytics", "inventory", "metrics", "intelligent-tiering")


def utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


@contextmanager
def sign_at(when: datetime) -> Iterator[None]:
    """Make botocore sign this call with ``when`` as ``X-Amz-Date``."""
    real_module = botocore.auth.datetime

    class _Clock(real_module.datetime):
        @classmethod
        def utcnow(cls):
            return when

    class _DatetimeModule:
        datetime = _Clock

        def __getattr__(self, name: str):
            return getattr(real_module, name)

    botocore.auth.datetime = _DatetimeModule()
    try:
        yield
    finally:
        botocore.auth.datetime = real_module


def contract_access_key() -> str:
    """A 16-byte contract id. Base58 never contains ``0``, so this is not a legacy address."""
    return base58.b58encode(b"\x11" * 16).decode()


def legacy_access_key() -> str:
    """A ``cid0oid`` key for a container and object that are not an access box."""
    container_id = base58.b58encode(b"\x11" * 32).decode()
    object_id = base58.b58encode(b"\x22" * 32).decode()
    return f"{container_id}0{object_id}"


def replace_query(url: str, **params: str | None) -> str:
    parts = urlsplit(url)
    query = dict(parse_qsl(parts.query, keep_blank_values=True))
    for key, value in params.items():
        if value is None:
            query.pop(key, None)
        else:
            query[key] = value
    return urlunsplit(parts._replace(query=urlencode(query)))


def post_form(date: str) -> tuple[bytes, str]:
    boundary = "----neofs-status-codes"
    fields = (
        ("key", "posted-object"),
        ("policy", "e30="),
        ("x-amz-credential", "key/20151229/us-east-1/s3/aws4_request"),
        ("x-amz-date", date),
        ("x-amz-signature", "00"),
    )
    chunks = []
    for name, value in fields:
        chunks.append(f'--{boundary}\r\nContent-Disposition: form-data; name="{name}"\r\n\r\n{value}\r\n')
    chunks.append(f"--{boundary}--\r\n")
    return "".join(chunks).encode(), f"multipart/form-data; boundary={boundary}"


def s3_object_url(client, bucket: str, object_key: str) -> str:
    endpoint = client.meta.endpoint_url.rstrip("/")
    return f"{endpoint}/{bucket}/{object_key}"


class _FixedPayload(S3SigV4Auth):
    def __init__(self, credentials: Credentials, service_name: str, region_name: str, payload_hash: str) -> None:
        super().__init__(credentials, service_name, region_name)
        self._payload_hash = payload_hash

    def payload(self, request: AWSRequest) -> str:
        return self._payload_hash


def sign_s3_request(
    credentials: Credentials,
    method: str,
    url: str,
    headers: dict,
    region: str,
    presign: bool = False,
    expires: int = 600,
    payload_hash: str | None = None,
) -> tuple[str, dict]:
    """Sign ``headers``, including ``User-Agent``, which botocore otherwise skips.

    ``payload_hash`` replaces the ``x-amz-content-sha256`` value the signer would
    compute, so a streaming trailer declaration can be signed.
    """
    if presign and payload_hash is not None:
        raise ValueError("payload_hash is not supported with presign=True")

    request = AWSRequest(method=method, url=url, headers=dict(headers))
    if presign:
        signer = S3SigV4QueryAuth(credentials, "s3", region, expires=expires)
    elif payload_hash is not None:
        signer = _FixedPayload(credentials, "s3", region, payload_hash)
    else:
        signer = S3SigV4Auth(credentials, "s3", region)
    blacklist = botocore.auth.SIGNED_HEADERS_BLACKLIST
    saved = list(blacklist)
    blacklist[:] = [name for name in saved if name != "user-agent"]
    try:
        signer.add_auth(request)
    finally:
        blacklist[:] = saved
    prepared = request.prepare()
    signed = {
        key: value.decode() if isinstance(value, (bytes, bytearray)) else str(value)
        for key, value in prepared.headers.items()
    }
    return prepared.url, signed


def send_s3_request(method: str, url: str, headers: dict, body: bytes | None = None) -> tuple[int, bytes]:
    parts = urlsplit(url)
    path = parts.path or "/"
    if parts.query:
        path = f"{path}?{parts.query}"
    context = ssl._create_unverified_context()
    connection = http.client.HTTPSConnection(parts.hostname, parts.port, context=context, timeout=60)
    try:
        connection.request(method, path, body=body, headers=headers)
        response = connection.getresponse()
        return response.status, response.read()
    finally:
        connection.close()


def assert_s3_http_error(
    status: int,
    body: bytes,
    code: str,
    message: str | None = None,
    expected_status: int = 403,
) -> None:
    assert status == expected_status, f"expected {expected_status}, got {status}: {body!r}"
    error_code, error_message = _s3_error(body)
    assert error_code == code, body
    if message is not None:
        assert message in error_message, body


def assert_s3_client_error(func: Callable[[], Any], code: str, status: int) -> None:
    with pytest.raises(ClientError) as caught:
        func()
    response = caught.value.response
    assert response["Error"]["Code"] == code, response
    assert response["ResponseMetadata"]["HTTPStatusCode"] == status, response


def _s3_error(body: bytes) -> tuple[str, str]:
    root = ElementTree.fromstring(body)

    def _text(name: str) -> str:
        for child in root:
            tag = child.tag.rsplit("}", 1)[-1]
            if tag == name:
                return child.text or ""
        return ""

    return _text("Code"), _text("Message")
