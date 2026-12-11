import uuid
from datetime import datetime, timedelta

import allure
import pytest
import requests
from botocore.credentials import Credentials
from botocore.exceptions import ClientError
from helpers.s3_auth import (
    SIGNED_PAYLOAD_TRAILER,
    UNSIGNED_PAYLOAD_TRAILER,
    UNSUPPORTED_SUBRESOURCES,
    assert_s3_client_error,
    assert_s3_http_error,
    contract_access_key,
    legacy_access_key,
    post_form,
    replace_query,
    s3_object_url,
    send_s3_request,
    sign_at,
    sign_s3_request,
    utc_now,
)
from helpers.wallet_helpers import create_wallet
from s3 import s3_object
from s3.s3_base import TestNeofsS3Base, configure_boto3_client, init_s3_credentials

PAYLOAD = b"signature-clock-payload"
USER_AGENT = "integrity-test/1.0"
WITHIN_SKEW = timedelta(minutes=5)
BEYOND_SKEW = timedelta(minutes=30)


def pytest_generate_tests(metafunc):
    if "s3_client" in metafunc.fixturenames:
        metafunc.parametrize("s3_client", ["boto3"], indirect=True)


class TestS3SignatureAndClock(TestNeofsS3Base):
    @allure.title("Test S3: zero Content-Length and User-Agent are signed")
    @pytest.mark.simple
    def test_s3_signed_zero_content_length_and_user_agent(self, bucket):
        object_key = "signed-zero-length"
        self.s3_client.put_object(Bucket=bucket, Key=object_key, Body=PAYLOAD)
        url = s3_object_url(self.s3_client, bucket, object_key)
        credentials = Credentials(self.access_key_id, self.secret_access_key)
        region = self.s3_client.meta.region_name or "us-east-1"

        for presign, label in ((False, "header authentication"), (True, "presigned URL")):
            with allure.step(f"{label} accepts a signed zero Content-Length and User-Agent"):
                signed_url, headers = sign_s3_request(
                    credentials,
                    "GET",
                    url,
                    {"Content-Length": "0", "User-Agent": USER_AGENT},
                    region,
                    presign=presign,
                )
                status, body = send_s3_request("GET", signed_url, headers)
                assert status == 200, body
                assert body == PAYLOAD

            with allure.step(f"{label} rejects a User-Agent that differs from the signature"):
                changed = dict(headers)
                changed["User-Agent"] = "integrity-test/other"
                status, body = send_s3_request("GET", signed_url, changed)
                assert_s3_http_error(status, body, "SignatureDoesNotMatch")

            with allure.step(f"{label} rejects a Content-Length that differs from the signature"):
                changed = dict(headers)
                changed["Content-Length"] = "1"
                status, body = send_s3_request("GET", signed_url, changed, body=b"x")
                assert_s3_http_error(status, body, "SignatureDoesNotMatch")

    @allure.title("Test S3: presigned URL signs headers besides Host")
    @pytest.mark.simple
    def test_s3_presigned_extra_headers(self, bucket):
        object_key = "presigned-extra-headers"
        url = self.s3_client.generate_presigned_url(
            "put_object",
            Params={
                "Bucket": bucket,
                "Key": object_key,
                "ContentType": "text/plain",
                "Metadata": {"color": "blue"},
            },
            ExpiresIn=600,
        )
        headers = {"Content-Type": "text/plain", "x-amz-meta-color": "blue"}

        with allure.step("A presigned upload with the signed headers is stored"):
            response = requests.put(url, data=PAYLOAD, headers=headers, timeout=60, verify=False)
            assert response.status_code == 200, response.text
            stored = self.s3_client.get_object(Bucket=bucket, Key=object_key)
            assert stored["Body"].read() == PAYLOAD
            assert stored["Metadata"].get("color") == "blue"
            assert stored["ContentType"] == "text/plain"

        with allure.step("A different value for a signed header is rejected"):
            response = requests.put(
                url,
                data=PAYLOAD,
                headers={"Content-Type": "text/plain", "x-amz-meta-color": "red"},
                timeout=60,
                verify=False,
            )
            assert_s3_http_error(response.status_code, response.content, "SignatureDoesNotMatch")

        with allure.step("A presigned download signing Range returns that range"):
            self.s3_client.put_object(Bucket=bucket, Key="ranged", Body=PAYLOAD)
            ranged_url = self.s3_client.generate_presigned_url(
                "get_object",
                Params={"Bucket": bucket, "Key": "ranged", "Range": "bytes=0-4"},
                ExpiresIn=600,
            )
            response = requests.get(ranged_url, headers={"Range": "bytes=0-4"}, timeout=60, verify=False)
            assert response.status_code == 206, response.text
            assert response.content == PAYLOAD[:5]

            response = requests.get(ranged_url, headers={"Range": "bytes=1-4"}, timeout=60, verify=False)
            assert_s3_http_error(response.status_code, response.content, "SignatureDoesNotMatch")

    @allure.title("Test S3: header X-Amz-Date must be within 15 minutes")
    @pytest.mark.simple
    def test_s3_header_clock_skew(self, bucket):
        now = utc_now()

        with allure.step("A date within 15 minutes of the gateway clock is accepted"):
            self.s3_client.list_objects_v2(Bucket=bucket)
            with sign_at(now + WITHIN_SKEW):
                self.s3_client.list_objects_v2(Bucket=bucket)
            with sign_at(now - WITHIN_SKEW):
                self.s3_client.list_objects_v2(Bucket=bucket)

        with allure.step("A date more than 15 minutes off the gateway clock is rejected"):
            for when in (now + BEYOND_SKEW, now - BEYOND_SKEW):
                with sign_at(when):
                    assert_s3_client_error(
                        lambda: self.s3_client.list_objects_v2(Bucket=bucket),
                        "RequestTimeTooSkewed",
                        403,
                    )

    @allure.title("Test S3: presigned URL may be dated up to 15 minutes ahead")
    @pytest.mark.simple
    def test_s3_presigned_clock_skew(self, bucket):
        object_key = "presigned-clock"
        self.s3_client.put_object(Bucket=bucket, Key=object_key, Body=PAYLOAD)
        now = utc_now()

        def _presign(when: datetime) -> str:
            with sign_at(when):
                return self.s3_client.generate_presigned_url(
                    "get_object",
                    Params={"Bucket": bucket, "Key": object_key},
                    ExpiresIn=600,
                )

        with allure.step("A presigned URL dated 5 minutes ahead is accepted"):
            response = requests.get(_presign(now + WITHIN_SKEW), timeout=60, verify=False)
            assert response.status_code == 200, response.text
            assert response.content == PAYLOAD

        with allure.step("A presigned URL dated 30 minutes ahead is not valid yet"):
            response = requests.get(_presign(now + BEYOND_SKEW), timeout=60, verify=False)
            assert_s3_http_error(response.status_code, response.content, "AccessDenied", "not valid yet")


class TestS3StatusCodes(TestNeofsS3Base):
    @pytest.fixture(scope="class")
    def placement_policy(self) -> str:
        return "REP 1"

    @allure.title("Test S3: a missing contract or legacy access box is AccessDenied")
    @pytest.mark.simple
    def test_s3_status_access_box(self, bucket):
        endpoint = self.s3_client.meta.endpoint_url.rstrip("/")
        url = f"{endpoint}/{bucket}"
        region = self.s3_client.meta.region_name or "us-east-1"
        cases = (
            ("A contract key with no access-box reader is AccessDenied", contract_access_key()),
            ("A missing legacy access box is AccessDenied", legacy_access_key()),
        )
        for label, access_key in cases:
            with allure.step(label):
                signed_url, headers = sign_s3_request(Credentials(access_key, "secret"), "GET", url, {}, region)
                status, body = send_s3_request("GET", signed_url, headers)
                assert_s3_http_error(status, body, "AccessDenied", "Access Denied")

        with allure.step("Gateway remains responsive"):
            self.s3_client.list_objects_v2(Bucket=bucket)

    @allure.title("Test S3: malformed presigned query parameters are 400")
    @pytest.mark.simple
    def test_s3_status_presigned_query(self, bucket):
        object_key = "presigned-status"
        self.s3_client.put_object(Bucket=bucket, Key=object_key, Body=PAYLOAD)
        presigned = self.s3_client.generate_presigned_url(
            "get_object",
            Params={"Bucket": bucket, "Key": object_key},
            ExpiresIn=600,
        )

        cases = (
            ("a non-numeric X-Amz-Expires", {"X-Amz-Expires": "abc"}, "X-Amz-Expires should be a number"),
            ("a negative X-Amz-Expires", {"X-Amz-Expires": "-1"}, "X-Amz-Expires must be non-negative"),
            ("a missing X-Amz-Expires", {"X-Amz-Expires": None}, "X-Amz-Expires parameters"),
            ("a malformed X-Amz-Date", {"X-Amz-Date": "not-a-date"}, "ISO8601"),
        )
        for label, params, message in cases:
            with allure.step(f"{label} is rejected with 400"):
                response = requests.get(replace_query(presigned, **params), timeout=60, verify=False)
                assert_s3_http_error(
                    response.status_code,
                    response.content,
                    "AuthorizationQueryParametersError",
                    message,
                    expected_status=400,
                )

    @allure.title("Test S3: a POST form with a malformed X-Amz-Date is 400")
    @pytest.mark.simple
    def test_s3_status_post_form_date(self, bucket):
        with allure.step("A malformed X-Amz-Date is rejected with 400"):
            body, content_type = post_form("not-a-date")
            endpoint = self.s3_client.meta.endpoint_url.rstrip("/")
            status, response = send_s3_request(
                "POST",
                f"{endpoint}/{bucket}",
                {"Content-Type": content_type},
                body,
            )
            assert_s3_http_error(status, response, "InvalidArgument", "ISO8601", expected_status=400)

    @allure.title("Test S3: trailer declarations use 400 and an unsigned trailer is 403")
    @pytest.mark.simple
    def test_s3_status_trailer(self, bucket):
        object_key = "trailer-status"
        url = s3_object_url(self.s3_client, bucket, object_key)
        credentials = Credentials(self.access_key_id, self.secret_access_key)
        region = self.s3_client.meta.region_name or "us-east-1"

        for payload_hash in (UNSIGNED_PAYLOAD_TRAILER, SIGNED_PAYLOAD_TRAILER):
            with allure.step(f"{payload_hash} without x-amz-trailer is 400 and does not stop the gateway"):
                signed_url, headers = sign_s3_request(credentials, "PUT", url, {}, region, payload_hash=payload_hash)
                status, body = send_s3_request("PUT", signed_url, headers, b"")
                assert_s3_http_error(status, body, "InvalidRequest", "not supported", expected_status=400)

        with allure.step("An unsupported x-amz-trailer value is 400"):
            signed_url, headers = sign_s3_request(
                credentials,
                "PUT",
                url,
                {"x-amz-trailer": "x-amz-checksum-bogus"},
                region,
                payload_hash=UNSIGNED_PAYLOAD_TRAILER,
            )
            status, body = send_s3_request("PUT", signed_url, headers, b"")
            assert_s3_http_error(status, body, "InvalidRequest", "not supported", expected_status=400)

        with allure.step("An unsigned x-amz-trailer header is AccessDenied"):
            signed_url, headers = sign_s3_request(credentials, "PUT", url, {}, region)
            headers["x-amz-trailer"] = "x-amz-checksum-crc32"
            status, body = send_s3_request("PUT", signed_url, headers, b"")
            assert_s3_http_error(status, body, "AccessDenied", "not signed")

        with allure.step("Gateway remains responsive"):
            self.s3_client.list_objects_v2(Bucket=bucket)

    @allure.title("Test S3: an unsupported bucket subresource is NotImplemented")
    @pytest.mark.simple
    def test_s3_status_bucket_subresource(self, bucket):
        object_key = "subresource-keep"
        self.s3_client.put_object(Bucket=bucket, Key=object_key, Body=PAYLOAD)
        endpoint = self.s3_client.meta.endpoint_url.rstrip("/")
        credentials = Credentials(self.access_key_id, self.secret_access_key)
        region = self.s3_client.meta.region_name or "us-east-1"

        for subresource in UNSUPPORTED_SUBRESOURCES:
            with allure.step(f"GET ?{subresource} is not a listing"):
                signed_url, headers = sign_s3_request(
                    credentials, "GET", f"{endpoint}/{bucket}?{subresource}", {}, region
                )
                status, body = send_s3_request("GET", signed_url, headers)
                assert_s3_http_error(status, body, "NotImplemented", "not implemented", expected_status=501)
                assert object_key.encode() not in body

        with allure.step("DELETE with an unknown subresource leaves the bucket"):
            signed_url, headers = sign_s3_request(
                credentials, "DELETE", f"{endpoint}/{bucket}?not-a-real-subresource", {}, region
            )
            status, body = send_s3_request("DELETE", signed_url, headers)
            assert_s3_http_error(status, body, "NotImplemented", "not implemented", expected_status=501)
            self.s3_client.head_bucket(Bucket=bucket)

        fresh_bucket = str(uuid.uuid4())
        with allure.step("PUT with an unknown subresource does not create a bucket"):
            signed_url, headers = sign_s3_request(
                credentials, "PUT", f"{endpoint}/{fresh_bucket}?analytics", {}, region
            )
            status, body = send_s3_request("PUT", signed_url, headers, b"")
            assert_s3_http_error(status, body, "NotImplemented", "not implemented", expected_status=501)
            with pytest.raises(ClientError) as caught:
                self.s3_client.head_bucket(Bucket=fresh_bucket)
            assert caught.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404
            self.s3_client.head_bucket(Bucket=bucket)

    @allure.title("Test S3: ListParts of another user's upload is AccessDenied")
    @pytest.mark.simple
    def test_s3_status_list_parts_other_user(self, bucket):
        object_key = "other-user-parts"
        upload_id = s3_object.create_multipart_upload_s3(self.s3_client, bucket, object_key)
        wallet = create_wallet()
        _, _, access_key_id, secret_access_key = init_s3_credentials(wallet, self.neofs_env, placement_policy="REP 1")
        endpoint = f"https://{self.neofs_env.s3_gw.endpoint}"
        other = configure_boto3_client(access_key_id, secret_access_key, endpoint)
        try:
            with allure.step("The owner can list the upload"):
                listed = self.s3_client.list_parts(Bucket=bucket, Key=object_key, UploadId=upload_id)
                assert listed["ResponseMetadata"]["HTTPStatusCode"] == 200
            with allure.step("Another user listing that upload is AccessDenied"):
                assert_s3_client_error(
                    lambda: other.list_parts(Bucket=bucket, Key=object_key, UploadId=upload_id),
                    "AccessDenied",
                    403,
                )
        finally:
            s3_object.abort_multipart_uploads_s3(self.s3_client, bucket, object_key, upload_id)
