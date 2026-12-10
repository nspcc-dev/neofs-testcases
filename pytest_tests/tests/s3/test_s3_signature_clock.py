from datetime import datetime, timedelta

import allure
import pytest
import requests
from botocore.credentials import Credentials
from helpers.s3_auth import (
    assert_s3_client_error,
    assert_s3_http_error,
    s3_object_url,
    send_s3_request,
    sign_at,
    sign_s3_request,
    utc_now,
)
from s3.s3_base import TestNeofsS3Base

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
