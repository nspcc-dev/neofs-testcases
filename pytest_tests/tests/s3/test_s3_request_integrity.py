import base64
import hashlib

import allure
import pytest
from helpers.s3_helper import (
    assert_s3_error,
    content_crc32,
    content_md5,
    mutate_s3_request,
    tamper_s3_body,
    without_content_md5,
)
from s3 import s3_object
from s3.s3_base import TestNeofsS3Base

PAYLOAD = b"request-integrity-payload"
UNSIGNED_AMZ_HEADERS = (
    "x-amz-meta-color",
    "x-amz-tagging",
    "x-amz-copy-source",
    "x-amz-trailer",
)


def pytest_generate_tests(metafunc):
    if "s3_client" in metafunc.fixturenames:
        metafunc.parametrize("s3_client", ["boto3"], indirect=True)


class TestS3RequestIntegrity(TestNeofsS3Base):
    @pytest.fixture(scope="class")
    def placement_policy(self) -> str:
        return "REP 1"

    def _assert_absent(self, bucket: str, object_key: str):
        with pytest.raises(Exception, match=r".*(Not Found|NoSuchKey|404).*"):
            s3_object.head_object_s3(self.s3_client, bucket, object_key)

    def _assert_stored(self, bucket: str, object_key: str):
        downloaded = s3_object.get_object_s3(self.s3_client, bucket, object_key)
        with open(downloaded, "rb") as stored:
            assert stored.read() == PAYLOAD

    @allure.title("Test S3: signed payload hash is checked")
    @pytest.mark.simple
    def test_s3_signed_payload_hash(self, bucket):
        object_key = "payload-hash"

        with allure.step("A body matching the signed hash is stored"):

            def _assert_signed_hash(request):
                signed_hash = request.headers.get("x-amz-content-sha256")
                if isinstance(signed_hash, (bytes, bytearray)):
                    signed_hash = signed_hash.decode()
                assert signed_hash == hashlib.sha256(PAYLOAD).hexdigest()

            without_content_md5(
                self.s3_client,
                lambda: mutate_s3_request(
                    self.s3_client,
                    "PutObject",
                    _assert_signed_hash,
                    lambda: self.s3_client.put_object(Bucket=bucket, Key=object_key, Body=PAYLOAD),
                ),
            )
            self._assert_stored(bucket, object_key)

        with allure.step("A body that differs from the signed hash is rejected"):
            tampered_key = f"{object_key}-tampered"

            def _put():
                without_content_md5(
                    self.s3_client,
                    lambda: mutate_s3_request(
                        self.s3_client,
                        "PutObject",
                        tamper_s3_body,
                        lambda: self.s3_client.put_object(Bucket=bucket, Key=tampered_key, Body=PAYLOAD),
                    ),
                )

            assert_s3_error(_put, "XAmzContentSHA256Mismatch", 400, "x-amz-content-sha256")
            self._assert_absent(bucket, tampered_key)

    @allure.title("Test S3: unsigned x-amz headers are rejected")
    @pytest.mark.simple
    def test_s3_unsigned_amz_headers(self, bucket):
        for name in UNSIGNED_AMZ_HEADERS:
            object_key = f"unsigned-{name.removeprefix('x-amz-')}"
            with allure.step(f"Unsigned {name} is rejected"):

                def _put(header_name=name, key=object_key):
                    def _add(request):
                        request.headers[header_name] = "value"

                    mutate_s3_request(
                        self.s3_client,
                        "PutObject",
                        _add,
                        lambda: self.s3_client.put_object(Bucket=bucket, Key=key, Body=PAYLOAD),
                    )

                assert_s3_error(_put, "AccessDenied", 403, "not signed")
                self._assert_absent(bucket, object_key)

        with allure.step("An unsigned header outside x-amz-* is accepted"):
            object_key = "unsigned-non-amz"

            def _add_request_id(request):
                request.headers["x-request-id"] = "integrity-test"

            mutate_s3_request(
                self.s3_client,
                "PutObject",
                _add_request_id,
                lambda: self.s3_client.put_object(Bucket=bucket, Key=object_key, Body=PAYLOAD),
            )
            self._assert_stored(bucket, object_key)

    @allure.title("Test S3: Content-MD5 is checked for object and part uploads")
    @pytest.mark.simple
    def test_s3_content_md5(self, bucket):
        with allure.step("PutObject with a matching Content-MD5 is stored"):
            object_key = "md5-match"
            self.s3_client.put_object(Bucket=bucket, Key=object_key, Body=PAYLOAD, ContentMD5=content_md5(PAYLOAD))
            self._assert_stored(bucket, object_key)

        with allure.step("PutObject with a different Content-MD5 is rejected"):
            object_key = "md5-mismatch"
            assert_s3_error(
                lambda: self.s3_client.put_object(
                    Bucket=bucket, Key=object_key, Body=PAYLOAD, ContentMD5=content_md5(b"other")
                ),
                "BadDigest",
                400,
            )
            self._assert_absent(bucket, object_key)

        with allure.step("PutObject with a Content-MD5 that is not a digest is rejected"):
            object_key = "md5-invalid"
            assert_s3_error(
                lambda: self.s3_client.put_object(Bucket=bucket, Key=object_key, Body=PAYLOAD, ContentMD5="AWS HAHAHA"),
                "InvalidDigest",
                400,
            )
            self._assert_absent(bucket, object_key)

        object_key = "md5-part"
        upload_id = s3_object.create_multipart_upload_s3(self.s3_client, bucket, object_key)
        try:
            with allure.step("UploadPart with a different Content-MD5 is rejected"):
                assert_s3_error(
                    lambda: self.s3_client.upload_part(
                        Bucket=bucket,
                        Key=object_key,
                        UploadId=upload_id,
                        PartNumber=1,
                        Body=PAYLOAD,
                        ContentMD5=content_md5(b"other"),
                    ),
                    "BadDigest",
                    400,
                )
                parts = self.s3_client.list_parts(Bucket=bucket, Key=object_key, UploadId=upload_id)
                assert not parts.get("Parts"), parts

            with allure.step("UploadPart with a matching Content-MD5 is stored"):
                self.s3_client.upload_part(
                    Bucket=bucket,
                    Key=object_key,
                    UploadId=upload_id,
                    PartNumber=1,
                    Body=PAYLOAD,
                    ContentMD5=content_md5(PAYLOAD),
                )
                parts = self.s3_client.list_parts(Bucket=bucket, Key=object_key, UploadId=upload_id)
                assert [part["PartNumber"] for part in parts.get("Parts", [])] == [1]
        finally:
            s3_object.abort_multipart_uploads_s3(self.s3_client, bucket, object_key, upload_id)

    @allure.title("Test S3: checksum headers are checked")
    @pytest.mark.simple
    def test_s3_checksum_headers(self, bucket):
        with allure.step("PutObject with a matching CRC32 checksum is stored"):
            object_key = "checksum-crc32"
            self.s3_client.put_object(Bucket=bucket, Key=object_key, Body=PAYLOAD, ChecksumCRC32=content_crc32(PAYLOAD))
            self._assert_stored(bucket, object_key)

        with allure.step("PutObject with a different CRC32 checksum is rejected"):
            object_key = "checksum-crc32-mismatch"
            assert_s3_error(
                lambda: self.s3_client.put_object(
                    Bucket=bucket, Key=object_key, Body=PAYLOAD, ChecksumCRC32=content_crc32(b"other")
                ),
                "BadDigest",
                400,
            )
            self._assert_absent(bucket, object_key)

        with allure.step("PutObject with a SHA256 checksum of the wrong size is rejected"):
            object_key = "checksum-sha256-invalid"
            short_digest = base64.b64encode(b"\x00" * 16).decode()
            assert_s3_error(
                lambda: self.s3_client.put_object(
                    Bucket=bucket, Key=object_key, Body=PAYLOAD, ChecksumSHA256=short_digest
                ),
                "InvalidRequest",
                400,
            )
            self._assert_absent(bucket, object_key)

        object_key = "checksum-complete"
        upload_id = s3_object.create_multipart_upload_s3(self.s3_client, bucket, object_key)
        completed = False
        try:
            part = self.s3_client.upload_part(
                Bucket=bucket, Key=object_key, UploadId=upload_id, PartNumber=1, Body=PAYLOAD
            )
            with allure.step("CompleteMultipartUpload ignores an x-amz-checksum of the request body"):
                self.s3_client.complete_multipart_upload(
                    Bucket=bucket,
                    Key=object_key,
                    UploadId=upload_id,
                    MultipartUpload={"Parts": [{"ETag": part["ETag"], "PartNumber": 1}]},
                    ChecksumSHA256=base64.b64encode(b"\x00" * 32).decode(),
                )
                completed = True
            self._assert_stored(bucket, object_key)
        finally:
            if not completed:
                s3_object.abort_multipart_uploads_s3(self.s3_client, bucket, object_key, upload_id)

        object_key = "checksum-complete-md5"
        upload_id = s3_object.create_multipart_upload_s3(self.s3_client, bucket, object_key)
        completed = False
        try:
            part = self.s3_client.upload_part(
                Bucket=bucket, Key=object_key, UploadId=upload_id, PartNumber=1, Body=PAYLOAD
            )
            with allure.step("CompleteMultipartUpload still checks Content-MD5 of its body"):

                def _complete():
                    def _set_md5(request):
                        request.headers["Content-MD5"] = content_md5(b"other")

                    mutate_s3_request(
                        self.s3_client,
                        "CompleteMultipartUpload",
                        _set_md5,
                        lambda: self.s3_client.complete_multipart_upload(
                            Bucket=bucket,
                            Key=object_key,
                            UploadId=upload_id,
                            MultipartUpload={"Parts": [{"ETag": part["ETag"], "PartNumber": 1}]},
                        ),
                        when="before-sign",
                    )
                    nonlocal completed
                    completed = True

                assert_s3_error(_complete, "BadDigest", 400)
            self._assert_absent(bucket, object_key)
        finally:
            if not completed:
                s3_object.abort_multipart_uploads_s3(self.s3_client, bucket, object_key, upload_id)
