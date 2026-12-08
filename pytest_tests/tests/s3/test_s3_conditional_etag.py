import os

import allure
import pytest
from helpers.file_helper import generate_file, get_file_hash
from helpers.s3_helper import parametrize_clients
from s3 import s3_object
from s3.s3_base import TestNeofsS3Base

PRECONDITION_FAILED = r".*(PreconditionFailed|Precondition Failed|Http status code: 412|\(412\)|pre-conditions).*"
NOT_MODIFIED = r".*(NotModified|Not Modified|Http status code: 304|\(304\)|not changed).*"
ETAG_FORMS = ("unquoted", "quoted", "list", "wildcard", "other", "other-list", "weak")


def pytest_generate_tests(metafunc):
    parametrize_clients(metafunc)


def _header_value(kind: str, etag: str) -> str:
    if kind == "unquoted":
        return etag
    if kind == "quoted":
        return f'"{etag}"'
    if kind == "list":
        return f'"ABCORZ", "{etag}"'
    if kind == "wildcard":
        return "*"
    if kind == "other":
        return "ABCORZ"
    if kind == "other-list":
        return '"ABCORZ", "XYZ"'
    if kind == "weak":
        return f'W/"{etag}"'
    raise AssertionError(f"Unknown ETag form {kind}")


def _matches_object(kind: str, strong: bool) -> bool:
    if kind == "weak":
        return not strong
    if kind in {"other", "other-list"}:
        return False
    return True


def _allows_request(header: str, kind: str) -> bool:
    matches = _matches_object(kind, strong=header == "if-match")
    if header == "if-match":
        return matches
    return not matches


def _rejection(header: str, copy: bool) -> str:
    if header == "if-none-match" and not copy:
        return NOT_MODIFIED
    return PRECONDITION_FAILED


class TestS3ConditionalEtag(TestNeofsS3Base):
    def _put_source(self, bucket: str) -> tuple[str, str, str]:
        file_path = generate_file(self.neofs_env.get_object_size("simple_object_size"))
        object_key = os.path.basename(file_path)
        s3_object.put_object_s3(self.s3_client, bucket, file_path)
        etag = s3_object.head_object_s3(self.s3_client, bucket, object_key)["ETag"].strip('"')
        assert etag, "Uploaded object has no ETag"
        return file_path, object_key, etag

    @allure.title("Test S3: conditional ETags on GetObject")
    @pytest.mark.simple
    def test_s3_get_object_conditional_etag(self, bucket):
        file_path, object_key, etag = self._put_source(bucket)

        for header in ("if-match", "if-none-match"):
            for kind in ETAG_FORMS:
                value = _header_value(kind, etag)
                kwargs = {"if_match": value} if header == "if-match" else {"if_none_match": value}
                with allure.step(f"GetObject {header} {kind}"):
                    if _allows_request(header, kind):
                        got = s3_object.get_object_s3(self.s3_client, bucket, object_key, **kwargs)
                        assert get_file_hash(got) == get_file_hash(file_path), "Object body must match the upload"
                    else:
                        with pytest.raises(Exception, match=_rejection(header, copy=False)):
                            s3_object.get_object_s3(self.s3_client, bucket, object_key, **kwargs)

    @allure.title("Test S3: conditional ETags on HeadObject")
    @pytest.mark.simple
    def test_s3_head_object_conditional_etag(self, bucket):
        _, object_key, etag = self._put_source(bucket)

        for header in ("if-match", "if-none-match"):
            for kind in ETAG_FORMS:
                value = _header_value(kind, etag)
                kwargs = {"if_match": value} if header == "if-match" else {"if_none_match": value}
                with allure.step(f"HeadObject {header} {kind}"):
                    if _allows_request(header, kind):
                        response = s3_object.head_object_s3(self.s3_client, bucket, object_key, **kwargs)
                        assert response["ETag"].strip('"') == etag, f"Expected ETag {etag} in {response}"
                    else:
                        with pytest.raises(Exception, match=_rejection(header, copy=False)):
                            s3_object.head_object_s3(self.s3_client, bucket, object_key, **kwargs)

    @allure.title("Test S3: conditional ETags on GetObjectAttributes")
    @pytest.mark.simple
    @pytest.mark.boto3_only
    def test_s3_get_object_attributes_conditional_etag(self, bucket):
        _, object_key, etag = self._put_source(bucket)

        for header in ("if-match", "if-none-match"):
            for kind in ETAG_FORMS:
                value = _header_value(kind, etag)
                kwargs = {"if_match": value} if header == "if-match" else {"if_none_match": value}
                with allure.step(f"GetObjectAttributes {header} {kind}"):
                    if _allows_request(header, kind):
                        response = s3_object.get_object_attributes(self.s3_client, bucket, object_key, "ETag", **kwargs)
                        assert (response.get("ETag") or "").strip('"') == etag, f"Expected ETag {etag} in {response}"
                    else:
                        with pytest.raises(Exception, match=_rejection(header, copy=False)):
                            s3_object.get_object_attributes(self.s3_client, bucket, object_key, "ETag", **kwargs)

    @allure.title("Test S3: conditional ETags on CopyObject")
    @pytest.mark.simple
    def test_s3_copy_object_conditional_etag(self, bucket):
        file_path, object_key, etag = self._put_source(bucket)

        for header in ("if-match", "if-none-match"):
            for kind in ETAG_FORMS:
                value = _header_value(kind, etag)
                copy_kwargs = (
                    {"copy_source_if_match": value} if header == "if-match" else {"copy_source_if_none_match": value}
                )
                with allure.step(f"CopyObject {header} {kind}"):
                    if _allows_request(header, kind):
                        copied_key = s3_object.copy_object_s3(self.s3_client, bucket, object_key, **copy_kwargs)
                        got = s3_object.get_object_s3(self.s3_client, bucket, copied_key)
                        assert get_file_hash(got) == get_file_hash(file_path), (
                            "Copied object body must match the source"
                        )
                    else:
                        with pytest.raises(Exception, match=_rejection(header, copy=True)):
                            s3_object.copy_object_s3(self.s3_client, bucket, object_key, **copy_kwargs)

    @allure.title("Test S3: conditional ETags on UploadPartCopy")
    @pytest.mark.simple
    def test_s3_upload_part_copy_conditional_etag(self, bucket):
        _, object_key, etag = self._put_source(bucket)
        destination_key = f"{object_key}-part-copy"
        upload_id = s3_object.create_multipart_upload_s3(self.s3_client, bucket, destination_key)
        present_parts: set[int] = set()
        part_number = 0

        try:
            for header in ("if-match", "if-none-match"):
                for kind in ETAG_FORMS:
                    part_number += 1
                    value = _header_value(kind, etag)
                    copy_kwargs = (
                        {"copy_source_if_match": value}
                        if header == "if-match"
                        else {"copy_source_if_none_match": value}
                    )
                    with allure.step(f"UploadPartCopy {header} {kind}"):
                        if _allows_request(header, kind):
                            part_etag = s3_object.upload_part_copy_s3(
                                self.s3_client,
                                bucket,
                                destination_key,
                                upload_id,
                                part_number,
                                f"{bucket}/{object_key}",
                                **copy_kwargs,
                            )
                            assert part_etag, "Copied part must return an ETag"
                            present_parts.add(part_number)
                        else:
                            with pytest.raises(Exception, match=_rejection(header, copy=True)):
                                s3_object.upload_part_copy_s3(
                                    self.s3_client,
                                    bucket,
                                    destination_key,
                                    upload_id,
                                    part_number,
                                    f"{bucket}/{object_key}",
                                    **copy_kwargs,
                                )
                        listed = self._listed_part_numbers(bucket, destination_key, upload_id)
                        assert listed == present_parts, f"Expected parts {present_parts}, listed {listed}"
        finally:
            s3_object.abort_multipart_uploads_s3(self.s3_client, bucket, destination_key, upload_id)

    def _listed_part_numbers(self, bucket: str, object_key: str, upload_id: str) -> set[int]:
        response = self.s3_client.list_parts(Bucket=bucket, Key=object_key, UploadId=upload_id)
        return {int(part["PartNumber"]) for part in response.get("Parts") or []}
