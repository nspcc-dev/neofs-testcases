import base64
import hashlib
import logging
import os
import zlib
from collections.abc import Callable
from datetime import datetime, timedelta
from enum import Enum
from typing import Any, Optional

import allure
import pytest
from botocore.exceptions import ClientError
from dateutil.parser import parse
from helpers.aws_cli_client import AwsCliClient
from helpers.file_helper import generate_file_with_content, get_file_hash
from helpers.test_control import wait_for_success
from s3 import s3_bucket, s3_object

logger = logging.getLogger("NeoLogger")


NO_SUCH_TAGS_ERROR = r".*The TagSet does not exist.*"
GROUP_DEFAULT_URI = "http://acs.amazonaws.com/groups/global/AllUsers"


class GranteeType(Enum):
    CANONICAL_USER = "CanonicalUser"
    GROUP = "Group"


class PermissionType(Enum):
    FULL_CONTROL = "FULL_CONTROL"
    READ = "READ"
    WRITE = "WRITE"


class ACLType(Enum):
    PUBLIC_READ = "public-read"
    PUBLIC_WRITE = "public-write"
    PUBLIC_READ_WRITE = "public-read-write"
    PRIVATE = "private"


ACL_TO_PERMISSION_MAP_BUCKET = {
    "Group": {
        "public-read-write": "FULL_CONTROL",
        "grant-full-control": "FULL_CONTROL",
        "public-read": "READ",
        "grant-read": "READ",
        "authenticated-read": "READ",
        "grant-write": "WRITE",
    },
    "CanonicalUser": {
        "public-read-write": "FULL_CONTROL",
        "grant-full-control": "FULL_CONTROL",
        "public-read": "FULL_CONTROL",
        "grant-read": "FULL_CONTROL",
        "authenticated-read": "FULL_CONTROL",
        "grant-write": "FULL_CONTROL",
        "private": "FULL_CONTROL",
    },
}

ACL_TO_PERMISSION_MAP_OBJECT = {
    "Group": {
        "public-read-write": "FULL_CONTROL",
        "grant-full-control": "FULL_CONTROL",
        "public-read": "READ",
        "grant-read": "READ",
        "authenticated-read": "READ",
    },
    "CanonicalUser": {
        "public-read-write": "FULL_CONTROL",
        "grant-full-control": "FULL_CONTROL",
        "public-read": "FULL_CONTROL",
        "grant-read": "FULL_CONTROL",
        "authenticated-read": "FULL_CONTROL",
        "private": "FULL_CONTROL",
    },
}


@allure.step("Wait for buckets to appear in list")
@wait_for_success(max_wait_time=5, interval=0.5)
def wait_for_buckets_in_list(s3_client, expected_buckets: list[str]) -> None:
    buckets = s3_bucket.list_buckets_s3(s3_client)
    for bucket in expected_buckets:
        assert bucket in buckets, f"Expected bucket {bucket} in buckets list {buckets}"


@allure.step("Expected all objects are presented in the bucket")
def check_objects_in_bucket(
    s3_client, bucket, expected_objects: list, unexpected_objects: Optional[list] = None
) -> None:
    unexpected_objects = unexpected_objects or []
    bucket_objects = s3_object.list_objects_s3(s3_client, bucket)
    assert len(bucket_objects) == len(expected_objects), f"Expected {len(expected_objects)} objects in the bucket"
    for bucket_object in expected_objects:
        assert bucket_object in bucket_objects, f"Expected object {bucket_object} in objects list {bucket_objects}"

    for bucket_object in unexpected_objects:
        assert bucket_object not in bucket_objects, (
            f"Expected object {bucket_object} not in objects list {bucket_objects}"
        )


@allure.step("Try to get object and got error")
def try_to_get_objects_and_expect_error(s3_client, bucket: str, object_keys: list) -> None:
    for obj in object_keys:
        try:
            s3_object.get_object_s3(s3_client, bucket, obj)
            raise AssertionError(f"Object {obj} found in bucket {bucket}")
        except Exception as err:
            assert "The specified key does not exist" in str(err), f"Expected error in exception {err}"


@allure.step("Set versioning enable for bucket")
def set_bucket_versioning(s3_client, bucket: str, status: s3_bucket.VersioningStatus):
    s3_bucket.get_bucket_versioning_status(s3_client, bucket)
    s3_bucket.set_bucket_versioning(s3_client, bucket, status=status)
    bucket_status = s3_bucket.get_bucket_versioning_status(s3_client, bucket)
    assert bucket_status == status.value, f"Expected {bucket_status} status. Got {status.value}"


def object_key_from_file_path(full_path: str) -> str:
    return os.path.basename(full_path)


def assert_tags(
    actual_tags: list, expected_tags: Optional[list] = None, unexpected_tags: Optional[list] = None
) -> None:
    expected_tags = [{"Key": key, "Value": value} for key, value in expected_tags] if expected_tags else []
    unexpected_tags = [{"Key": key, "Value": value} for key, value in unexpected_tags] if unexpected_tags else []
    if expected_tags == []:
        assert not actual_tags, f"Expected there is no tags, got {actual_tags}"
    assert len(expected_tags) == len(actual_tags)
    for tag in expected_tags:
        assert tag in actual_tags, f"Tag {tag} must be in {actual_tags}"
    for tag in unexpected_tags:
        assert tag not in actual_tags, f"Tag {tag} should not be in {actual_tags}"


@allure.step("Expected all tags are presented in object")
def check_tags_by_object(
    s3_client,
    bucket: str,
    key_name: str,
    expected_tags: list,
    unexpected_tags: Optional[list] = None,
) -> None:
    actual_tags = s3_object.get_object_tagging(s3_client, bucket, key_name)
    assert_tags(expected_tags=expected_tags, unexpected_tags=unexpected_tags, actual_tags=actual_tags)


@allure.step("Expected all tags are presented in bucket")
def check_tags_by_bucket(s3_client, bucket: str, expected_tags: list, unexpected_tags: Optional[list] = None) -> None:
    actual_tags = s3_bucket.get_bucket_tagging(s3_client, bucket)
    assert_tags(expected_tags=expected_tags, unexpected_tags=unexpected_tags, actual_tags=actual_tags)


def put_object_payload(s3_client, bucket: str, object_key: str, payload: bytes, **kwargs) -> None:
    """Put ``payload`` as an S3 object. Extra keywords are PutObject parameters."""
    file_path = generate_file_with_content(len(payload), content=payload)
    s3_object.put_object_s3(s3_client, bucket, file_path, object_key, **kwargs)


def tagging_count(response: dict) -> int:
    """Return ``x-amz-tagging-count``.

    GetObject models ``TagCount`` for both boto3 and the AWS CLI. HeadObject does
    not: boto3 keeps the header in ``ResponseMetadata["HTTPHeaders"]``, and the
    AWS CLI omits it.
    """
    if "TagCount" in response:
        return int(response["TagCount"])
    headers = response["ResponseMetadata"]["HTTPHeaders"]
    return int(headers["x-amz-tagging-count"])


def assert_object_with_tag_count(s3_client, bucket: str, object_key: str, payload: bytes, tag_count: int) -> None:
    """Head and get return ``payload``, and get reports ``x-amz-tagging-count``."""
    head = s3_object.head_object_s3(s3_client, bucket, object_key)
    assert int(head["ContentLength"]) == len(payload), head
    if not isinstance(s3_client, AwsCliClient):
        assert tagging_count(head) == tag_count, head

    content, response = s3_object.get_object_s3(s3_client, bucket, object_key, with_content=True)
    assert tagging_count(response) == tag_count, response
    assert content == payload


def assert_object_lock_mode(
    s3_client,
    bucket: str,
    file_name: str,
    object_lock_mode: str,
    retain_untile_date: datetime,
    retain_period: Optional[int] = None,
):
    object_dict = s3_object.get_object_s3(s3_client, bucket, file_name, full_output=True)
    assert object_dict.get("ObjectLockMode") == object_lock_mode, f"Expected Object Lock Mode is {object_lock_mode}"
    object_retain_date = object_dict.get("ObjectLockRetainUntilDate")
    retain_date = parse(object_retain_date) if isinstance(object_retain_date, str) else object_retain_date
    if retain_untile_date:
        assert retain_date.strftime("%Y-%m-%dT%H:%M:%S") == retain_untile_date.strftime("%Y-%m-%dT%H:%M:%S"), (
            f"Expected Object Lock Retain Until Date is {str(retain_untile_date.strftime('%Y-%m-%dT%H:%M:%S'))}"
        )
    elif retain_period:
        last_modify_date = object_dict.get("LastModified")
        last_modify = parse(last_modify_date) if isinstance(last_modify_date, str) else last_modify_date
        assert (retain_date - last_modify + timedelta(seconds=1)).days == retain_period, (
            f"Expected retention period is {retain_period} days"
        )


def parametrize_clients(metafunc):
    if "s3_client" in metafunc.fixturenames:
        clients = ["aws cli", "boto3"]
        for mark in metafunc.definition.own_markers:
            if mark.name == "aws_cli_only":
                clients = ["aws cli"]
                break
            if mark.name == "boto3_only":
                clients = ["boto3"]
                break
        metafunc.parametrize("s3_client", clients, indirect=True)


def verify_acls(raw_acls: list[dict], acl_type: ACLType):
    if acl_type == ACLType.PRIVATE:
        verify_private_permissions(raw_acls)
    elif acl_type == ACLType.PUBLIC_WRITE:
        verify_public_write_permissions(raw_acls)
    elif acl_type == ACLType.PUBLIC_READ:
        verify_public_read_permissions(raw_acls)
    elif acl_type == ACLType.PUBLIC_READ_WRITE:
        verify_public_read_write_permissions(raw_acls)
    else:
        raise AssertionError(f"Invalid acl_type: {acl_type}")


def verify_private_permissions(raw_acls: list[dict]):
    canonical_grantee = _get_grantee(raw_acls, GranteeType.CANONICAL_USER, PermissionType.FULL_CONTROL)
    assert canonical_grantee, (
        f"Grantee {GranteeType.CANONICAL_USER.value} with {PermissionType.FULL_CONTROL.value} was not found"
    )


def verify_group_permissions(raw_acls: list[dict], grantee_type: GranteeType, permission_type: PermissionType):
    group_grantee = _get_grantee(raw_acls, grantee_type, permission_type)
    assert group_grantee, f"No {grantee_type.value} with {permission_type.value} in grantee's list "

    assert group_grantee["Grantee"]["URI"] == GROUP_DEFAULT_URI, "Invalid URI"


def verify_public_write_permissions(raw_acls: list[dict]):
    verify_private_permissions(raw_acls)
    assert len(raw_acls) == 2, "Invalid number of grantee entries for public-write permissions"

    verify_group_permissions(raw_acls, GranteeType.GROUP, PermissionType.WRITE)


def verify_public_read_permissions(raw_acls: list[dict]):
    verify_private_permissions(raw_acls)
    assert len(raw_acls) == 2, "Invalid number of grantee entries for public-read permissions"

    verify_group_permissions(raw_acls, GranteeType.GROUP, PermissionType.READ)


def verify_public_read_write_permissions(raw_acls: list[dict]):
    verify_private_permissions(raw_acls)
    assert len(raw_acls) == 3, "Invalid number of grantee entries for public-read permissions"

    verify_group_permissions(raw_acls, GranteeType.GROUP, PermissionType.READ)
    verify_group_permissions(raw_acls, GranteeType.GROUP, PermissionType.WRITE)


def _get_grantee(raw_acls: list[dict], grantee_type: GranteeType, permission_type: PermissionType):
    for grantee in raw_acls:
        if grantee["Grantee"]["Type"] == grantee_type.value:
            if grantee["Permission"] == permission_type.value:
                return grantee


def content_md5(data: bytes) -> str:
    """Base64-encoded MD5 digest for a Content-MD5 header."""
    return base64.b64encode(hashlib.md5(data).digest()).decode()


def content_crc32(data: bytes) -> str:
    """Base64-encoded IEEE CRC32 for an x-amz-checksum-crc32 header."""
    return base64.b64encode(zlib.crc32(data).to_bytes(4, "big")).decode()


def mutate_s3_request(client, operation: str, mutate: Callable, call: Callable, when: str = "before-send") -> Any:
    """Run ``call`` after ``mutate`` changes the request.

    ``before-send`` runs after signing, so the change stays out of the signature.
    ``before-sign`` includes the change in the signature.
    """
    event_name = f"{when}.s3.{operation}"

    def _handler(request, **kwargs):
        mutate(request)

    client.meta.events.register(event_name, _handler)
    try:
        return call()
    finally:
        client.meta.events.unregister(event_name, _handler)


def tamper_s3_body(request) -> None:
    """Flip the first byte of a signed request body, keeping the same length."""
    data = _request_body_bytes(request.body)
    if not data:
        raise AssertionError("Expected a non-empty request body")
    flipped = bytearray(data)
    flipped[0] ^= 0xFF
    request.body = bytes(flipped)


def without_content_md5(client, call: Callable, operation: str = "PutObject") -> Any:
    """Omit the Content-MD5 boto3 adds so the payload hash is signed.

    Over HTTPS, boto3 leaves ``x-amz-content-sha256`` as ``UNSIGNED-PAYLOAD``
    when that checksum is present.
    """

    def _drop(params, **kwargs):
        params["headers"].pop("Content-MD5", None)

    event_name = f"before-call.s3.{operation}"
    client.meta.events.register(event_name, _drop)
    try:
        return call()
    finally:
        client.meta.events.unregister(event_name, _drop)


def assert_s3_error(func: Callable, code: str, status: int, message: Optional[str] = None) -> None:
    """Assert a boto3 call fails with an S3 error code and HTTP status."""
    with pytest.raises(ClientError) as caught:
        func()
    response = caught.value.response
    error = response["Error"]
    assert error["Code"] == code, response
    assert response["ResponseMetadata"]["HTTPStatusCode"] == status, response
    if message is not None:
        assert message in error.get("Message", ""), response


def _request_body_bytes(body) -> bytes:
    if isinstance(body, str):
        return body.encode()
    if isinstance(body, (bytes, bytearray)):
        return bytes(body)
    if hasattr(body, "read"):
        if hasattr(body, "seek"):
            body.seek(0)
        data = body.read()
        if isinstance(data, str):
            data = data.encode()
        return data
    raise AssertionError(f"Expected a request body, got {type(body).__name__}")


ACCESS_DENIED = r".*Access Denied.*"
MALFORMED_POLICY = r".*Policy is malformed\..*"
UNSUPPORTED_POLICY = r".*not supported by NeoFS S3 Gateway.*"


def bucket_policy(*statements: dict) -> dict:
    return {"Version": "2012-10-17", "Statement": list(statements)}


def bucket_policy_statement(effect: str, principal: Any, action: str, resource: str, **extra: Any) -> dict:
    statement = {"Effect": effect, "Principal": principal, "Action": action, "Resource": resource}
    statement.update(extra)
    return statement


def bucket_policy_arn(bucket: str, key: Optional[str] = None) -> str:
    suffix = "/*" if key is None else f"/{key}"
    return f"arn:aws:s3:::{bucket}{suffix}"


def assert_s3_access_denied(call: Callable[[], object]) -> None:
    with pytest.raises(Exception, match=ACCESS_DENIED):
        call()


@wait_for_success(max_wait_time=5, interval=0.5)
def assert_object_readable(client: Any, bucket: str, key: str, file_path: str) -> None:
    got_object = s3_object.get_object_s3(client, bucket, key)
    assert get_file_hash(got_object) == get_file_hash(file_path), f"Payload of {key} differs"
