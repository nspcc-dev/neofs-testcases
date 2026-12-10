import uuid
from datetime import UTC, datetime, timedelta

import allure
import pytest
from helpers.aws_cli_client import AwsCliClient
from helpers.file_helper import generate_file, generate_file_with_content
from helpers.s3_helper import (
    MALFORMED_POLICY,
    UNSUPPORTED_POLICY,
    ACLType,
    assert_object_lock_mode,
    assert_object_readable,
    assert_s3_access_denied,
    bucket_policy,
    bucket_policy_arn,
    bucket_policy_statement,
    check_objects_in_bucket,
    object_key_from_file_path,
    set_bucket_versioning,
    verify_acls,
)
from helpers.utility import parse_version
from helpers.wallet_helpers import create_wallet
from s3 import s3_bucket, s3_object
from s3.s3_base import TestNeofsS3Base, configure_boto3_client, configure_cli_client, init_s3_credentials


def pytest_generate_tests(metafunc):
    if "s3_client" in metafunc.fixturenames:
        metafunc.parametrize("s3_client", ["aws cli", "boto3"], indirect=True)


class TestS3Bucket(TestNeofsS3Base):
    @pytest.mark.sanity
    @allure.title("Test S3: Create Bucket with various ACL")
    def test_s3_create_bucket_with_ACL(self):
        with allure.step("Create bucket with ACL = private"):
            acl = "private"
            bucket = s3_bucket.create_bucket_s3(
                self.s3_client,
                object_lock_enabled_for_bucket=True,
                acl=acl,
                bucket_configuration="rep-1",
            )
            bucket_acl = s3_bucket.get_bucket_acl(self.s3_client, bucket)
            verify_acls(bucket_acl, ACLType.PRIVATE)

        with allure.step("Create bucket with ACL = public-read"):
            acl = "public-read"
            bucket_1 = s3_bucket.create_bucket_s3(
                self.s3_client,
                object_lock_enabled_for_bucket=True,
                acl=acl,
                bucket_configuration="rep-1",
            )
            bucket_acl_1 = s3_bucket.get_bucket_acl(self.s3_client, bucket_1)
            verify_acls(bucket_acl_1, ACLType.PUBLIC_READ)

        with allure.step("Create bucket with ACL = public-read-write"):
            acl = "public-read-write"
            bucket_2 = s3_bucket.create_bucket_s3(
                self.s3_client,
                object_lock_enabled_for_bucket=True,
                acl=acl,
                bucket_configuration="rep-1",
            )
            bucket_acl_2 = s3_bucket.get_bucket_acl(self.s3_client, bucket_2)
            verify_acls(bucket_acl_2, ACLType.PUBLIC_READ_WRITE)

        with allure.step("Create bucket with ACL = authenticated-read"):
            acl = "authenticated-read"
            bucket_3 = s3_bucket.create_bucket_s3(
                self.s3_client,
                object_lock_enabled_for_bucket=True,
                acl=acl,
                bucket_configuration="rep-1",
            )
            bucket_acl_3 = s3_bucket.get_bucket_acl(self.s3_client, bucket_3)
            verify_acls(bucket_acl_3, ACLType.PUBLIC_READ)

    @allure.title("Test S3: Create Bucket with different ACL by grand")
    def test_s3_create_bucket_with_grands(self):
        with allure.step("Create bucket with  --grant-read"):
            bucket = s3_bucket.create_bucket_s3(
                self.s3_client,
                object_lock_enabled_for_bucket=True,
                grant_read="uri=http://acs.amazonaws.com/groups/global/AllUsers",
                bucket_configuration="rep-1",
            )
            bucket_acl = s3_bucket.get_bucket_acl(self.s3_client, bucket)
            verify_acls(bucket_acl, ACLType.PUBLIC_READ)

        with allure.step("Create bucket with --grant-write"):
            bucket_1 = s3_bucket.create_bucket_s3(
                self.s3_client,
                object_lock_enabled_for_bucket=True,
                grant_write="uri=http://acs.amazonaws.com/groups/global/AllUsers",
                bucket_configuration="rep-1",
            )
            bucket_acl_1 = s3_bucket.get_bucket_acl(self.s3_client, bucket_1)
            verify_acls(bucket_acl_1, ACLType.PUBLIC_WRITE)

        with allure.step("Create bucket with --grant-full-control"):
            bucket_2 = s3_bucket.create_bucket_s3(
                self.s3_client,
                object_lock_enabled_for_bucket=True,
                grant_full_control="uri=http://acs.amazonaws.com/groups/global/AllUsers",
                bucket_configuration="rep-1",
            )
            bucket_acl_2 = s3_bucket.get_bucket_acl(self.s3_client, bucket_2)
            verify_acls(bucket_acl_2, ACLType.PUBLIC_READ_WRITE)

    @allure.title("Test S3: create bucket with object lock")
    @pytest.mark.simple
    def test_s3_bucket_object_lock(self):
        file_path = generate_file(self.neofs_env.get_object_size("simple_object_size"))
        file_name = object_key_from_file_path(file_path)

        with allure.step("Create bucket with --no-object-lock-enabled-for-bucket"):
            bucket = s3_bucket.create_bucket_s3(
                self.s3_client, object_lock_enabled_for_bucket=False, bucket_configuration="rep-1"
            )
            date_obj = datetime.now(UTC) + timedelta(days=1)
            with pytest.raises(Exception, match=r".*Object Lock configuration does not exist for this bucket.*"):
                # An error occurred (ObjectLockConfigurationNotFoundError) when calling the PutObject operation (reached max retries: 0):
                # Object Lock configuration does not exist for this bucket
                s3_object.put_object_s3(
                    self.s3_client,
                    bucket,
                    file_path,
                    ObjectLockMode="COMPLIANCE",
                    ObjectLockRetainUntilDate=date_obj.strftime("%Y-%m-%dT%H:%M:%S"),
                )
        with allure.step("Create bucket with --object-lock-enabled-for-bucket"):
            bucket_1 = s3_bucket.create_bucket_s3(
                self.s3_client, object_lock_enabled_for_bucket=True, bucket_configuration="rep-1"
            )
            date_obj_1 = datetime.now(UTC) + timedelta(days=1)
            s3_object.put_object_s3(
                self.s3_client,
                bucket_1,
                file_path,
                ObjectLockMode="COMPLIANCE",
                ObjectLockRetainUntilDate=date_obj_1.strftime("%Y-%m-%dT%H:%M:%S"),
            )
            assert_object_lock_mode(self.s3_client, bucket_1, file_name, "COMPLIANCE", date_obj_1)

    @allure.title("Test S3: delete bucket")
    @pytest.mark.simple
    def test_s3_delete_bucket(self):
        file_path_1 = generate_file(self.neofs_env.get_object_size("simple_object_size"))
        file_name_1 = object_key_from_file_path(file_path_1)
        file_path_2 = generate_file(self.neofs_env.get_object_size("simple_object_size"))
        file_name_2 = object_key_from_file_path(file_path_2)
        bucket = s3_bucket.create_bucket_s3(self.s3_client, bucket_configuration="rep-1")

        with allure.step("Put two objects into bucket"):
            s3_object.put_object_s3(self.s3_client, bucket, file_path_1)
            s3_object.put_object_s3(self.s3_client, bucket, file_path_2)
            check_objects_in_bucket(self.s3_client, bucket, [file_name_1, file_name_2])

        with allure.step("Try to delete not empty bucket and expect error"):
            with pytest.raises(Exception, match=r".*The bucket you tried to delete is not empty.*"):
                s3_bucket.delete_bucket_s3(self.s3_client, bucket)

        with allure.step("Delete all objects in bucket"):
            s3_object.delete_object_s3(self.s3_client, bucket, file_name_1)
            s3_object.delete_object_s3(self.s3_client, bucket, file_name_2)
            check_objects_in_bucket(self.s3_client, bucket, [])

        with allure.step("Delete empty bucket"):
            s3_bucket.delete_bucket_s3(self.s3_client, bucket)
            with pytest.raises(Exception, match=r".*Not Found.*"):
                s3_bucket.head_bucket(self.s3_client, bucket)

    @allure.title("Test S3: bucket policy ")
    def test_s3_bucket_policy(self):
        with allure.step("Create bucket with default policy"):
            bucket = s3_bucket.create_bucket_s3(self.s3_client)
            set_bucket_versioning(self.s3_client, bucket, s3_bucket.VersioningStatus.ENABLED)

        with allure.step("GetBucketPolicy"):
            s3_bucket.get_bucket_policy(self.s3_client, bucket)

        with allure.step("Put new policy"):
            custom_policy = {
                "Version": "2008-10-17",
                "Id": "aaaa-bbbb-cccc-dddd",
                "Statement": [
                    {
                        "Sid": "AddPerm",
                        "Effect": "Allow",
                        "Principal": {"AWS": "*"},
                        "Action": ["s3:GetObject"],
                        "Resource": [f"arn:aws:s3:::{bucket}/*"],
                    }
                ],
            }

            s3_bucket.put_bucket_policy(self.s3_client, bucket, custom_policy)
        with allure.step("GetBucketPolicy"):
            s3_bucket.get_bucket_policy(self.s3_client, bucket)

    @pytest.fixture(scope="class")
    def other_s3_client(self, s3_client):
        wallet = create_wallet()
        _, _, access_key_id, secret_access_key = init_s3_credentials(wallet, self.neofs_env, placement_policy="REP 1")
        endpoint = f"https://{self.neofs_env.s3_gw.endpoint}"
        if isinstance(self.s3_client, AwsCliClient):
            client = configure_cli_client(access_key_id, secret_access_key, endpoint)
        else:
            client = configure_boto3_client(access_key_id, secret_access_key, endpoint)
        return client, wallet.address

    @allure.title("Test S3: CanonicalUser policy grants survive an update and bucket/* covers every object")
    @pytest.mark.simple
    def test_s3_bucket_policy_canonical_user(self, bucket, other_s3_client):
        other, user_id = other_s3_client
        principal = {"CanonicalUser": user_id}
        payload = "bucket-policy"
        file_path = generate_file_with_content(len(payload), content=payload)
        for key in ("first", "second", "report.txt"):
            s3_object.put_object_s3(self.s3_client, bucket, file_path, key)

        with allure.step("Another user cannot read the object before a policy grants it"):
            assert_s3_access_denied(lambda: s3_object.get_object_s3(other, bucket, "first"))

        with allure.step("Allow GetObject for that CanonicalUser on one object"):
            s3_bucket.put_bucket_policy(
                self.s3_client,
                bucket,
                bucket_policy(
                    bucket_policy_statement("Allow", principal, "s3:GetObject", bucket_policy_arn(bucket, "first"))
                ),
            )
            assert_object_readable(other, bucket, "first", file_path)
            assert_s3_access_denied(lambda: s3_object.get_object_s3(other, bucket, "second"))
            assert_s3_access_denied(lambda: s3_object.get_object_s3(other, bucket, "report.txt"))

        with allure.step("A later policy for another object keeps the earlier object grant"):
            s3_bucket.put_bucket_policy(
                self.s3_client,
                bucket,
                bucket_policy(
                    bucket_policy_statement("Allow", principal, "s3:GetObject", bucket_policy_arn(bucket, "second"))
                ),
            )
            assert_object_readable(other, bucket, "first", file_path)
            assert_object_readable(other, bucket, "second", file_path)
            assert_s3_access_denied(lambda: s3_object.get_object_s3(other, bucket, "report.txt"))

        with allure.step("Allow * on bucket/* grants every object and every operation"):
            s3_bucket.put_bucket_policy(
                self.s3_client,
                bucket,
                bucket_policy(bucket_policy_statement("Allow", "*", "*", bucket_policy_arn(bucket))),
            )
            assert_object_readable(other, bucket, "report.txt", file_path)
            s3_object.put_object_s3(other, bucket, file_path, "extra")
            assert "extra" in s3_object.list_objects_s3(other, bucket)
            s3_object.delete_object_s3(other, bucket, "extra")
            assert "extra" not in s3_object.list_objects_s3(other, bucket)

    @allure.title("Test S3: bucket policy Deny wins over Allow, including s3:* and overlapping actions")
    @pytest.mark.simple
    def test_s3_bucket_policy_deny(self, bucket, other_s3_client):
        other, user_id = other_s3_client
        payload = "bucket-policy-deny"
        file_path = generate_file_with_content(len(payload), content=payload)
        s3_object.put_object_s3(self.s3_client, bucket, file_path, "shared")

        with allure.step("Allow s3:* lets the user read and write"):
            s3_bucket.put_bucket_policy(
                self.s3_client,
                bucket,
                bucket_policy(bucket_policy_statement("Allow", "*", "s3:*", bucket_policy_arn(bucket))),
            )
            assert_object_readable(other, bucket, "shared", file_path)
            s3_object.put_object_s3(other, bucket, file_path, "written")

        with allure.step("Overlapping Deny GetObject and ListBucket for the same user denies reading"):
            s3_bucket.put_bucket_policy(
                self.s3_client,
                bucket,
                bucket_policy(
                    bucket_policy_statement(
                        "Deny", {"CanonicalUser": user_id}, "s3:GetObject", bucket_policy_arn(bucket, "shared")
                    ),
                    bucket_policy_statement(
                        "Deny", {"CanonicalUser": user_id}, "s3:ListBucket", bucket_policy_arn(bucket, "shared")
                    ),
                ),
            )
            assert_s3_access_denied(lambda: s3_object.get_object_s3(other, bucket, "shared"))
            s3_object.put_object_s3(other, bucket, file_path, "still-writable")

        bucket_arn = bucket_policy_arn(bucket)
        same_policy = (
            (
                "Allow s3:* then Deny PutObject in one policy denies only the write",
                (
                    bucket_policy_statement("Allow", "*", "s3:*", bucket_arn),
                    bucket_policy_statement("Deny", "*", "s3:PutObject", bucket_arn),
                ),
            ),
            (
                "Deny PutObject then Allow s3:* in one policy still denies the write",
                (
                    bucket_policy_statement("Deny", "*", "s3:PutObject", bucket_arn),
                    bucket_policy_statement("Allow", "*", "s3:*", bucket_arn),
                ),
            ),
        )
        for label, statements in same_policy:
            with allure.step(label):
                s3_bucket.put_bucket_policy(self.s3_client, bucket, bucket_policy(*statements))
                assert_object_readable(other, bucket, "written", file_path)
                assert_s3_access_denied(
                    lambda: s3_object.put_object_s3(other, bucket, file_path, "same-policy-blocked")
                )

        with allure.step("Deny s3:* denies the remaining operations"):
            s3_bucket.put_bucket_policy(
                self.s3_client,
                bucket,
                bucket_policy(bucket_policy_statement("Deny", "*", "s3:*", bucket_arn)),
            )
            assert_s3_access_denied(lambda: s3_object.get_object_s3(other, bucket, "written"))
            assert_s3_access_denied(lambda: s3_object.put_object_s3(other, bucket, file_path, "blocked"))

    @allure.title("Test S3: rejected bucket policy statements leave the current grants in place")
    @pytest.mark.simple
    def test_s3_bucket_policy_rejected(self, bucket, other_s3_client):
        other, user_id = other_s3_client
        principal = {"CanonicalUser": user_id}
        resource = bucket_policy_arn(bucket, "kept")
        payload = "bucket-policy-kept"
        file_path = generate_file_with_content(len(payload), content=payload)
        s3_object.put_object_s3(self.s3_client, bucket, file_path, "kept")
        s3_bucket.put_bucket_policy(
            self.s3_client,
            bucket,
            bucket_policy(bucket_policy_statement("Allow", principal, "s3:GetObject", resource)),
        )
        assert_object_readable(other, bucket, "kept", file_path)

        rejected = [
            (
                "condition",
                bucket_policy_statement(
                    "Allow",
                    "*",
                    "s3:GetObject",
                    resource,
                    Condition={"StringEquals": {"s3:x-amz-acl": "public-read"}},
                ),
                UNSUPPORTED_POLICY,
            ),
            (
                "NotPrincipal",
                {
                    "Effect": "Deny",
                    "NotPrincipal": {"AWS": "*"},
                    "Action": "s3:GetObject",
                    "Resource": resource,
                },
                UNSUPPORTED_POLICY,
            ),
            (
                "NotAction",
                bucket_policy_statement("Allow", "*", "s3:GetObject", resource, NotAction="s3:DeleteObject"),
                UNSUPPORTED_POLICY,
            ),
            (
                "NotResource",
                bucket_policy_statement("Deny", "*", "s3:GetObject", resource, NotResource=resource),
                UNSUPPORTED_POLICY,
            ),
            (
                "unsupported Deny action",
                bucket_policy_statement("Deny", "*", "s3:GetBucketLocation", resource),
                UNSUPPORTED_POLICY,
            ),
            ("invalid effect", bucket_policy_statement("Reject", "*", "s3:GetObject", resource), MALFORMED_POLICY),
            (
                "missing Action",
                {"Effect": "Allow", "Principal": "*", "Resource": resource},
                MALFORMED_POLICY,
            ),
            (
                "missing Resource",
                {"Effect": "Allow", "Principal": "*", "Action": "s3:GetObject"},
                MALFORMED_POLICY,
            ),
        ]
        for name, statement, error in rejected:
            with allure.step(f"Reject a statement with {name} and keep the existing grant"):
                with pytest.raises(Exception, match=error):
                    s3_bucket.put_bucket_policy(self.s3_client, bucket, bucket_policy(statement))
                assert_object_readable(other, bucket, "kept", file_path)

        with allure.step("Allow of an unsupported action is accepted without changing existing grants"):
            s3_bucket.put_bucket_policy(
                self.s3_client,
                bucket,
                bucket_policy(bucket_policy_statement("Allow", "*", "s3:Put*", bucket_policy_arn(bucket))),
            )
            assert_object_readable(other, bucket, "kept", file_path)
            assert_s3_access_denied(lambda: s3_object.put_object_s3(other, bucket, file_path, "not-granted"))


class TestS3BucketLocationConstraint(TestNeofsS3Base):
    @pytest.fixture(scope="class")
    def placement_policy(self) -> str:
        return "REP 1"

    @allure.title("Test S3: location constraint satisfiability")
    def test_s3_location_constraint_satisfiability(self):
        bucket_name = str(uuid.uuid4())
        s3_gw_version = parse_version(self.neofs_env.get_binary_version(self.neofs_env.neofs_s3_gw_path))
        if s3_gw_version <= parse_version("0.46.0"):
            error_pattern = r".*(We encountered an internal error|Http status code: 500).*"
        else:
            error_pattern = (
                r".*(InvalidLocationConstraint|The specified location constraint is not valid|Http status code: 409).*"
            )
        with allure.step("Try to create a bucket with a placement policy the cluster cannot satisfy"):
            with pytest.raises(Exception, match=error_pattern):
                s3_bucket.create_bucket_s3(
                    self.s3_client,
                    bucket_configuration="rep-unsatisfiable",
                    bucket_name=bucket_name,
                )

        with allure.step("Ensure the rejected bucket was not created"):
            assert bucket_name not in s3_bucket.list_buckets_s3(self.s3_client)
