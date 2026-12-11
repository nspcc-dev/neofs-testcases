import json
import logging
import os
import shlex
from datetime import datetime
from typing import Optional

import allure
from helpers.cli_helpers import _cmd_run
from helpers.common import get_assets_dir_path

logger = logging.getLogger("NeoLogger")
REGULAR_TIMEOUT = 90
LONG_TIMEOUT = 240

aws_binary_path = "aws-cli-local/bin/aws"


class AwsCliClient:
    def __init__(self, s3gate_endpoint, profile="") -> None:
        self.s3gate_endpoint = s3gate_endpoint
        # Flags that we use for all S3 commands: disable SSL verification (as we use self-signed
        # certificate in devenv) and disable automatic pagination in CLI output
        self.common_flags = "--no-verify-ssl --no-paginate"
        if profile != "":
            self.common_flags += f" --profile {profile}"
        os.environ["AWS_EC2_METADATA_DISABLED"] = "true"

    def create_bucket(
        self,
        Bucket: str,
        ObjectLockEnabledForBucket: Optional[bool] = None,
        ACL: Optional[str] = None,
        GrantFullControl: Optional[str] = None,
        GrantRead: Optional[str] = None,
        GrantWrite: Optional[str] = None,
        CreateBucketConfiguration: Optional[dict] = None,
    ):
        if ObjectLockEnabledForBucket is None:
            object_lock = ""
        elif ObjectLockEnabledForBucket:
            object_lock = " --object-lock-enabled-for-bucket"
        else:
            object_lock = " --no-object-lock-enabled-for-bucket"
        cmd = (
            f"{aws_binary_path} {self.common_flags} s3api create-bucket --bucket {Bucket} "
            f"{object_lock} --endpoint {self.s3gate_endpoint}"
        )
        if ACL:
            cmd += f" --acl {ACL}"
        if GrantFullControl:
            cmd += f" --grant-full-control {GrantFullControl}"
        if GrantWrite:
            cmd += f" --grant-write {GrantWrite}"
        if GrantRead:
            cmd += f" --grant-read {GrantRead}"
        if CreateBucketConfiguration:
            cmd += (
                f" --create-bucket-configuration LocationConstraint={CreateBucketConfiguration['LocationConstraint']}"
            )
        _cmd_run(cmd, REGULAR_TIMEOUT)

    def list_buckets(self) -> dict:
        cmd = f"{aws_binary_path} {self.common_flags} s3api list-buckets --endpoint {self.s3gate_endpoint}"
        output = _cmd_run(cmd)
        return self._to_json(output)

    def get_bucket_acl(self, Bucket: str) -> dict:
        cmd = f"{aws_binary_path} {self.common_flags} s3api get-bucket-acl --bucket {Bucket} --endpoint {self.s3gate_endpoint}"
        output = _cmd_run(cmd, REGULAR_TIMEOUT)
        return self._to_json(output)

    def get_bucket_versioning(self, Bucket: str) -> dict:
        cmd = f"{aws_binary_path} {self.common_flags} s3api get-bucket-versioning --bucket {Bucket} --endpoint {self.s3gate_endpoint}"
        output = _cmd_run(cmd, REGULAR_TIMEOUT)
        return self._to_json(output)

    def get_bucket_location(self, Bucket: str) -> dict:
        cmd = f"{aws_binary_path} {self.common_flags} s3api get-bucket-location --bucket {Bucket} --endpoint {self.s3gate_endpoint}"
        output = _cmd_run(cmd, REGULAR_TIMEOUT)
        return self._to_json(output)

    def put_bucket_versioning(self, Bucket: str, VersioningConfiguration: dict) -> dict:
        cmd = (
            f"{aws_binary_path} {self.common_flags} s3api put-bucket-versioning --bucket {Bucket} "
            f"--versioning-configuration Status={VersioningConfiguration.get('Status')} "
            f"--endpoint {self.s3gate_endpoint}"
        )
        output = _cmd_run(cmd)
        return self._to_json(output)

    def list_objects(
        self,
        Bucket: str,
        EncodingType: Optional[str] = None,
        Prefix: Optional[str] = None,
        Delimiter: Optional[str] = None,
    ) -> dict:
        cmd = f"{aws_binary_path} {self.common_flags} s3api list-objects --bucket {Bucket} --endpoint {self.s3gate_endpoint}"
        if EncodingType is not None:
            cmd += f" --encoding-type {shlex.quote(EncodingType)}"
        if Prefix is not None:
            cmd += f" --prefix {shlex.quote(Prefix)}"
        if Delimiter is not None:
            cmd += f" --delimiter {shlex.quote(Delimiter)}"
        output = _cmd_run(cmd)
        return self._to_json(output)

    def list_objects_v2(
        self,
        Bucket: str,
        MaxKeys: Optional[int] = None,
        MaxItems: Optional[int] = None,
        PageSize: Optional[int] = None,
        StartingToken: Optional[str] = None,
        EncodingType: Optional[str] = None,
        Prefix: Optional[str] = None,
        Delimiter: Optional[str] = None,
    ) -> dict:
        common_flags = self.common_flags
        if MaxKeys or MaxItems or PageSize or StartingToken:
            common_flags = common_flags.replace("--no-paginate", "")
        cmd = f"{aws_binary_path} {common_flags} s3api list-objects-v2 --bucket {Bucket} --endpoint {self.s3gate_endpoint}"

        if MaxKeys:
            cmd += f" --max-keys {MaxKeys}"
        if MaxItems:
            cmd += f" --max-items {MaxItems}"
        if PageSize:
            cmd += f" --page-size {PageSize}"
        if StartingToken:
            cmd += f" --starting-token {StartingToken}"
        if EncodingType is not None:
            cmd += f" --encoding-type {shlex.quote(EncodingType)}"
        if Prefix is not None:
            cmd += f" --prefix {shlex.quote(Prefix)}"
        if Delimiter is not None:
            cmd += f" --delimiter {shlex.quote(Delimiter)}"

        output = _cmd_run(cmd)
        return self._to_json(output)

    def list_object_versions(self, Bucket: str, Prefix: str = "", MaxKeys: int = 1000) -> dict:
        common_flags = self.common_flags
        if MaxKeys:
            common_flags = common_flags.replace("--no-paginate", "")

        cmd = f"{aws_binary_path} {common_flags} s3api list-object-versions --bucket {Bucket} --endpoint {self.s3gate_endpoint}"

        if MaxKeys:
            cmd += f" --max-keys {MaxKeys}"
        if Prefix:
            cmd += f" --prefix {Prefix}"
        output = _cmd_run(cmd)
        return self._to_json(output)

    def paginated_list_object_versions(
        self,
        Bucket: str,
        Prefix: str = "",
        MaxKeys: Optional[int] = None,
        MaxItems: Optional[int] = None,
        PageSize: Optional[int] = None,
        StartingToken: Optional[str] = None,
    ) -> dict:
        common_flags = self.common_flags.replace("--no-paginate", "")

        cmd = f"{aws_binary_path} {common_flags} s3api list-object-versions --bucket {Bucket} --endpoint {self.s3gate_endpoint}"

        if Prefix:
            cmd += f" --prefix {Prefix}"
        if MaxKeys:
            cmd += f" --max-keys {MaxKeys}"
        if MaxItems:
            cmd += f" --max-items {MaxItems}"
        if PageSize:
            cmd += f" --page-size {PageSize}"
        if StartingToken:
            cmd += f" --starting-token {StartingToken}"

        output = _cmd_run(cmd)
        return self._to_json(output)

    def copy_object(
        self,
        Bucket: str,
        CopySource: str,
        Key: str,
        ACL: Optional[str] = None,
        MetadataDirective: Optional[str] = None,
        Metadata: Optional[dict] = None,
        TaggingDirective: Optional[str] = None,
        Tagging: Optional[str] = None,
        CopySourceIfMatch: Optional[str] = None,
        CopySourceIfNoneMatch: Optional[str] = None,
    ) -> dict:
        cmd = (
            f"{aws_binary_path} {self.common_flags} s3api copy-object --copy-source {CopySource} "
            f"--bucket {Bucket} --key {Key} --endpoint {self.s3gate_endpoint}"
        )
        if ACL:
            cmd += f" --acl {ACL}"
        if MetadataDirective:
            cmd += f" --metadata-directive {MetadataDirective}"
        if Metadata:
            cmd += " --metadata "
            for key, value in Metadata.items():
                cmd += f" {key}={value}"
        if TaggingDirective:
            cmd += f" --tagging-directive {TaggingDirective}"
        if Tagging:
            cmd += f" --tagging {Tagging}"
        if CopySourceIfMatch is not None:
            cmd += f" --copy-source-if-match {shlex.quote(CopySourceIfMatch)}"
        if CopySourceIfNoneMatch is not None:
            cmd += f" --copy-source-if-none-match {shlex.quote(CopySourceIfNoneMatch)}"
        output = _cmd_run(cmd, LONG_TIMEOUT)
        return self._to_json(output)

    def head_bucket(self, Bucket: str) -> dict:
        cmd = f"{aws_binary_path} {self.common_flags} s3api head-bucket --bucket {Bucket} --endpoint {self.s3gate_endpoint}"
        output = _cmd_run(cmd)
        return self._to_json(output)

    def put_object(
        self,
        Body: str,
        Bucket: str,
        Key: str,
        Metadata: Optional[dict] = None,
        Tagging: Optional[str] = None,
        ACL: Optional[str] = None,
        ObjectLockMode: Optional[str] = None,
        ObjectLockRetainUntilDate: Optional[datetime] = None,
        GrantFullControl: Optional[str] = None,
        GrantRead: Optional[str] = None,
        ContentType: Optional[str] = None,
        CacheControl: Optional[str] = None,
        ContentDisposition: Optional[str] = None,
        ContentEncoding: Optional[str] = None,
        ContentLanguage: Optional[str] = None,
    ) -> dict:
        cmd = (
            f"{aws_binary_path} {self.common_flags} s3api put-object --bucket {Bucket} --key {shlex.quote(Key)} "
            f"--body {shlex.quote(Body)} --endpoint {self.s3gate_endpoint}"
        )
        if Metadata:
            cmd += " --metadata"
            for key, value in Metadata.items():
                cmd += f" {key}={value}"
        if Tagging:
            cmd += f" --tagging '{Tagging}'"
        if ACL:
            cmd += f" --acl {ACL}"
        if ObjectLockMode:
            cmd += f" --object-lock-mode {ObjectLockMode}"
        if ObjectLockRetainUntilDate:
            cmd += f' --object-lock-retain-until-date "{ObjectLockRetainUntilDate}"'
        if GrantFullControl:
            cmd += f" --grant-full-control '{GrantFullControl}'"
        if GrantRead:
            cmd += f" --grant-read {GrantRead}"
        if ContentType is not None:
            cmd += f" --content-type {shlex.quote(ContentType)}"
        if CacheControl is not None:
            cmd += f" --cache-control {shlex.quote(CacheControl)}"
        if ContentDisposition is not None:
            cmd += f" --content-disposition {shlex.quote(ContentDisposition)}"
        if ContentEncoding is not None:
            cmd += f" --content-encoding {shlex.quote(ContentEncoding)}"
        if ContentLanguage is not None:
            cmd += f" --content-language {shlex.quote(ContentLanguage)}"
        output = _cmd_run(cmd, LONG_TIMEOUT)
        return self._to_json(output)

    def head_object(
        self,
        Bucket: str,
        Key: str,
        VersionId: str = None,
        IfMatch: Optional[str] = None,
        IfNoneMatch: Optional[str] = None,
    ) -> dict:
        version = f" --version-id {VersionId}" if VersionId else ""
        cmd = (
            f"{aws_binary_path} {self.common_flags} s3api head-object --bucket {Bucket} --key {shlex.quote(Key)} "
            f"{version} --endpoint {self.s3gate_endpoint}"
        )
        if IfMatch is not None:
            cmd += f" --if-match {shlex.quote(IfMatch)}"
        if IfNoneMatch is not None:
            cmd += f" --if-none-match {shlex.quote(IfNoneMatch)}"
        output = _cmd_run(cmd)
        return self._to_json(output)

    def get_object(
        self,
        Bucket: str,
        Key: str,
        file_path: str,
        VersionId: Optional[str] = None,
        Range: Optional[str] = None,
        IfMatch: Optional[str] = None,
        IfNoneMatch: Optional[str] = None,
    ) -> dict:
        version = f" --version-id {VersionId}" if VersionId else ""
        cmd = (
            f"{aws_binary_path} {self.common_flags} s3api get-object --bucket {Bucket} --key {shlex.quote(Key)} "
            f"{version} {file_path} --endpoint {self.s3gate_endpoint}"
        )
        if Range:
            cmd += f" --range {Range}"
        if IfMatch is not None:
            cmd += f" --if-match {shlex.quote(IfMatch)}"
        if IfNoneMatch is not None:
            cmd += f" --if-none-match {shlex.quote(IfNoneMatch)}"
        output = _cmd_run(cmd, REGULAR_TIMEOUT)
        return self._to_json(output)

    def get_object_acl(self, Bucket: str, Key: str, VersionId: Optional[str] = None) -> dict:
        version = f" --version-id {VersionId}" if VersionId else ""
        cmd = (
            f"{aws_binary_path} {self.common_flags} s3api get-object-acl --bucket {Bucket} --key {Key} "
            f"{version} --endpoint {self.s3gate_endpoint}"
        )
        output = _cmd_run(cmd, REGULAR_TIMEOUT)
        return self._to_json(output)

    def put_object_acl(
        self,
        Bucket: str,
        Key: str,
        ACL: Optional[str] = None,
        GrantWrite: Optional[str] = None,
        GrantRead: Optional[str] = None,
    ) -> dict:
        cmd = (
            f"{aws_binary_path} {self.common_flags} s3api put-object-acl --bucket {Bucket} --key {Key} "
            f" --endpoint {self.s3gate_endpoint}"
        )
        if ACL:
            cmd += f" --acl {ACL}"
        if GrantWrite:
            cmd += f" --grant-write {GrantWrite}"
        if GrantRead:
            cmd += f" --grant-read {GrantRead}"
        output = _cmd_run(cmd, REGULAR_TIMEOUT)
        return self._to_json(output)

    def put_bucket_acl(
        self,
        Bucket: str,
        ACL: Optional[str] = None,
        GrantWrite: Optional[str] = None,
        GrantRead: Optional[str] = None,
    ) -> dict:
        cmd = f"{aws_binary_path} {self.common_flags} s3api put-bucket-acl --bucket {Bucket}  --endpoint {self.s3gate_endpoint}"
        if ACL:
            cmd += f" --acl {ACL}"
        if GrantWrite:
            cmd += f" --grant-write {GrantWrite}"
        if GrantRead:
            cmd += f" --grant-read {GrantRead}"
        output = _cmd_run(cmd, REGULAR_TIMEOUT)
        return self._to_json(output)

    def delete_objects(self, Bucket: str, Delete: dict) -> dict:
        file_path = os.path.join(get_assets_dir_path(), "delete.json")
        with open(file_path, "w") as out_file:
            out_file.write(json.dumps(Delete))
        logger.info(f"Input file for delete-objects: {json.dumps(Delete)}")

        cmd = (
            f"{aws_binary_path} {self.common_flags} s3api delete-objects --bucket {Bucket} "
            f"--delete file://{file_path} --endpoint {self.s3gate_endpoint}"
        )
        output = _cmd_run(cmd, LONG_TIMEOUT)
        return self._to_json(output)

    def delete_object(self, Bucket: str, Key: str, VersionId: str = None) -> dict:
        version = f" --version-id {VersionId}" if VersionId else ""
        cmd = (
            f"{aws_binary_path} {self.common_flags} s3api delete-object --bucket {Bucket} "
            f"--key {Key} {version} --endpoint {self.s3gate_endpoint}"
        )
        output = _cmd_run(cmd, LONG_TIMEOUT)
        return self._to_json(output)

    def get_object_attributes(
        self,
        bucket: str,
        key: str,
        *attributes: str,
        version_id: str = None,
        max_parts: int = None,
        part_number: int = None,
    ) -> dict:
        attrs = ",".join(attributes)
        version = f" --version-id {version_id}" if version_id else ""
        parts = f"--max-parts {max_parts}" if max_parts else ""
        part_number = f"--part-number-marker {part_number}" if part_number else ""
        cmd = (
            f"{aws_binary_path} {self.common_flags} s3api get-object-attributes --bucket {bucket} "
            f"--key {key} {version} {parts} {part_number} --object-attributes {attrs} "
            f"--endpoint {self.s3gate_endpoint}"
        )
        output = _cmd_run(cmd)
        return self._to_json(output)

    def delete_bucket(self, Bucket: str) -> dict:
        cmd = f"{aws_binary_path} {self.common_flags} s3api delete-bucket --bucket {Bucket} --endpoint {self.s3gate_endpoint}"
        output = _cmd_run(cmd, LONG_TIMEOUT)
        return self._to_json(output)

    def get_bucket_tagging(self, Bucket: str) -> dict:
        cmd = f"{aws_binary_path} {self.common_flags} s3api get-bucket-tagging --bucket {Bucket} --endpoint {self.s3gate_endpoint}"
        output = _cmd_run(cmd)
        return self._to_json(output)

    def get_bucket_policy(self, Bucket: str) -> dict:
        cmd = f"{aws_binary_path} {self.common_flags} s3api get-bucket-policy --bucket {Bucket} --endpoint {self.s3gate_endpoint}"
        output = _cmd_run(cmd)
        return self._to_json(output)

    def put_bucket_policy(self, Bucket: str, Policy: dict) -> dict:
        cmd = (
            f"{aws_binary_path} {self.common_flags} s3api put-bucket-policy --bucket {Bucket} "
            f"--policy {json.dumps(Policy)} --endpoint {self.s3gate_endpoint}"
        )
        output = _cmd_run(cmd)
        return self._to_json(output)

    def get_bucket_cors(self, Bucket: str) -> dict:
        cmd = f"{aws_binary_path} {self.common_flags} s3api get-bucket-cors --bucket {Bucket} --endpoint {self.s3gate_endpoint}"
        output = _cmd_run(cmd)
        return self._to_json(output)

    def put_bucket_cors(self, Bucket: str, CORSConfiguration: dict) -> dict:
        cmd = (
            f"{aws_binary_path} {self.common_flags} s3api put-bucket-cors --bucket {Bucket} "
            f"--cors-configuration '{json.dumps(CORSConfiguration)}' --endpoint {self.s3gate_endpoint}"
        )
        output = _cmd_run(cmd)
        return self._to_json(output)

    def delete_bucket_cors(self, Bucket: str) -> dict:
        cmd = f"{aws_binary_path} {self.common_flags} s3api delete-bucket-cors --bucket {Bucket} --endpoint {self.s3gate_endpoint}"
        output = _cmd_run(cmd)
        return self._to_json(output)

    def put_bucket_tagging(self, Bucket: str, Tagging: dict) -> dict:
        cmd = (
            f"{aws_binary_path} {self.common_flags} s3api put-bucket-tagging --bucket {Bucket} "
            f"--tagging '{json.dumps(Tagging)}' --endpoint {self.s3gate_endpoint}"
        )
        output = _cmd_run(cmd)
        return self._to_json(output)

    def delete_bucket_tagging(self, Bucket: str) -> dict:
        cmd = f"{aws_binary_path} {self.common_flags} s3api delete-bucket-tagging --bucket {Bucket} --endpoint {self.s3gate_endpoint}"
        output = _cmd_run(cmd)
        return self._to_json(output)

    def put_object_retention(
        self,
        Bucket: str,
        Key: str,
        Retention: dict,
        VersionId: Optional[str] = None,
        BypassGovernanceRetention: Optional[bool] = None,
    ) -> dict:
        version = f" --version-id {VersionId}" if VersionId else ""
        cmd = (
            f"{aws_binary_path} {self.common_flags} s3api put-object-retention --bucket {Bucket} --key {Key} "
            f"{version} --retention '{json.dumps(Retention, indent=4, sort_keys=True, default=str)}' --endpoint {self.s3gate_endpoint}"
        )
        if BypassGovernanceRetention is not None:
            cmd += " --bypass-governance-retention"
        output = _cmd_run(cmd)
        return self._to_json(output)

    def put_object_tagging(self, Bucket: str, Key: str, Tagging: dict) -> dict:
        cmd = (
            f"{aws_binary_path} {self.common_flags} s3api put-object-tagging --bucket {Bucket} --key {Key} "
            f"--tagging '{json.dumps(Tagging)}' --endpoint {self.s3gate_endpoint}"
        )
        output = _cmd_run(cmd)
        return self._to_json(output)

    def get_object_tagging(self, Bucket: str, Key: str, VersionId: Optional[str] = None) -> dict:
        version = f" --version-id {VersionId}" if VersionId else ""
        cmd = (
            f"{aws_binary_path} {self.common_flags} s3api get-object-tagging --bucket {Bucket} --key {Key} "
            f"{version}  --endpoint {self.s3gate_endpoint}"
        )
        output = _cmd_run(cmd, REGULAR_TIMEOUT)
        return self._to_json(output)

    def delete_object_tagging(self, Bucket: str, Key: str) -> dict:
        cmd = (
            f"{aws_binary_path} {self.common_flags} s3api delete-object-tagging --bucket {Bucket} "
            f"--key {Key} --endpoint {self.s3gate_endpoint}"
        )
        output = _cmd_run(cmd)
        return self._to_json(output)

    @allure.step("Sync directory S3")
    def sync(
        self,
        bucket_name: str,
        dir_path: str,
        ACL: Optional[str] = None,
        Metadata: Optional[dict] = None,
    ) -> dict:
        cmd = f"{aws_binary_path} {self.common_flags} s3 sync {dir_path}  s3://{bucket_name} --endpoint-url {self.s3gate_endpoint}"
        if Metadata:
            cmd += " --metadata"
            for key, value in Metadata.items():
                cmd += f" {key}={value}"
        if ACL:
            cmd += f" --acl {ACL}"
        output = _cmd_run(cmd, LONG_TIMEOUT)
        return self._to_json(output)

    @allure.step("CP directory S3")
    def cp(
        self,
        bucket_name: str,
        dir_path: str,
        ACL: Optional[str] = None,
        Metadata: Optional[dict] = None,
    ) -> dict:
        cmd = (
            f"{aws_binary_path} {self.common_flags} s3 cp {dir_path}  s3://{bucket_name} "
            f"--endpoint-url {self.s3gate_endpoint}  --recursive"
        )
        if Metadata:
            cmd += " --metadata"
            for key, value in Metadata.items():
                cmd += f" {key}={value}"
        if ACL:
            cmd += f" --acl {ACL}"
        output = _cmd_run(cmd, LONG_TIMEOUT)
        return self._to_json(output)

    def create_multipart_upload(self, Bucket: str, Key: str) -> dict:
        cmd = (
            f"{aws_binary_path} {self.common_flags} s3api create-multipart-upload --bucket {Bucket} "
            f"--key {Key} --endpoint-url {self.s3gate_endpoint}"
        )
        output = _cmd_run(cmd)
        return self._to_json(output)

    def list_multipart_uploads(
        self,
        Bucket: str,
        MaxKeys: Optional[int] = None,
        MaxItems: Optional[int] = None,
        PageSize: Optional[int] = None,
        StartingToken: Optional[str] = None,
    ) -> dict:
        common_flags = self.common_flags
        if MaxKeys or MaxItems or PageSize or StartingToken:
            common_flags = common_flags.replace("--no-paginate", "")
        cmd = f"{aws_binary_path} {common_flags} s3api list-multipart-uploads --bucket {Bucket} --endpoint-url {self.s3gate_endpoint}"

        if MaxKeys:
            cmd += f" --max-keys {MaxKeys}"
        if MaxItems:
            cmd += f" --max-items {MaxItems}"
        if PageSize:
            cmd += f" --page-size {PageSize}"
        if StartingToken:
            cmd += f" --starting-token {StartingToken}"

        output = _cmd_run(cmd)
        return self._to_json(output)

    def abort_multipart_upload(self, Bucket: str, Key: str, UploadId: str) -> dict:
        cmd = (
            f"{aws_binary_path} {self.common_flags} s3api abort-multipart-upload  --bucket {Bucket} "
            f"--key {Key} --upload-id {UploadId} --endpoint-url {self.s3gate_endpoint}"
        )
        output = _cmd_run(cmd)
        return self._to_json(output)

    def upload_part(self, UploadId: str, Bucket: str, Key: str, PartNumber: int, Body: str) -> dict:
        cmd = (
            f"{aws_binary_path} {self.common_flags} s3api upload-part --bucket {Bucket} --key {Key} "
            f"--upload-id {UploadId} --part-number {PartNumber} --body {Body} "
            f"--endpoint-url {self.s3gate_endpoint}"
        )
        output = _cmd_run(cmd, LONG_TIMEOUT)
        return self._to_json(output)

    def upload_part_copy(
        self,
        UploadId: str,
        Bucket: str,
        Key: str,
        PartNumber: int,
        CopySource: str,
        CopySourceIfMatch: Optional[str] = None,
        CopySourceIfNoneMatch: Optional[str] = None,
    ) -> dict:
        cmd = (
            f"{aws_binary_path} {self.common_flags} s3api upload-part-copy --bucket {Bucket} --key {Key} "
            f"--upload-id {UploadId} --part-number {PartNumber} --copy-source {CopySource} "
            f"--endpoint-url {self.s3gate_endpoint}"
        )
        if CopySourceIfMatch is not None:
            cmd += f" --copy-source-if-match {shlex.quote(CopySourceIfMatch)}"
        if CopySourceIfNoneMatch is not None:
            cmd += f" --copy-source-if-none-match {shlex.quote(CopySourceIfNoneMatch)}"
        output = _cmd_run(cmd, LONG_TIMEOUT)
        return self._to_json(output)

    def list_parts(
        self,
        UploadId: str,
        Bucket: str,
        Key: str,
        MaxKeys: Optional[int] = None,
        MaxItems: Optional[int] = None,
        PageSize: Optional[int] = None,
        StartingToken: Optional[str] = None,
        PartNumberMarker: Optional[int] = None,
    ) -> dict:
        common_flags = self.common_flags
        if MaxKeys or MaxItems or PageSize or StartingToken:
            common_flags = common_flags.replace("--no-paginate", "")

        cmd = (
            f"{aws_binary_path} {common_flags} s3api list-parts --bucket {Bucket} --key {Key} "
            f"--upload-id {UploadId} --endpoint-url {self.s3gate_endpoint}"
        )

        if MaxKeys:
            cmd += f" --max-keys {MaxKeys}"
        if MaxItems:
            cmd += f" --max-items {MaxItems}"
        if PageSize:
            cmd += f" --page-size {PageSize}"
        if StartingToken:
            cmd += f" --starting-token {StartingToken}"
        if PartNumberMarker is not None:
            cmd += f" --part-number-marker {PartNumberMarker}"

        output = _cmd_run(cmd)
        return self._to_json(output)

    def complete_multipart_upload(self, Bucket: str, Key: str, UploadId: str, MultipartUpload: dict) -> dict:
        file_path = os.path.join(get_assets_dir_path(), "parts.json")
        with open(file_path, "w") as out_file:
            out_file.write(json.dumps(MultipartUpload))
        logger.info(f"Input file for complete-multipart-upload: {json.dumps(MultipartUpload)}")

        cmd = (
            f"{aws_binary_path} {self.common_flags} s3api complete-multipart-upload --bucket {Bucket} "
            f"--key {Key}  --upload-id {UploadId} --multipart-upload file://{file_path} "
            f"--endpoint-url {self.s3gate_endpoint}"
        )
        output = _cmd_run(cmd)
        return self._to_json(output)

    def put_object_lock_configuration(self, Bucket, ObjectLockConfiguration):
        cmd = (
            f"{aws_binary_path} {self.common_flags} s3api put-object-lock-configuration --bucket {Bucket} "
            f"--object-lock-configuration '{json.dumps(ObjectLockConfiguration)}' --endpoint-url {self.s3gate_endpoint}"
        )
        output = _cmd_run(cmd)
        return self._to_json(output)

    def get_object_lock_configuration(self, Bucket):
        cmd = (
            f"{aws_binary_path} {self.common_flags} s3api get-object-lock-configuration --bucket {Bucket} "
            f"--endpoint-url {self.s3gate_endpoint}"
        )
        output = _cmd_run(cmd)
        return self._to_json(output)

    def put_bucket_ownership_controls(self, Bucket, OwnershipControls):
        cmd = (
            f"{aws_binary_path} {self.common_flags} s3api put-bucket-ownership-controls --bucket {Bucket} "
            f'--ownership-controls \'{{"Rules": [{{"ObjectOwnership": "{OwnershipControls["Rules"][0]["ObjectOwnership"]}"}}]}}\' '
            f"--endpoint-url {self.s3gate_endpoint}"
        )
        output = _cmd_run(cmd)
        return self._to_json(output)

    def generate_presigned_url(self, ClientMethod: str, Params: dict, ExpiresIn: int, HttpMethod: str):
        cmd = (
            f"{aws_binary_path} s3 {self.common_flags} --endpoint {self.s3gate_endpoint} presign "
            f"s3://{Params['Bucket']}/{Params['Key']} --expires-in {ExpiresIn}"
        )
        return _cmd_run(cmd)

    @staticmethod
    def _to_json(output: str) -> dict:
        json_output = {}
        try:
            json_output = json.loads(output)
        except Exception:
            if "{" not in output and "}" not in output:
                logger.warning(f"Could not parse json from output {output}")
                return json_output
            json_output = json.loads(output[output.index("{") :])

        return json_output
