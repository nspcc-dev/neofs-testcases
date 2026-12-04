import fcntl
import json
import logging
import os
import random
import re
import string
import subprocess
import uuid
from functools import lru_cache
from typing import Any, Optional

import allure
import base58
import boto3
import pytest
import urllib3
from botocore.config import Config
from botocore.exceptions import ClientError
from helpers.aws_cli_client import AwsCliClient, aws_binary_path
from helpers.cli_helpers import _cmd_run, _configure_aws_cli
from helpers.container import refill_gas
from neofs_env.neofs_env_test_base import NeofsEnvTestBase
from neofs_testlib.env.env import NeoFSEnv, NodeWallet
from neofs_testlib.utils.wallet import get_last_public_key_from_wallet
from pytest import FixtureRequest
from s3 import s3_bucket, s3_object

# Disable warnings on self-signed certificate which the
# boto library produces on requests to S3-gate in dev-env
urllib3.disable_warnings()

logger = logging.getLogger("NeoLogger")
CREDENTIALS_CREATE_TIMEOUT = "1m"

# Number of attempts that S3 clients will attempt per each request (1 means single attempt
# without any retries)
MAX_REQUEST_ATTEMPTS = 1
RETRY_MODE = "standard"

_CONTRACT_ACCESS_KEY_BYTES = 16
_CONTRACT_ACCESS_KEY_MIN_LEN = 16
_CONTRACT_ACCESS_KEY_MAX_LEN = 22
_FUNDED_WALLETS: set[tuple[str, str]] = set()


@lru_cache(maxsize=None)
def _authmate_has_rpc_endpoint(abs_path: str, mtime_ns: int) -> bool:
    result = subprocess.run(
        [abs_path, "issue-secret", "--help"],
        capture_output=True,
        text=True,
        timeout=30,
        check=True,
    )
    return "--rpc-endpoint" in (result.stdout + result.stderr)


def authmate_uses_contract_access_box(authmate_path: str) -> bool:
    abs_path = os.path.abspath(authmate_path)
    return _authmate_has_rpc_endpoint(abs_path, os.stat(abs_path).st_mtime_ns)


def parse_authmate_json(output: str, required_key: str) -> dict[str, Any]:
    # output may include debug logs before the JSON result; scan each top-level {...} block
    for json_block in re.findall(r"\{.*?\}", output, re.DOTALL):
        try:
            parsed = json.loads(json_block)
        except json.JSONDecodeError:
            continue
        if isinstance(parsed, dict) and required_key in parsed:
            return parsed
    raise AssertionError(f"Could not find JSON with '{required_key}' in output:\n{output}")


def validate_contract_access_key_id(access_key_id: str) -> None:
    assert "0" not in access_key_id, f"Contract access_key_id must not contain '0': {access_key_id!r}"
    assert _CONTRACT_ACCESS_KEY_MIN_LEN <= len(access_key_id) <= _CONTRACT_ACCESS_KEY_MAX_LEN, (
        f"Unexpected contract access_key_id length {len(access_key_id)}: {access_key_id!r}"
    )
    decoded = base58.b58decode(access_key_id)
    assert len(decoded) == _CONTRACT_ACCESS_KEY_BYTES, (
        f"Expected {_CONTRACT_ACCESS_KEY_BYTES} decoded bytes for contract access_key_id, got {len(decoded)}"
    )


def _ensure_fschain_gas(neofs_env: NeoFSEnv, wallet: NodeWallet) -> None:
    key = (neofs_env._env_dir, wallet.address)
    if key not in _FUNDED_WALLETS:
        refill_gas(neofs_env, wallet.path, wallet.address)
        _FUNDED_WALLETS.add(key)


class TestNeofsS3Base(NeofsEnvTestBase):
    s3_client: Any = None  # noqa
    neofs_env: NeoFSEnv = None
    access_key_id: str = None
    secret_access_key: str = None

    @pytest.fixture(scope="class", autouse=True)
    def fill_mandatory_dependencies(self, request, neofs_env: NeoFSEnv):
        request.cls.shell = neofs_env.shell
        request.cls.neofs_env = neofs_env
        yield

    @pytest.fixture(scope="class", autouse=True)
    @allure.title("[Class/Autouse]: Create S3 client")
    def s3_client(  # noqa
        self,
        default_wallet: NodeWallet,
        request: FixtureRequest,
        neofs_env: NeoFSEnv,
    ) -> Any:
        wallet = default_wallet
        access_key_id, secret_access_key = init_s3_credentials(wallet, neofs_env)

        if "aws cli" in request.param:
            client = configure_cli_client(access_key_id, secret_access_key, f"https://{neofs_env.s3_gw.endpoint}")
        else:
            client = configure_boto3_client(access_key_id, secret_access_key, f"https://{neofs_env.s3_gw.endpoint}")
        TestNeofsS3Base.neofs_env = neofs_env
        TestNeofsS3Base.s3_client = client
        TestNeofsS3Base.wallet = wallet
        TestNeofsS3Base.access_key_id = access_key_id
        TestNeofsS3Base.secret_access_key = secret_access_key

    @pytest.fixture
    @allure.title("Create/delete bucket")
    def bucket(self):
        bucket = s3_bucket.create_bucket_s3(self.s3_client, bucket_configuration="rep-1")
        yield bucket
        self.delete_all_object_in_bucket(bucket)

    @pytest.fixture
    @allure.title("Create two buckets")
    def two_buckets(self):
        bucket_1 = s3_bucket.create_bucket_s3(self.s3_client, bucket_configuration="rep-1")
        bucket_2 = s3_bucket.create_bucket_s3(self.s3_client, bucket_configuration="rep-1")
        yield bucket_1, bucket_2
        for bucket in [bucket_1, bucket_2]:
            self.delete_all_object_in_bucket(bucket)

    def delete_all_object_in_bucket(self, bucket):
        versioning_status = s3_bucket.get_bucket_versioning_status(self.s3_client, bucket)
        if versioning_status == s3_bucket.VersioningStatus.ENABLED.value:
            # From versioned bucket we should delete all versions and delete markers of all objects
            objects_versions = s3_object.list_objects_versions_s3(self.s3_client, bucket)
            if objects_versions:
                s3_object.delete_object_versions_s3_without_dm(self.s3_client, bucket, objects_versions)
            objects_delete_markers = s3_object.list_objects_delete_markers_s3(self.s3_client, bucket)
            if objects_delete_markers:
                s3_object.delete_object_versions_s3_without_dm(self.s3_client, bucket, objects_delete_markers)

        else:
            # From non-versioned bucket it's sufficient to delete objects by key
            objects = s3_object.list_objects_s3(self.s3_client, bucket)
            if objects:
                s3_object.delete_objects_s3(self.s3_client, bucket, objects)
            objects_delete_markers = s3_object.list_objects_delete_markers_s3(self.s3_client, bucket)
            if objects_delete_markers:
                s3_object.delete_object_versions_s3_without_dm(self.s3_client, bucket, objects_delete_markers)

        # Delete the bucket itself
        s3_bucket.delete_bucket_s3(self.s3_client, bucket)


@allure.step("Init S3 Credentials")
def init_s3_credentials(
    wallet: NodeWallet,
    neofs_env: NeoFSEnv,
    policy: Optional[str] = None,
    placement_policy: Optional[str] = "REP 1",
    s3_gw=None,
    authmate_path: Optional[str] = None,
    lifetime: Optional[str] = None,
    namespace: Optional[str] = None,
) -> tuple[str, str]:
    s3_gw = s3_gw or neofs_env.s3_gw
    authmate = authmate_path or neofs_env.neofs_s3_authmate_path
    gate_public_key = get_last_public_key_from_wallet(s3_gw.wallet.path, s3_gw.wallet.password)
    uses_contract = authmate_uses_contract_access_box(authmate)

    cmd = [
        authmate,
        "--debug",
        "--with-log",
        "--timeout",
        CREDENTIALS_CREATE_TIMEOUT,
        "issue-secret",
        "--wallet",
        wallet.path,
        f"--gate-public-key={gate_public_key}",
    ]

    if uses_contract:
        _ensure_fschain_gas(neofs_env, wallet)
        cmd.extend(["--rpc-endpoint", f"http://{neofs_env.fschain_rpc}"])
        if namespace is not None:
            cmd.extend(["--namespace", namespace])
    else:
        if namespace is not None:
            raise ValueError("namespace is only supported with contract-backed neofs-s3-authmate")
        bucket = str(uuid.uuid4())
        policy = policy or "pytest_tests/data/container_policy.json"
        cmd.extend(
            [
                "--peer",
                neofs_env.storage_nodes[0].endpoint,
                "--container-friendly-name",
                bucket,
                "--container-placement-policy",
                placement_policy,
                "--container-policy",
                policy,
            ]
        )

    if lifetime is not None:
        cmd.extend(["--lifetime", lifetime])

    logger.info(f"Executing command: {' '.join(cmd)}")

    try:
        env = {**os.environ, "AUTHMATE_WALLET_PASSPHRASE": wallet.password}
        result = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=120)
        if result.returncode != 0:
            raise AssertionError(
                f"issue-secret exited with code {result.returncode}\nstdout:\n{result.stdout}\nstderr:\n{result.stderr}"
            )

        parsed_json_block = parse_authmate_json(result.stdout, "secret_access_key")
        access_key_id = parsed_json_block["access_key_id"]
        secret_access_key = parsed_json_block["secret_access_key"]

        if uses_contract:
            assert "container_id" not in parsed_json_block, (
                f"Unexpected container_id in contract issue-secret output: {parsed_json_block}"
            )
            validate_contract_access_key_id(access_key_id)
        else:
            cid = parsed_json_block["container_id"]
            cli = neofs_env.neofs_cli(neofs_env.generate_cli_config(wallet))
            list_result = cli.container.list(rpc_endpoint=neofs_env.sn_rpc, wallet=wallet.path)
            containers_list = list_result.stdout.split()
            assert cid in containers_list, f"Expected cid {cid} in {containers_list}"

        return access_key_id, secret_access_key
    except Exception as exc:
        raise RuntimeError(f"Failed to init s3 credentials because of error\n{exc}") from exc


@allure.step("Configure S3 client (boto3)")
def configure_boto3_client(access_key_id: str, secret_access_key: str, s3gate_endpoint: str):
    try:
        session = boto3.Session()
        config = Config(
            retries={
                "max_attempts": MAX_REQUEST_ATTEMPTS,
                "mode": RETRY_MODE,
            },
            signature_version="v4",
        )

        s3_client = session.client(
            service_name="s3",
            aws_access_key_id=access_key_id,
            aws_secret_access_key=secret_access_key,
            config=config,
            endpoint_url=s3gate_endpoint,
            verify=False,
        )
        return s3_client
    except ClientError as err:
        raise Exception(
            f"Error Message: {err.response['Error']['Message']}\n"
            f"Http status code: {err.response['ResponseMetadata']['HTTPStatusCode']}"
        ) from err


@allure.step("Configure S3 client (aws cli)")
def configure_cli_client(access_key_id: str, secret_access_key: str, s3gate_endpoint: str):
    try:
        with open("S3_CONFIG_LOCK", "w") as lock_file:
            fcntl.flock(lock_file, fcntl.LOCK_EX)
            try:
                profile = _generate_random_profile()
                client = AwsCliClient(s3gate_endpoint, profile)
                _configure_aws_cli(f"{aws_binary_path} configure --profile {profile}", access_key_id, secret_access_key)
                _cmd_run(f"{aws_binary_path} configure set max_attempts {MAX_REQUEST_ATTEMPTS}")
                _cmd_run(f"{aws_binary_path} configure set retry_mode {RETRY_MODE}")
            finally:
                fcntl.flock(lock_file, fcntl.LOCK_UN)
        return client
    except Exception as err:
        if "command was not found or was not executable" in str(err):
            pytest.skip("AWS CLI was not found")
        else:
            raise RuntimeError("Error while configuring AwsCliClient") from err


def _generate_random_profile():
    random_postfix = "".join(random.choice(string.ascii_letters + string.digits) for _ in range(10))
    return f"profile__{random_postfix}"
