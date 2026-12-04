import os
import subprocess
import time
from typing import Optional

import allure
import pytest
from botocore.exceptions import ClientError
from helpers.common import get_assets_dir_path
from helpers.file_helper import generate_file, get_file_hash
from neofs_testlib.env.env import S3_GW, NeoFSEnv, NodeWallet
from neofs_testlib.utils.wallet import get_last_public_key_from_wallet
from s3 import s3_bucket, s3_object
from s3.s3_base import (
    authmate_uses_contract_access_box,
    configure_boto3_client,
    init_s3_credentials,
    parse_authmate_json,
)

# Pinned pre-contract authmate release used to issue legacy CID0OID keys.
_LEGACY_AUTHMATE_VERSION = "v0.48.0"
# Minimum contract access-box lifetime (30s clock-skew backdating + 1m usable window).
_MIN_CONTRACT_LIFETIME = "1m30s"
_EXPIRY_WAIT_TIMEOUT_SEC = 120
_EXPIRY_POLL_INTERVAL_SEC = 2


def _require_contract_access_box(neofs_env: NeoFSEnv) -> None:
    if not authmate_uses_contract_access_box(neofs_env.neofs_s3_authmate_path):
        pytest.skip("neofs-s3-authmate does not support contract-backed access boxes")


def _get_legacy_authmate_path(neofs_env: NeoFSEnv) -> str:
    if not authmate_uses_contract_access_box(neofs_env.neofs_s3_authmate_path):
        return neofs_env.neofs_s3_authmate_path

    assets_dir = get_assets_dir_path()
    os.makedirs(assets_dir, exist_ok=True)
    legacy_path = os.path.join(assets_dir, f"neofs-s3-authmate-{_LEGACY_AUTHMATE_VERSION}")
    if not os.path.isfile(legacy_path):
        env_config = neofs_env.neofs_env_config or NeoFSEnv._generate_default_neofs_env_config()
        authmate_cfg = env_config["binaries"]["neofs_s3_authmate"]
        NeoFSEnv.download_binary(
            authmate_cfg["repo"],
            _LEGACY_AUTHMATE_VERSION,
            authmate_cfg["file"],
            legacy_path,
        )
    return legacy_path


def _run_issue_secret(
    neofs_env: NeoFSEnv,
    wallet: NodeWallet,
    extra_args: list[str],
) -> subprocess.CompletedProcess:
    gate_public_key = get_last_public_key_from_wallet(neofs_env.s3_gw.wallet.path, neofs_env.s3_gw.wallet.password)
    cmd = [
        neofs_env.neofs_s3_authmate_path,
        "--timeout",
        "1m",
        "issue-secret",
        "--wallet",
        wallet.path,
        f"--gate-public-key={gate_public_key}",
        "--rpc-endpoint",
        f"http://{neofs_env.fschain_rpc}",
        *extra_args,
    ]
    env = {**os.environ, "AUTHMATE_WALLET_PASSPHRASE": wallet.password}
    return subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=60)


def _obtain_secret(
    neofs_env: NeoFSEnv,
    access_key_id: str,
    wallet: Optional[NodeWallet] = None,
    peer: Optional[str] = None,
) -> subprocess.CompletedProcess:
    s3_gw = neofs_env.s3_gw
    cmd = [
        neofs_env.neofs_s3_authmate_path,
        "--timeout",
        "1m",
        "obtain-secret",
        "--rpc-endpoint",
        f"http://{neofs_env.fschain_rpc}",
        "--gate-wallet",
        s3_gw.wallet.path,
        "--access-key-id",
        access_key_id,
    ]
    env = {**os.environ, "AUTHMATE_WALLET_GATE_PASSPHRASE": s3_gw.wallet.password}
    if wallet is not None:
        cmd.extend(["--wallet", wallet.path])
        env["AUTHMATE_WALLET_PASSPHRASE"] = wallet.password
    if peer is not None:
        cmd.extend(["--peer", peer])
    return subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=120)


def _assert_access_denied(client) -> None:
    with pytest.raises(ClientError) as exc_info:
        client.list_buckets()
    err = exc_info.value.response
    assert err["Error"]["Code"] == "AccessDenied", f"Expected AccessDenied, got {err}"
    assert err["ResponseMetadata"]["HTTPStatusCode"] == 403, f"Expected HTTP 403, got {err}"


def _assert_s3_object_roundtrip(client, neofs_env: NeoFSEnv) -> None:
    bucket = s3_bucket.create_bucket_s3(client, bucket_configuration="rep-1")
    file_path = generate_file(neofs_env.get_object_size("simple_object_size"))
    file_name = os.path.basename(file_path)
    uploaded = False
    try:
        with allure.step("Put and get an object through the S3 gateway"):
            s3_object.put_object_s3(client, bucket, file_path)
            uploaded = True
            got_object = s3_object.get_object_s3(client, bucket, file_name)
            assert get_file_hash(got_object) == get_file_hash(file_path), "Object payload differs"
    finally:
        with allure.step("Cleanup bucket and object"):
            if uploaded:
                s3_object.delete_object_s3(client, bucket, file_name)
            s3_bucket.delete_bucket_s3(client, bucket)


@allure.title("Contract-backed issue-secret creates no auth container and works with S3 GW")
@pytest.mark.simple
def test_contract_access_box_issue_and_s3_roundtrip(neofs_env: NeoFSEnv, default_wallet: NodeWallet):
    _require_contract_access_box(neofs_env)

    cli = neofs_env.neofs_cli(neofs_env.generate_cli_config(default_wallet))
    with allure.step("Record wallet containers before issuing credentials"):
        containers_before = set(
            cli.container.list(rpc_endpoint=neofs_env.sn_rpc, wallet=default_wallet.path).stdout.split()
        )

    with allure.step("Issue contract-backed S3 credentials"):
        access_key_id, secret_access_key = init_s3_credentials(default_wallet, neofs_env)

    with allure.step("Verify no auth container was created"):
        containers_after = set(
            cli.container.list(rpc_endpoint=neofs_env.sn_rpc, wallet=default_wallet.path).stdout.split()
        )
        assert containers_after == containers_before, (
            f"Contract-backed issue-secret created unexpected container(s): {containers_after - containers_before}"
        )

    client = configure_boto3_client(access_key_id, secret_access_key, f"https://{neofs_env.s3_gw.endpoint}")
    _assert_s3_object_roundtrip(client, neofs_env)


@allure.title("Contract-backed obtain-secret retrieves secret without NeoFS wallet or peer")
def test_contract_access_box_obtain_secret(neofs_env: NeoFSEnv, default_wallet: NodeWallet):
    _require_contract_access_box(neofs_env)

    with allure.step("Issue contract-backed S3 credentials"):
        access_key_id, secret_access_key = init_s3_credentials(default_wallet, neofs_env)

    with allure.step("Obtain secret via FS-chain RPC and gate wallet only"):
        result = _obtain_secret(neofs_env, access_key_id)
        assert result.returncode == 0, (
            f"obtain-secret failed with code {result.returncode}\nstdout:\n{result.stdout}\nstderr:\n{result.stderr}"
        )
        obtained = parse_authmate_json(result.stdout, "secret_access_key")
        assert obtained["secret_access_key"] == secret_access_key


@allure.title("Contract-backed issue-secret rejects legacy auth-container flags")
@pytest.mark.parametrize(
    "legacy_flag",
    [
        ["--container-id", "dummy"],
        ["--container-friendly-name", "dummy"],
        ["--container-placement-policy", "REP 1"],
        ["--container-policy", "pytest_tests/data/container_policy.json"],
    ],
    ids=["container-id", "container-friendly-name", "container-placement-policy", "container-policy"],
)
def test_contract_access_box_rejects_legacy_flags(
    neofs_env: NeoFSEnv,
    default_wallet: NodeWallet,
    legacy_flag: list[str],
):
    _require_contract_access_box(neofs_env)

    with allure.step(f"Run issue-secret with deprecated flag {legacy_flag[0]}"):
        result = _run_issue_secret(neofs_env, default_wallet, legacy_flag)
        combined = result.stdout + result.stderr
        assert result.returncode != 0, f"Expected {legacy_flag[0]} to be rejected, but succeeded:\n{combined}"
        assert "no longer supported" in combined, f"Expected deprecation error for {legacy_flag[0]}, got:\n{combined}"


@allure.title("S3 GW and authmate remain compatible with legacy CID0OID access keys")
@pytest.mark.simple
def test_legacy_access_key_compatibility(neofs_env: NeoFSEnv, default_wallet: NodeWallet):
    with allure.step(f"Issue legacy access key using neofs-s3-authmate {_LEGACY_AUTHMATE_VERSION}"):
        legacy_authmate = _get_legacy_authmate_path(neofs_env)
        access_key_id, secret_access_key = init_s3_credentials(default_wallet, neofs_env, authmate_path=legacy_authmate)
        assert "0" in access_key_id, f"Expected legacy CID0OID access key ID, got {access_key_id!r}"

    client = configure_boto3_client(access_key_id, secret_access_key, f"https://{neofs_env.s3_gw.endpoint}")
    _assert_s3_object_roundtrip(client, neofs_env)

    with allure.step("Obtain legacy secret with running neofs-s3-authmate"):
        result = _obtain_secret(
            neofs_env,
            access_key_id,
            wallet=default_wallet,
            peer=neofs_env.storage_nodes[0].endpoint,
        )
        assert result.returncode == 0, (
            f"obtain-secret failed for legacy key with code {result.returncode}\n"
            f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
        )
        obtained = parse_authmate_json(result.stdout, "secret_access_key")
        assert obtained["secret_access_key"] == secret_access_key


@allure.title("Contract-backed access box --namespace is enforced by namespace-bound S3 GW")
def test_contract_access_box_namespace_binding(neofs_env: NeoFSEnv, default_wallet: NodeWallet):
    _require_contract_access_box(neofs_env)

    bound_ns = "test-ns"
    other_ns = "other-ns"

    with allure.step(f"Deploy an S3 GW bound to namespace '{bound_ns}'"):
        bound_gw = S3_GW(neofs_env, namespace=bound_ns)
        bound_gw.start()

    try:
        endpoint = f"https://{bound_gw.endpoint}"

        with allure.step(f"Verify credentials issued for '{bound_ns}' are accepted by the bound gateway"):
            access_key_id, secret_access_key = init_s3_credentials(
                default_wallet, neofs_env, s3_gw=bound_gw, namespace=bound_ns
            )
            client = configure_boto3_client(access_key_id, secret_access_key, endpoint)
            s3_bucket.list_buckets_s3(client)

        with allure.step(f"Verify credentials issued for '{other_ns}' are rejected by the bound gateway"):
            access_key_id, secret_access_key = init_s3_credentials(
                default_wallet, neofs_env, s3_gw=bound_gw, namespace=other_ns
            )
            client = configure_boto3_client(access_key_id, secret_access_key, endpoint)
            _assert_access_denied(client)

        with allure.step("Verify credentials without a namespace are rejected by the bound gateway"):
            access_key_id, secret_access_key = init_s3_credentials(default_wallet, neofs_env, s3_gw=bound_gw)
            client = configure_boto3_client(access_key_id, secret_access_key, endpoint)
            _assert_access_denied(client)
    finally:
        bound_gw.stop()

    with allure.step(f"Verify credentials issued for '{bound_ns}' are accepted by an unbound gateway"):
        access_key_id, secret_access_key = init_s3_credentials(default_wallet, neofs_env, namespace=bound_ns)
        client = configure_boto3_client(access_key_id, secret_access_key, f"https://{neofs_env.s3_gw.endpoint}")
        s3_bucket.list_buckets_s3(client)


@allure.title("Contract-backed issue-secret rejects --lifetime below minimum")
def test_contract_access_box_rejects_short_lifetime(neofs_env: NeoFSEnv, default_wallet: NodeWallet):
    _require_contract_access_box(neofs_env)

    with allure.step("Run issue-secret with --lifetime below minimum"):
        result = _run_issue_secret(neofs_env, default_wallet, ["--lifetime", "1m"])
        combined = result.stdout + result.stderr
        assert result.returncode != 0, f"Expected short --lifetime to be rejected, but succeeded:\n{combined}"
        assert f"lifetime must be at least {_MIN_CONTRACT_LIFETIME}" in combined, (
            f"Expected minimum lifetime error, got:\n{combined}"
        )


@allure.title("Contract-backed access box with short --lifetime expires and is rejected")
def test_contract_access_box_lifetime_expiry(neofs_env: NeoFSEnv, default_wallet: NodeWallet):
    _require_contract_access_box(neofs_env)

    with allure.step(f"Issue contract-backed credentials with --lifetime {_MIN_CONTRACT_LIFETIME}"):
        access_key_id, secret_access_key = init_s3_credentials(
            default_wallet, neofs_env, lifetime=_MIN_CONTRACT_LIFETIME
        )

    client = configure_boto3_client(access_key_id, secret_access_key, f"https://{neofs_env.s3_gw.endpoint}")

    with allure.step("Verify credentials work before expiry and populate gateway cache"):
        s3_bucket.list_buckets_s3(client)

    with allure.step("Wait for access box expiry and verify S3 GW rejects requests with AccessDenied"):
        deadline = time.monotonic() + _EXPIRY_WAIT_TIMEOUT_SEC
        while time.monotonic() < deadline:
            try:
                client.list_buckets()
            except ClientError as err:
                response = err.response
                assert response["Error"]["Code"] == "AccessDenied", f"Expected AccessDenied, got {response}"
                assert response["ResponseMetadata"]["HTTPStatusCode"] == 403, f"Expected HTTP 403, got {response}"
                break
            time.sleep(_EXPIRY_POLL_INTERVAL_SEC)
        else:
            pytest.fail(f"Short-lived access box key was still accepted after {_EXPIRY_WAIT_TIMEOUT_SEC}s")

    with allure.step("Verify obtain-secret rejects the expired access box"):
        result = _obtain_secret(neofs_env, access_key_id)
        combined = result.stdout + result.stderr
        assert result.returncode != 0, f"Expected obtain-secret to fail after expiry, got:\n{combined}"
        assert "invalid access box" in combined.lower() or "expired" in combined.lower(), (
            f"Expected expiry/invalid access box error, got:\n{combined}"
        )
