import json
import os
import re
import subprocess
import uuid
from time import sleep

import boto3
import pytest
import requests
from botocore.config import Config
from helpers.common import DEFAULT_OBJECT_OPERATION_TIMEOUT
from helpers.wallet_helpers import create_wallet
from neofs_testlib.env.env import NeoFSEnv, NodeWallet
from neofs_testlib.utils.wallet import get_last_public_key_from_wallet


def _authmate_uses_contract_access_box(authmate_path: str) -> bool:
    result = subprocess.run(
        [authmate_path, "issue-secret", "--help"],
        capture_output=True,
        text=True,
        timeout=30,
        check=True,
    )
    return "--rpc-endpoint" in (result.stdout + result.stderr)


@pytest.fixture
def neofs_env(request):
    if request.config.getoption("--load-env"):
        neofs_env = NeoFSEnv.load(request.config.getoption("--load-env"))
    else:
        neofs_env = NeoFSEnv.deploy()

    yield neofs_env

    if request.config.getoption("--persist-env"):
        neofs_env.persist()
    else:
        if not request.config.getoption("--load-env"):
            neofs_env.kill()


@pytest.fixture
def wallet() -> NodeWallet:
    return create_wallet()


@pytest.fixture
def s3_creds(neofs_env: NeoFSEnv, zero_fee, wallet: NodeWallet) -> tuple[str, str]:
    gate_public_key = get_last_public_key_from_wallet(neofs_env.s3_gw.wallet.path, neofs_env.s3_gw.wallet.password)
    uses_contract = _authmate_uses_contract_access_box(neofs_env.neofs_s3_authmate_path)

    cmd = [
        neofs_env.neofs_s3_authmate_path,
        "--debug",
        "--with-log",
        "--timeout",
        "1m",
        "issue-secret",
        "--wallet",
        wallet.path,
        f"--gate-public-key={gate_public_key}",
    ]
    if uses_contract:
        neofs_env.neofs_adm().fschain.refill_gas(
            rpc_endpoint=f"http://{neofs_env.fschain_rpc}",
            alphabet_wallets=neofs_env.alphabet_wallets_dir,
            storage_wallet=wallet.path,
            gas="200.0",
            wallet_address=wallet.address,
        )
        cmd.extend(["--rpc-endpoint", f"http://{neofs_env.fschain_rpc}"])
    else:
        cmd.extend(
            [
                "--peer",
                neofs_env.storage_nodes[0].endpoint,
                "--container-friendly-name",
                str(uuid.uuid4()),
                "--container-placement-policy",
                "REP 1",
                "--container-policy",
                "container_policy.json",
            ]
        )

    env = {**os.environ, "AUTHMATE_WALLET_PASSPHRASE": wallet.password}
    result = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=120)
    assert result.returncode == 0, f"issue-secret failed:\nstdout:\n{result.stdout}\nstderr:\n{result.stderr}"

    # output contains some debug info and then several JSON structures, so we find each
    # JSON structure by curly brackets and take the one containing secret_access_key
    for json_block in re.findall(r"\{.*?\}", result.stdout, re.DOTALL):
        try:
            parsed_json_block = json.loads(json_block)
        except json.JSONDecodeError:
            continue
        if isinstance(parsed_json_block, dict) and "secret_access_key" in parsed_json_block:
            if uses_contract:
                assert "container_id" not in parsed_json_block
            else:
                cid = parsed_json_block["container_id"]
                cli = neofs_env.neofs_cli(neofs_env.generate_cli_config(wallet))
                containers_list = cli.container.list(rpc_endpoint=neofs_env.sn_rpc, wallet=wallet.path).stdout.split()
                assert cid in containers_list, f"Expected cid {cid} in {containers_list}"
            return (
                parsed_json_block["access_key_id"],
                parsed_json_block["secret_access_key"],
            )
    raise AssertionError(f"Can't get s3 creds from output:\n{result.stdout}")


@pytest.fixture
def zero_fee(neofs_env: NeoFSEnv):
    neofs_env.neofs_adm().fschain.set_config(
        rpc_endpoint=f"http://{neofs_env.fschain_rpc}",
        alphabet_wallets=neofs_env.alphabet_wallets_dir,
        post_data="ContainerFee=0 ContainerAliasFee=0",
    )


def test_s3_gw_put_get(neofs_env: NeoFSEnv, s3_creds):
    access_key_id, secret_access_key = s3_creds

    session = boto3.Session()
    config = Config(
        retries={
            "max_attempts": 1,
            "mode": "standard",
        }
    )

    s3_client = session.client(
        service_name="s3",
        aws_access_key_id=access_key_id,
        aws_secret_access_key=secret_access_key,
        config=config,
        endpoint_url=f"https://{neofs_env.s3_gw.endpoint}",
        verify=False,
    )

    bucket_name = str(uuid.uuid4())
    params = {"Bucket": bucket_name, "CreateBucketConfiguration": {"LocationConstraint": "rep-1"}}
    s3_client.create_bucket(**params)
    sleep(5)

    filename = neofs_env._generate_temp_file(neofs_env._env_dir)

    with open(filename, "w") as file:
        file.write("123456789")

    with open(filename, "rb") as file:
        file_content = file.read()

    filekey = os.path.basename(filename)
    s3_client.put_object(**{"Body": file_content, "Bucket": bucket_name, "Key": filekey})
    s3_client.get_object(**{"Bucket": bucket_name, "Key": filekey})


@pytest.mark.parametrize("gw_type", ["HTTP", "REST"])
def test_gateways_put_get(neofs_env: NeoFSEnv, wallet: NodeWallet, zero_fee, gw_type):
    cli = neofs_env.neofs_cli(neofs_env.generate_cli_config(wallet))

    result = cli.container.create(
        rpc_endpoint=neofs_env.sn_rpc,
        wallet=wallet.path,
        policy="REP 1 IN X CBF 1 SELECT 1 FROM * AS X",
        basic_acl="0FBFBFFF",
    )

    lines = result.stdout.split("\n")
    for line in lines:
        if line.startswith("container ID:"):
            cid = line.split(": ")[1]

    result = cli.container.list(rpc_endpoint=neofs_env.sn_rpc, wallet=wallet.path)
    containers = result.stdout.split()
    assert cid in containers

    filename = neofs_env._generate_temp_file(neofs_env._env_dir)

    with open(filename, "w") as file:
        file.write("123456789")

    if gw_type == "HTTP":
        request = f"http://{neofs_env.http_gw.endpoint}/upload/{cid}"
    else:
        request = f"http://{neofs_env.rest_gw.endpoint}/v1/upload/{cid}"
    files = {"upload_file": open(filename, "rb")}
    body = {"filename": filename}
    resp = requests.post(request, files=files, data=body, timeout=DEFAULT_OBJECT_OPERATION_TIMEOUT)

    if not resp.ok:
        raise Exception(
            f"""Failed to get object via {gw_type} gate:
                request: {resp.request.path_url},
                response: {resp.text},
                status code: {resp.status_code} {resp.reason}"""
        )

    oid = resp.json().get("object_id")

    download_attribute = "?download=true"
    if gw_type == "HTTP":
        request = f"http://{neofs_env.http_gw.endpoint}/get/{cid}/{oid}{download_attribute}"
    else:
        request = f"http://{neofs_env.rest_gw.endpoint}/v1/get/{cid}/{oid}{download_attribute}"

    resp = requests.get(request, stream=True, timeout=DEFAULT_OBJECT_OPERATION_TIMEOUT)

    if not resp.ok:
        raise Exception(
            f"""Failed to get object via {gw_type} gate:
                request: {resp.request.path_url},
                response: {resp.text},
                status code: {resp.status_code} {resp.reason}"""
        )


def test_node_metabase_resync(neofs_env: NeoFSEnv, wallet: NodeWallet, zero_fee):
    for node in neofs_env.storage_nodes:
        node.set_metabase_resync(True)
        node.set_metabase_resync(False)
    test_gateways_put_get(neofs_env, wallet, zero_fee, "HTTP")


@pytest.mark.parametrize("data_type", ["meta", "all"])
def test_node_delete_metadata_and_data(neofs_env: NeoFSEnv, wallet: NodeWallet, zero_fee, data_type: str):
    for node in neofs_env.storage_nodes:
        if data_type == "meta":
            node.set_metabase_resync(True)
            node.delete_metadata()
        else:
            node.delete_data()
        node.start(fresh=False)
    test_gateways_put_get(neofs_env, wallet, zero_fee, "HTTP")
