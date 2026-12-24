import datetime
import os
import uuid
from functools import lru_cache

import yaml

CONTAINER_WAIT_INTERVAL = "1m"

SIMPLE_OBJECT_SIZE = os.getenv("SIMPLE_OBJECT_SIZE", "1000")
COMPLEX_OBJECT_CHUNKS_COUNT = os.getenv("COMPLEX_OBJECT_CHUNKS_COUNT", "3")
COMPLEX_OBJECT_TAIL_SIZE = os.getenv("COMPLEX_OBJECT_TAIL_SIZE", "1000")

MAINNET_BLOCK_TIME = os.getenv("MAINNET_BLOCK_TIME", "1s")
MAINNET_TIMEOUT = os.getenv("MAINNET_TIMEOUT", "1min")
FSCHAIN_BLOCK_TIME = os.getenv("FSCHAIN_BLOCK_TIME", "1s")
NEOFS_CONTRACT_CACHE_TIMEOUT = os.getenv("NEOFS_CONTRACT_CACHE_TIMEOUT", "30s")
METABASE_RESYNC_TIMEOUT = os.getenv("METABASE_RESYNC_TIMEOUT", "10s")

# Time interval that allows a GC pass on storage node (this includes GC sleep interval
# of 1min plus 15 seconds for GC pass itself)
STORAGE_GC_TIME = os.getenv("STORAGE_GC_TIME", "15s")

GAS_HASH = os.getenv("GAS_HASH", "0xd2a4cff31913016155e38e474a2c06d08be276cf")

NEOFS_CONTRACT = os.getenv("NEOFS_IR_CONTRACTS_NEOFS")

TEST_RUN_DIR = f"test-run-{datetime.datetime.now(datetime.UTC).strftime('%Y-%m-%d-%H-%M-%S-%f')}"
TEST_FILES_DIR = os.getenv("TEST_FILES_DIR", "TestFilesDir")
TEST_OBJECTS_DIR = os.getenv("TEST_OBJECTS_DIR", "TestObjectsDir")
DEVENV_PATH = os.getenv("DEVENV_PATH", os.path.join("..", "neofs-dev-env"))
DOCKER_COMPOSE_STORAGE_CONFIG_FILE = os.getenv(
    "DOCKER_COMPOSE_STORAGE_CONFIG_FILE",
    os.path.join(DEVENV_PATH, "services", "storage", "docker-compose.yml"),
)
DOCKER_COMPOSE_ENV_FILE = os.getenv(
    "DOCKER_COMPOSE_ENV_FILE", os.path.join(DEVENV_PATH, "services", "storage", ".int_test.env")
)

# Password of wallet owned by user on behalf of whom we are running tests
WALLET_PASS = os.getenv("WALLET_PASS", "")


# Paths to CLI executables on machine that runs tests
NEOGO_EXECUTABLE = os.getenv("NEOGO_EXECUTABLE", "./neo-go")
NEOFS_CLI_EXEC = os.getenv("NEOFS_CLI_EXEC", "./neofs-cli")
NEOFS_AUTHMATE_EXEC = os.getenv("NEOFS_AUTHMATE_EXEC", "./neofs-s3-authmate")
NEOFS_ADM_EXEC = os.getenv("NEOFS_ADM_EXEC", "./neofs-adm")

NEOFS_ADM_CONFIG_PATH = os.getenv("NEOFS_ADM_CONFIG_PATH", os.path.join(DEVENV_PATH, "neofs-adm.yml"))

FREE_STORAGE = os.getenv("FREE_STORAGE", "false").lower() == "true"
BIN_VERSIONS_FILE = os.getenv("BIN_VERSIONS_FILE")

HOSTING_CONFIG_FILE = os.getenv("HOSTING_CONFIG_FILE", ".devenv.hosting.yaml")
STORAGE_NODE_SERVICE_NAME_REGEX = r"s\d\d"
FS_CHAIN_SERVICE_NAME_REGEX = r"fs-chain\d\d"
HTTP_GATE_SERVICE_NAME_REGEX = r"http-gate\d\d"
S3_GATE_SERVICE_NAME_REGEX = r"s3-gate\d\d"

ENDPOINT_INTERNAL0 = "endpoint_internal0"

ALLOCATED_PORTS_LOCK_FILE = "/tmp/allocated_ports.lock"
ALLOCATED_PORTS_FILE = "/tmp/allocated_ports.txt"
BINARY_DOWNLOADS_LOCK_FILE = "/tmp/binary_downloads.lock"

DEFAULT_OBJECT_OPERATION_TIMEOUT = 600
DEFAULT_REST_OPERATION_TIMEOUT = 10
DEFAULT_TOMBSTONE_LIFETIME = 604800  # 1 week in seconds

SN_VALIDATOR_DEFAULT_PORT = 8181

# Generate wallet configs
# TODO: we should move all info about wallet configs to fixtures
WALLET_CONFIG = os.path.join(os.getcwd(), "wallet_config.yml")
with open(WALLET_CONFIG, "w") as file:
    yaml.dump({"password": WALLET_PASS}, file)


@lru_cache(maxsize=1)
def get_assets_dir_path() -> str:
    worker_id = os.getenv("PYTEST_XDIST_WORKER", "master")
    assets_base_dir = os.getenv("TEST_ASSETS_DIR", "").strip()
    base_dir = os.path.abspath(os.path.expanduser(assets_base_dir)) if assets_base_dir else os.getcwd()
    return os.path.join(base_dir, f"{TEST_RUN_DIR}-{worker_id}-{os.getpid()}")


def is_case_sensitive_dir(dir_path: str) -> bool:
    token = uuid.uuid4().hex
    probe_lower = os.path.join(dir_path, f".case-check-a-{token}")
    probe_upper = os.path.join(dir_path, f".case-check-A-{token}")
    with open(probe_lower, "x"):
        pass
    try:
        return not os.path.exists(probe_upper)
    finally:
        os.remove(probe_lower)
