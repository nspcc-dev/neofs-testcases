import io
import json
import logging
import os
import shlex
import subprocess
import sys
import time
import zipfile
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

import allure
import requests
from cryptography import x509
from cryptography.x509.oid import NameOID
from helpers.common import get_assets_dir_path
from neofs_testlib.env.env import NeoFSEnv
from neofs_testlib.shell import CommandOptions

logger = logging.getLogger("NeoLogger")

NEXUS_DOCKER_IMAGE = "sonatype/nexus3:3.99.0"
ADMIN_USER = "admin"
BLOB_STORE_NAME = "s3-blob-store"
RAW_REPOSITORY = "raw-s3"
MAVEN_REPOSITORY = "maven-s3"
MAVEN_GROUP = "org.example"
MAVEN_ARTIFACT = "demo"


@dataclass
class NexusInstance:
    container_name: str
    volume_name: str
    port: int
    url: str
    logs_path: str
    admin_password: str = ""


def _new_nexus_instance() -> NexusInstance:
    worker_id = os.getenv("PYTEST_XDIST_WORKER", "master")
    suffix = f"{worker_id}-{os.getpid()}"
    port = int(NeoFSEnv.get_available_port())
    container_name = f"nexus-{suffix}"
    return NexusInstance(
        container_name=container_name,
        volume_name=f"nexus-data-{suffix}",
        port=port,
        url=f"http://localhost:{port}",
        logs_path=os.path.join(get_assets_dir_path(), f"{container_name}_logs.txt"),
    )


@lru_cache(maxsize=1)
def docker_unavailable_on_darwin() -> bool:
    """GitHub-hosted macOS runners have no Docker daemon."""
    if sys.platform != "darwin":
        return False
    try:
        info = subprocess.run(
            ["docker", "info", "--format", "{{.ServerVersion}}"],
            capture_output=True,
            text=True,
            timeout=20,
        )
    except (OSError, subprocess.TimeoutExpired):
        return True
    return info.returncode != 0


def certificate_hostname(cert_path: str) -> str:
    certificate = x509.load_pem_x509_certificate(Path(cert_path).read_bytes())
    common_names = certificate.subject.get_attributes_for_oid(NameOID.COMMON_NAME)
    assert common_names, f"S3 gateway certificate {cert_path} has no common name"
    return str(common_names[0].value)


def _nexus_network_args(s3_hostname: str, port: int) -> str:
    # macOS Docker does not share the host network namespace with the JVM.
    if sys.platform == "darwin":
        return f"--publish {port}:8081 --add-host {s3_hostname}:host-gateway"
    return (
        f"--network host --add-host {s3_hostname}:127.0.0.1 "
        f'-e INSTALL4J_ADD_VM_PARAMS="-Djava.util.prefs.userRoot=/nexus-data/javaprefs -Dapplication-port={port}"'
    )


def nexus_auth(admin_password: str):
    return (ADMIN_USER, admin_password)


def _trust_s3_gateway_certificate(neofs_env: NeoFSEnv, nexus: NexusInstance, cert_path: str):
    neofs_env.shell.exec(f"docker cp {cert_path} {nexus.container_name}:/tmp/s3gw.crt")
    neofs_env.shell.exec(
        f"docker exec -u root {nexus.container_name} keytool -importcert -noprompt "
        "-alias neofs-s3-gw -file /tmp/s3gw.crt -cacerts -storepass changeit"
    )
    neofs_env.shell.exec(f"docker restart {nexus.container_name}")


@allure.step("Start Nexus")
def start_nexus(neofs_env: NeoFSEnv, s3_hostname: str, cert_path: str) -> NexusInstance:
    nexus = _new_nexus_instance()
    neofs_env.shell.exec(f"docker rm -f {nexus.container_name}", options=CommandOptions(check=False))
    neofs_env.shell.exec(f"docker volume rm {nexus.volume_name}", options=CommandOptions(check=False))
    try:
        neofs_env.shell.exec(
            f"docker run -d {_nexus_network_args(s3_hostname, nexus.port)} --name {nexus.container_name} "
            f"-v {nexus.volume_name}:/nexus-data {NEXUS_DOCKER_IMAGE}"
        )
        _trust_s3_gateway_certificate(neofs_env, nexus, cert_path)
        time.sleep(60)
        nexus.admin_password = get_nexus_admin_password(neofs_env, nexus)
        assert ensure_nexus_running(nexus), "Nexus is not running"
        accept_eula(nexus)
        allow_s3_endpoint(nexus, s3_hostname)
        return nexus
    except BaseException:
        try:
            stop_nexus(neofs_env, nexus)
        except Exception as cleanup_exc:
            logger.warning(f"Failed to clean up Nexus {nexus.container_name} after startup error: {cleanup_exc}")
        raise


@allure.step("Stop Nexus")
def stop_nexus(neofs_env: NeoFSEnv, nexus: NexusInstance):
    logs_path = Path(nexus.logs_path)
    logs_path.parent.mkdir(parents=True, exist_ok=True)
    no_check = CommandOptions(check=False)
    logs_result = neofs_env.shell.exec(
        f"docker logs {nexus.container_name} > {shlex.quote(str(logs_path))} 2>&1",
        options=no_check,
    )
    neofs_env.shell.exec(f"docker stop {nexus.container_name}", options=no_check)
    neofs_env.shell.exec(f"docker rm -f {nexus.container_name}", options=no_check)
    neofs_env.shell.exec(f"docker volume rm {nexus.volume_name}", options=no_check)
    if logs_result.return_code == 0 and logs_path.is_file():
        allure.attach.file(str(logs_path), name="nexus logs", extension="txt")


def ensure_nexus_running(nexus: NexusInstance) -> bool:
    retries = 20
    for attempt in range(retries):
        try:
            response = requests.get(
                f"{nexus.url}/service/rest/v1/status",
                auth=nexus_auth(nexus.admin_password),
                timeout=10,
            )
            if response.status_code == 200:
                logger.info("Nexus is up and running.")
                return True
            logger.info(f"Status Code: {response.status_code}, Response: {response.text}")
        except requests.RequestException as exc:
            logger.info(f"Nexus status check error: {exc}")
        logger.info(f"Attempt {attempt + 1}/{retries} failed. Retrying...")
        time.sleep(10)
    logger.info("Nexus is not running after several attempts.")
    return False


def accept_eula(nexus: NexusInstance):
    # Nexus 3.99 Community Edition rejects repository uploads until the EULA is accepted.
    eula = requests.get(f"{nexus.url}/service/rest/v1/system/eula", auth=nexus_auth(nexus.admin_password))
    if eula.status_code != 200:
        raise AssertionError(f"Failed to read EULA. Status code: {eula.status_code}, Response: {eula.text}")
    body = eula.json()
    if body.get("accepted"):
        return
    body["accepted"] = True
    response = requests.post(
        f"{nexus.url}/service/rest/v1/system/eula",
        auth=nexus_auth(nexus.admin_password),
        headers={"Content-Type": "application/json"},
        data=json.dumps(body),
    )
    if response.status_code not in (200, 204):
        raise AssertionError(f"Failed to accept EULA. Status code: {response.status_code}, Response: {response.text}")


def allow_s3_endpoint(nexus: NexusInstance, hostname: str):
    # Nexus 3.99 blocks blob stores on loopback and private addresses unless the host is allowed.
    logger.info(f"Allowing {hostname} in Nexus SSRF protection...")
    response = requests.put(
        f"{nexus.url}/service/rest/v1/security/ssrf-protection",
        auth=nexus_auth(nexus.admin_password),
        headers={"Content-Type": "application/json"},
        data=json.dumps({"enabled": True, "allowedIPs": [], "allowedDomains": [hostname]}),
    )
    if response.status_code != 200:
        raise AssertionError(
            f"Failed to allow {hostname} in SSRF protection. Status code: {response.status_code}, Response: {response.text}"
        )


def _blob_store_body(
    blob_store_name: str,
    s3_bucket_name: str,
    s3_endpoint: str,
    access_key: str,
    secret_key: str,
) -> dict:
    return {
        "name": blob_store_name,
        "type": "S3",
        "bucketConfiguration": {
            "bucket": {"region": "DEFAULT", "name": s3_bucket_name, "prefix": "", "expiration": -1},
            "bucketSecurity": {
                "accessKeyId": access_key,
                "secretAccessKey": secret_key,
            },
            "advancedBucketConnection": {
                "endpoint": s3_endpoint,
                "signerType": "AWSS3V4SignerType",
                "forcePathStyle": True,
            },
        },
    }


@allure.step("Configure Nexus S3 blob store")
def configure_blob_store(
    nexus: NexusInstance,
    blob_store_name: str,
    s3_bucket_name: str,
    s3_endpoint: str,
    access_key: str,
    secret_key: str,
    check: bool = True,
) -> requests.Response:
    logger.info(f"Configuring S3 blob store {blob_store_name}...")
    response = requests.post(
        f"{nexus.url}/service/rest/v1/blobstores/s3",
        auth=nexus_auth(nexus.admin_password),
        headers={"Content-Type": "application/json"},
        data=json.dumps(_blob_store_body(blob_store_name, s3_bucket_name, s3_endpoint, access_key, secret_key)),
    )
    if check and response.status_code not in (201, 204):
        raise AssertionError(
            f"Failed to configure blob store. Status code: {response.status_code}, Response: {response.text}"
        )
    if check:
        logger.info("S3 blob store configured successfully.")
    return response


@allure.step("List Nexus blob stores")
def list_blob_stores(nexus: NexusInstance) -> list:
    response = requests.get(f"{nexus.url}/service/rest/v1/blobstores", auth=nexus_auth(nexus.admin_password))
    if response.status_code != 200:
        raise AssertionError(
            f"Failed to list blob stores. Status code: {response.status_code}, Response: {response.text}"
        )
    return response.json()


@allure.step("Create Nexus raw repository")
def create_raw_repository(nexus: NexusInstance, repository: str, blob_store_name: str):
    logger.info(f"Creating raw repository {repository} on blob store {blob_store_name}...")
    response = requests.post(
        f"{nexus.url}/service/rest/v1/repositories/raw/hosted",
        auth=nexus_auth(nexus.admin_password),
        headers={"Content-Type": "application/json"},
        data=json.dumps(
            {
                "name": repository,
                "online": True,
                "storage": {
                    "blobStoreName": blob_store_name,
                    "strictContentTypeValidation": False,
                    "writePolicy": "allow",
                },
            }
        ),
    )
    if response.status_code not in (201, 204):
        raise AssertionError(
            f"Failed to create raw repository. Status code: {response.status_code}, Response: {response.text}"
        )


@allure.step("Create Nexus maven repository")
def create_maven_repository(nexus: NexusInstance, repository: str, blob_store_name: str):
    logger.info(f"Creating maven repository {repository} on blob store {blob_store_name}...")
    response = requests.post(
        f"{nexus.url}/service/rest/v1/repositories/maven/hosted",
        auth=nexus_auth(nexus.admin_password),
        headers={"Content-Type": "application/json"},
        data=json.dumps(
            {
                "name": repository,
                "online": True,
                "storage": {
                    "blobStoreName": blob_store_name,
                    "strictContentTypeValidation": False,
                    "writePolicy": "allow",
                },
                "maven": {
                    "versionPolicy": "MIXED",
                    "layoutPolicy": "PERMISSIVE",
                    "contentDisposition": "ATTACHMENT",
                },
            }
        ),
    )
    if response.status_code not in (201, 204):
        raise AssertionError(
            f"Failed to create maven repository. Status code: {response.status_code}, Response: {response.text}"
        )


@allure.step("Upload Nexus asset")
def put_raw_asset(
    nexus: NexusInstance, repository: str, path: str, content: bytes, content_type: str = "application/octet-stream"
):
    response = requests.put(
        f"{nexus.url}/repository/{repository}/{path}",
        auth=nexus_auth(nexus.admin_password),
        headers={"Content-Type": content_type},
        data=content,
    )
    if response.status_code not in (200, 201):
        raise AssertionError(f"Failed to upload {path}. Status code: {response.status_code}, Response: {response.text}")


@allure.step("Download Nexus asset")
def get_raw_asset(
    nexus: NexusInstance,
    repository: str,
    path: str,
    range_header: str | None = None,
) -> tuple[int, bytes]:
    headers = {}
    if range_header:
        headers["Range"] = range_header
    response = requests.get(
        f"{nexus.url}/repository/{repository}/{path}",
        auth=nexus_auth(nexus.admin_password),
        headers=headers,
    )
    expected = 206 if range_header else 200
    if response.status_code != expected:
        raise AssertionError(
            f"Failed to download {path}. Status code: {response.status_code}, expected {expected}, Response: {response.text}"
        )
    return response.status_code, response.content


@allure.step("Delete Nexus asset")
def delete_raw_asset(nexus: NexusInstance, repository: str, path: str):
    response = requests.delete(
        f"{nexus.url}/repository/{repository}/{path}",
        auth=nexus_auth(nexus.admin_password),
    )
    if response.status_code not in (200, 204):
        raise AssertionError(f"Failed to delete {path}. Status code: {response.status_code}, Response: {response.text}")


def raw_asset_status(nexus: NexusInstance, repository: str, path: str) -> int:
    response = requests.get(
        f"{nexus.url}/repository/{repository}/{path}",
        auth=nexus_auth(nexus.admin_password),
    )
    return response.status_code


def maven_pom(version: str, group: str = MAVEN_GROUP, artifact: str = MAVEN_ARTIFACT) -> bytes:
    return (
        "<?xml version='1.0' encoding='UTF-8'?>"
        "<project>"
        "<modelVersion>4.0.0</modelVersion>"
        f"<groupId>{group}</groupId>"
        f"<artifactId>{artifact}</artifactId>"
        f"<version>{version}</version>"
        "</project>"
    ).encode()


def maven_jar() -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("META-INF/MANIFEST.MF", "Manifest-Version: 1.0\n")
    return buffer.getvalue()


@allure.step("Upload Maven component")
def upload_maven_component(
    nexus: NexusInstance,
    repository: str,
    version: str,
    pom: bytes,
    jar: bytes,
    group: str = MAVEN_GROUP,
    artifact: str = MAVEN_ARTIFACT,
):
    response = requests.post(
        f"{nexus.url}/service/rest/v1/components",
        params={"repository": repository},
        auth=nexus_auth(nexus.admin_password),
        files={
            "maven2.groupId": (None, group),
            "maven2.artifactId": (None, artifact),
            "maven2.version": (None, version),
            "maven2.generate-pom": (None, "false"),
            "maven2.asset1": (f"{artifact}-{version}.pom", pom, "application/xml"),
            "maven2.asset1.extension": (None, "pom"),
            "maven2.asset2": (f"{artifact}-{version}.jar", jar, "application/java-archive"),
            "maven2.asset2.extension": (None, "jar"),
        },
    )
    if response.status_code not in (200, 201, 204):
        raise AssertionError(
            f"Failed to upload maven {version}. Status code: {response.status_code}, Response: {response.text}"
        )


@allure.step("Wait for Maven metadata")
def wait_for_maven_metadata(
    nexus: NexusInstance,
    repository: str,
    versions: tuple[str, ...],
    group: str = MAVEN_GROUP,
    artifact: str = MAVEN_ARTIFACT,
) -> bytes:
    metadata_path = f"{group.replace('.', '/')}/{artifact}/maven-metadata.xml"
    metadata = b""
    for attempt in range(10):
        response = requests.get(
            f"{nexus.url}/repository/{repository}/{metadata_path}",
            auth=nexus_auth(nexus.admin_password),
        )
        if response.status_code == 200:
            metadata = response.content
            if all(f"<version>{version}</version>".encode() in metadata for version in versions):
                return metadata
        logger.info(f"Maven metadata attempt {attempt + 1}: {response.status_code} {response.text[:200]}")
        time.sleep(2)
    raise AssertionError(f"maven-metadata.xml does not list versions {versions}: {metadata!r}")


def get_nexus_admin_password(neofs_env: NeoFSEnv, nexus: NexusInstance) -> str:
    retries = 20
    last_output = ""
    for attempt in range(retries):
        result = neofs_env.shell.exec(
            f"docker exec {nexus.container_name} cat /nexus-data/admin.password",
            options=CommandOptions(check=False),
        )
        nexus_password = result.stdout.strip()
        if result.return_code == 0 and nexus_password:
            logger.info(f"{nexus_password=}")
            return nexus_password
        last_output = nexus_password
        inspect = neofs_env.shell.exec(
            f"docker inspect -f '{{{{.State.Running}}}}' {nexus.container_name}",
            options=CommandOptions(check=False),
        )
        if inspect.return_code != 0 or inspect.stdout.strip() != "true":
            raise AssertionError(
                f"Nexus container {nexus.container_name} is not running: {last_output or inspect.stdout.strip()}"
            )
        if attempt + 1 < retries:
            time.sleep(10)
    raise AssertionError(f"Can not retrieve nexus admin password from {nexus.container_name}: {last_output}")
