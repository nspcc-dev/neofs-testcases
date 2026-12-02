import io
import json
import logging
import subprocess
import sys
import time
import zipfile
from functools import lru_cache
from pathlib import Path

import allure
import requests
from cryptography import x509
from cryptography.x509.oid import NameOID
from neofs_testlib.env.env import NeoFSEnv
from neofs_testlib.shell import CommandOptions

logger = logging.getLogger("NeoLogger")

NEXUS_DOCKER_IMAGE = "sonatype/nexus3:3.99.0"
NEXUS_URL = "http://localhost:8081"
NEXUS_DOCKER_CONTAINER_NAME = "nexus"
NEXUS_DOCKER_VOLUME_NAME = "nexus-data"
ADMIN_USER = "admin"
BLOB_STORE_NAME = "s3-blob-store"
RAW_REPOSITORY = "raw-s3"
MAVEN_REPOSITORY = "maven-s3"
MAVEN_GROUP = "org.example"
MAVEN_ARTIFACT = "demo"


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


def _nexus_network_args(s3_hostname: str) -> str:
    # macOS Docker does not share the host network namespace with the JVM.
    if sys.platform == "darwin":
        return f"--publish 8081:8081 --add-host {s3_hostname}:host-gateway"
    return f"--network host --add-host {s3_hostname}:127.0.0.1"


def nexus_auth(admin_password: str):
    return (ADMIN_USER, admin_password)


def _trust_s3_gateway_certificate(neofs_env: NeoFSEnv, cert_path: str):
    neofs_env.shell.exec(f"docker cp {cert_path} {NEXUS_DOCKER_CONTAINER_NAME}:/tmp/s3gw.crt")
    neofs_env.shell.exec(
        f"docker exec -u root {NEXUS_DOCKER_CONTAINER_NAME} keytool -importcert -noprompt "
        "-alias neofs-s3-gw -file /tmp/s3gw.crt -cacerts -storepass changeit"
    )
    neofs_env.shell.exec(f"docker restart {NEXUS_DOCKER_CONTAINER_NAME}")


@allure.step("Start Nexus")
def start_nexus(neofs_env: NeoFSEnv, s3_hostname: str, cert_path: str) -> str:
    neofs_env.shell.exec(f"docker rm -f {NEXUS_DOCKER_CONTAINER_NAME}", options=CommandOptions(check=False))
    neofs_env.shell.exec(f"docker volume rm {NEXUS_DOCKER_VOLUME_NAME}", options=CommandOptions(check=False))
    neofs_env.shell.exec(
        f"docker run -d {_nexus_network_args(s3_hostname)} --name {NEXUS_DOCKER_CONTAINER_NAME} "
        f"-v {NEXUS_DOCKER_VOLUME_NAME}:/{NEXUS_DOCKER_VOLUME_NAME} {NEXUS_DOCKER_IMAGE}"
    )
    _trust_s3_gateway_certificate(neofs_env, cert_path)
    time.sleep(60)
    admin_password = get_nexus_admin_password(neofs_env)
    assert ensure_nexus_running(admin_password), "Nexus is not running"
    accept_eula(admin_password)
    allow_s3_endpoint(admin_password, s3_hostname)
    return admin_password


@allure.step("Stop Nexus")
def stop_nexus(neofs_env: NeoFSEnv):
    nexus_logs_file = "nexus_logs.txt"
    neofs_env.shell.exec(f"docker logs {NEXUS_DOCKER_CONTAINER_NAME} > {nexus_logs_file} 2>&1")
    neofs_env.shell.exec(f"docker stop {NEXUS_DOCKER_CONTAINER_NAME}")
    neofs_env.shell.exec(f"docker rm {NEXUS_DOCKER_CONTAINER_NAME}")
    neofs_env.shell.exec(f"docker volume rm {NEXUS_DOCKER_VOLUME_NAME}")
    allure.attach.file(nexus_logs_file, name="nexus logs", extension="txt")


def ensure_nexus_running(admin_password: str):
    retries = 20
    for attempt in range(retries):
        try:
            response = requests.get(f"{NEXUS_URL}/service/rest/v1/status", auth=nexus_auth(admin_password))
            if response.status_code == 200:
                logger.info("Nexus is up and running.")
                return True
            logger.info(f"Status Code: {response.status_code}, Response: {response.text}")
        except requests.ConnectionError:
            pass
        logger.info(f"Attempt {attempt + 1}/{retries} failed. Retrying...")
        time.sleep(10)
    logger.info("Nexus is not running after several attempts.")
    return False


def accept_eula(admin_password: str):
    # Nexus 3.99 Community Edition rejects repository uploads until the EULA is accepted.
    eula = requests.get(f"{NEXUS_URL}/service/rest/v1/system/eula", auth=nexus_auth(admin_password))
    if eula.status_code != 200:
        raise AssertionError(f"Failed to read EULA. Status code: {eula.status_code}, Response: {eula.text}")
    body = eula.json()
    if body.get("accepted"):
        return
    body["accepted"] = True
    response = requests.post(
        f"{NEXUS_URL}/service/rest/v1/system/eula",
        auth=nexus_auth(admin_password),
        headers={"Content-Type": "application/json"},
        data=json.dumps(body),
    )
    if response.status_code not in (200, 204):
        raise AssertionError(f"Failed to accept EULA. Status code: {response.status_code}, Response: {response.text}")


def allow_s3_endpoint(admin_password: str, hostname: str):
    # Nexus 3.99 blocks blob stores on loopback and private addresses unless the host is allowed.
    logger.info(f"Allowing {hostname} in Nexus SSRF protection...")
    response = requests.put(
        f"{NEXUS_URL}/service/rest/v1/security/ssrf-protection",
        auth=nexus_auth(admin_password),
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
    admin_password: str,
    blob_store_name: str,
    s3_bucket_name: str,
    s3_endpoint: str,
    access_key: str,
    secret_key: str,
    check: bool = True,
) -> requests.Response:
    logger.info(f"Configuring S3 blob store {blob_store_name}...")
    response = requests.post(
        f"{NEXUS_URL}/service/rest/v1/blobstores/s3",
        auth=nexus_auth(admin_password),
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
def list_blob_stores(admin_password: str) -> list:
    response = requests.get(f"{NEXUS_URL}/service/rest/v1/blobstores", auth=nexus_auth(admin_password))
    if response.status_code != 200:
        raise AssertionError(
            f"Failed to list blob stores. Status code: {response.status_code}, Response: {response.text}"
        )
    return response.json()


@allure.step("Create Nexus raw repository")
def create_raw_repository(admin_password: str, repository: str, blob_store_name: str):
    logger.info(f"Creating raw repository {repository} on blob store {blob_store_name}...")
    response = requests.post(
        f"{NEXUS_URL}/service/rest/v1/repositories/raw/hosted",
        auth=nexus_auth(admin_password),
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
def create_maven_repository(admin_password: str, repository: str, blob_store_name: str):
    logger.info(f"Creating maven repository {repository} on blob store {blob_store_name}...")
    response = requests.post(
        f"{NEXUS_URL}/service/rest/v1/repositories/maven/hosted",
        auth=nexus_auth(admin_password),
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
    admin_password: str, repository: str, path: str, content: bytes, content_type: str = "application/octet-stream"
):
    response = requests.put(
        f"{NEXUS_URL}/repository/{repository}/{path}",
        auth=nexus_auth(admin_password),
        headers={"Content-Type": content_type},
        data=content,
    )
    if response.status_code not in (200, 201):
        raise AssertionError(f"Failed to upload {path}. Status code: {response.status_code}, Response: {response.text}")


@allure.step("Download Nexus asset")
def get_raw_asset(
    admin_password: str,
    repository: str,
    path: str,
    range_header: str | None = None,
) -> tuple[int, bytes]:
    headers = {}
    if range_header:
        headers["Range"] = range_header
    response = requests.get(
        f"{NEXUS_URL}/repository/{repository}/{path}",
        auth=nexus_auth(admin_password),
        headers=headers,
    )
    expected = 206 if range_header else 200
    if response.status_code != expected:
        raise AssertionError(
            f"Failed to download {path}. Status code: {response.status_code}, expected {expected}, Response: {response.text}"
        )
    return response.status_code, response.content


@allure.step("Delete Nexus asset")
def delete_raw_asset(admin_password: str, repository: str, path: str):
    response = requests.delete(
        f"{NEXUS_URL}/repository/{repository}/{path}",
        auth=nexus_auth(admin_password),
    )
    if response.status_code not in (200, 204):
        raise AssertionError(f"Failed to delete {path}. Status code: {response.status_code}, Response: {response.text}")


def raw_asset_status(admin_password: str, repository: str, path: str) -> int:
    response = requests.get(
        f"{NEXUS_URL}/repository/{repository}/{path}",
        auth=nexus_auth(admin_password),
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
    admin_password: str,
    repository: str,
    version: str,
    pom: bytes,
    jar: bytes,
    group: str = MAVEN_GROUP,
    artifact: str = MAVEN_ARTIFACT,
):
    response = requests.post(
        f"{NEXUS_URL}/service/rest/v1/components",
        params={"repository": repository},
        auth=nexus_auth(admin_password),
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
    admin_password: str,
    repository: str,
    versions: tuple[str, ...],
    group: str = MAVEN_GROUP,
    artifact: str = MAVEN_ARTIFACT,
) -> bytes:
    metadata_path = f"{group.replace('.', '/')}/{artifact}/maven-metadata.xml"
    metadata = b""
    for attempt in range(10):
        response = requests.get(
            f"{NEXUS_URL}/repository/{repository}/{metadata_path}",
            auth=nexus_auth(admin_password),
        )
        if response.status_code == 200:
            metadata = response.content
            if all(f"<version>{version}</version>".encode() in metadata for version in versions):
                return metadata
        logger.info(f"Maven metadata attempt {attempt + 1}: {response.status_code} {response.text[:200]}")
        time.sleep(2)
    raise AssertionError(f"maven-metadata.xml does not list versions {versions}: {metadata!r}")


def get_nexus_admin_password(neofs_env: NeoFSEnv) -> str:
    nexus_password = ""
    retries = 20
    while retries > 0:
        nexus_password_raw = neofs_env.shell.exec(
            f"docker exec {NEXUS_DOCKER_CONTAINER_NAME} cat /nexus-data/admin.password",
            options=CommandOptions(check=False),
        ).stdout.strip()
        if "No such file or directory" not in nexus_password_raw and nexus_password_raw != "":
            nexus_password = nexus_password_raw
            break
        retries -= 1
        time.sleep(10)
    logger.info(f"{nexus_password=}")
    assert nexus_password, "Can not retrieve nexus admin password"
    return nexus_password
