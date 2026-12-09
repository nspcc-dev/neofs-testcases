import allure
import pytest
from s3 import s3_bucket
from s3.s3_base import TestNeofsS3Base
from s3.s3_nexus import (
    BLOB_STORE_NAME,
    MAVEN_REPOSITORY,
    RAW_REPOSITORY,
    NexusInstance,
    certificate_hostname,
    configure_blob_store,
    create_maven_repository,
    create_raw_repository,
    delete_raw_asset,
    docker_unavailable_on_darwin,
    get_raw_asset,
    list_blob_stores,
    maven_jar,
    maven_pom,
    put_raw_asset,
    raw_asset_status,
    start_nexus,
    stop_nexus,
    upload_maven_component,
    wait_for_maven_metadata,
)


def pytest_generate_tests(metafunc):
    if "s3_client" in metafunc.fixturenames:
        metafunc.parametrize("s3_client", ["boto3"], indirect=True)


@pytest.mark.xdist_group("nexus")
@pytest.mark.skipif(
    docker_unavailable_on_darwin(),
    reason="docker is not available on this macOS",
)
class TestS3Nexus(TestNeofsS3Base):
    @pytest.fixture(scope="class")
    def placement_policy(self) -> str:
        return "REP 1"

    @pytest.fixture(scope="class")
    def nexus(self, s3_client) -> dict:
        cert_path = self.neofs_env.s3_gw.tls_cert_path
        s3_hostname = certificate_hostname(cert_path)
        _, s3_port = self.neofs_env.s3_gw.endpoint.rsplit(":", 1)
        s3_endpoint = f"https://{s3_hostname}:{s3_port}"
        instance: NexusInstance | None = None
        try:
            instance = start_nexus(self.neofs_env, s3_hostname, cert_path)
            bucket = s3_bucket.create_bucket_s3(self.s3_client, bucket_configuration="rep-1")
            configure_blob_store(
                nexus=instance,
                blob_store_name=BLOB_STORE_NAME,
                s3_bucket_name=bucket,
                s3_endpoint=s3_endpoint,
                access_key=self.access_key_id,
                secret_key=self.secret_access_key,
            )
            create_raw_repository(instance, RAW_REPOSITORY, BLOB_STORE_NAME)
            yield {"instance": instance, "s3_endpoint": s3_endpoint, "bucket": bucket}
        finally:
            if instance is not None:
                stop_nexus(self.neofs_env, instance)

    @allure.title("Test S3: Nexus raw put, get and delete")
    def test_s3_nexus_raw_put_get_delete(self, nexus: dict):
        instance = nexus["instance"]
        first_path = "e2e/first.bin"
        second_path = "e2e/second.bin"
        first_payload = b"neofs-nexus-e2e-first"
        second_payload = b"neofs-nexus-e2e-second"

        put_raw_asset(instance, RAW_REPOSITORY, first_path, first_payload)
        put_raw_asset(instance, RAW_REPOSITORY, second_path, second_payload)
        _, first_body = get_raw_asset(instance, RAW_REPOSITORY, first_path)
        _, second_body = get_raw_asset(instance, RAW_REPOSITORY, second_path)
        assert first_body == first_payload
        assert second_body == second_payload

        delete_raw_asset(instance, RAW_REPOSITORY, first_path)
        assert raw_asset_status(instance, RAW_REPOSITORY, first_path) == 404
        _, remaining = get_raw_asset(instance, RAW_REPOSITORY, second_path)
        assert remaining == second_payload

    @allure.title("Test S3: Nexus overwrite")
    def test_s3_nexus_overwrite(self, nexus: dict):
        instance = nexus["instance"]
        path = "e2e/overwrite.bin"
        put_raw_asset(instance, RAW_REPOSITORY, path, b"first-revision")
        put_raw_asset(instance, RAW_REPOSITORY, path, b"second-revision")
        _, body = get_raw_asset(instance, RAW_REPOSITORY, path)
        assert body == b"second-revision"

    @allure.title("Test S3: Nexus complex object and range get")
    def test_s3_nexus_complex_object_and_range(self, nexus: dict):
        instance = nexus["instance"]
        size = self.neofs_env.get_object_size("complex_object_size")
        payload = bytes((index % 256) for index in range(size))
        path = "e2e/complex.bin"
        put_raw_asset(instance, RAW_REPOSITORY, path, payload)
        _, body = get_raw_asset(instance, RAW_REPOSITORY, path)
        assert body == payload

        range_end = 1023
        status, ranged = get_raw_asset(instance, RAW_REPOSITORY, path, range_header=f"bytes=0-{range_end}")
        assert status == 206
        assert ranged == payload[: range_end + 1]

    @allure.title("Test S3: Nexus maven metadata rewrite")
    def test_s3_nexus_maven_metadata(self, nexus: dict):
        instance = nexus["instance"]
        create_maven_repository(instance, MAVEN_REPOSITORY, BLOB_STORE_NAME)
        jar = maven_jar()
        for version in ("1.0.0", "1.0.1"):
            upload_maven_component(instance, MAVEN_REPOSITORY, version, maven_pom(version), jar)
        wait_for_maven_metadata(instance, MAVEN_REPOSITORY, ("1.0.0", "1.0.1"))

    @allure.title("Test S3: Nexus blob store rejects bad credentials")
    def test_s3_nexus_bad_credentials(self, nexus: dict):
        response = configure_blob_store(
            nexus=nexus["instance"],
            blob_store_name="s3-blob-store-bad-creds",
            s3_bucket_name=nexus["bucket"],
            s3_endpoint=nexus["s3_endpoint"],
            access_key=self.access_key_id,
            secret_key="invalid-secret-access-key",
            check=False,
        )
        assert response.status_code not in (201, 204), response.text
        names = {item.get("name") for item in list_blob_stores(nexus["instance"])}
        assert "s3-blob-store-bad-creds" not in names, names
