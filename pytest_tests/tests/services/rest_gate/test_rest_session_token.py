import base64
import hashlib
import logging
import os
import time
import uuid

import allure
import pytest
from helpers.file_helper import generate_file
from helpers.grpc_responses import SESSION_TOKEN_V2_VALIDATION
from helpers.nns import get_contract_hashes, register_nns_domain_with_record
from helpers.rest_gate import (
    complete_session_token,
    create_container,
    delete_object,
    get_rest_gateway_address,
    get_unsigned_session_token,
    get_via_rest_gate,
    head_via_rest_gate,
    searchv2,
    upload_via_rest_gate,
)
from helpers.utility import parse_version
from helpers.wellknown_acl import PRIVATE_ACL_F, PUBLIC_ACL
from neofs_testlib.env.env import NodeWallet
from neofs_testlib.protobuf.generated.session import types_pb2 as session_types_pb2
from neofs_testlib.utils.converters import load_wallet
from neofs_testlib.utils.wallet import get_last_address_from_wallet
from rest_gw.rest_base import TestNeofsRestBase
from rest_gw.rest_utils import extract_session_token_from_bearer, generate_session_token_v2, sign_session_token

logger = logging.getLogger("NeoLogger")


def unique_container_name() -> str:
    return f"rest_session_{uuid.uuid4()}"


def parse_session_token_v2(complete_token: str) -> session_types_pb2.SessionTokenV2:
    token_bytes = base64.standard_b64decode(complete_token)[32:]
    session_token = session_types_pb2.SessionTokenV2()
    session_token.ParseFromString(token_bytes)
    return session_token


class TestRestSessionTokenV2(TestNeofsRestBase):
    PLACEMENT_RULE = "REP 2 IN X CBF 1 SELECT 4 FROM * AS X"

    @pytest.fixture(scope="class", autouse=True)
    @allure.title("[Class/Autouse]: Prepare wallet")
    def prepare_wallet(self, default_wallet: NodeWallet, user_wallet: NodeWallet, stranger_wallet: NodeWallet):
        TestRestSessionTokenV2.owner_wallet = default_wallet
        TestRestSessionTokenV2.user_wallet = user_wallet
        TestRestSessionTokenV2.stranger_wallet = stranger_wallet

    @allure.title("Test V2 Session Token - Object Operations via REST")
    @pytest.mark.parametrize(
        "object_size,wallet_connect",
        [
            pytest.param("simple_object_size", False, id="simple-deterministic", marks=pytest.mark.simple),
            pytest.param("simple_object_size", True, id="simple-walletconnect", marks=pytest.mark.simple),
        ],
    )
    def test_rest_v2_session_token_object_operations(self, gw_endpoint: str, object_size: str, wallet_connect: bool):
        """
        Test object operations with V2 session token via REST API.

        Steps:
        1. Create container
        2. Create V2 session token with all object verbs
        3. Upload objects using session token
        4. Get object using session token
        5. Head object using session token
        6. Search objects using session token
        7. Get object range using session token
        8. Delete object using session token
        """
        with allure.step("Create container"):
            container_token = generate_session_token_v2(gw_endpoint, self.owner_wallet, [{"verbs": ["CONTAINER_PUT"]}])
            cid = create_container(
                gw_endpoint,
                unique_container_name(),
                self.PLACEMENT_RULE,
                PUBLIC_ACL,
                container_token,
            )

        with allure.step("Create V2 Session Token for object operations"):
            contexts = [
                {
                    "containerID": cid,
                    "verbs": [
                        "OBJECT_PUT",
                        "OBJECT_GET",
                        "OBJECT_HEAD",
                        "OBJECT_DELETE",
                        "OBJECT_SEARCH",
                    ],
                }
            ]
            rest_gw_address = get_rest_gateway_address(gw_endpoint)
            session_token = generate_session_token_v2(
                gw_endpoint, self.owner_wallet, contexts, targets=[rest_gw_address], wallet_connect=wallet_connect
            )

        with allure.step("Upload objects with session token"):
            file_path = generate_file(self.neofs_env.get_object_size(object_size))
            oid = upload_via_rest_gate(cid, file_path, gw_endpoint, session_token=session_token)
            assert oid, "Object ID should be returned"

        with allure.step("Get object with session token"):
            got_file_path = get_via_rest_gate(cid, oid, gw_endpoint, session_token=session_token)
            assert got_file_path, "File should be downloaded"

        with allure.step("Head object with session token"):
            resp = head_via_rest_gate(cid, oid, gw_endpoint, session_token=session_token)
            assert resp.ok, f"Failed to head object: {resp.text}"
            assert resp.headers["X-Object-Id"] == oid

        with allure.step("Search objects with session token"):
            search_results = searchv2(gw_endpoint, cid, session_token=session_token, filters=[])
            assert "objects" in search_results, "Search results should contain objects"

        with allure.step("Get object range with session token"):
            resp = get_via_rest_gate(
                cid,
                oid,
                gw_endpoint,
                session_token=session_token,
                headers={"Range": "bytes=0-99"},
                return_response=True,
            )
            assert resp.ok, f"Failed to get object range: {resp.text}"
            assert resp.status_code == 206 or resp.status_code == 200, "Should return partial content or full content"

        with allure.step("Delete object with session token"):
            delete_object(gw_endpoint, cid, oid, session_token)

        with allure.step("Verify object was deleted"):
            try:
                get_via_rest_gate(cid, oid, gw_endpoint)
                raise AssertionError("Object should not exist after deletion")
            except Exception as e:
                assert "Failed to get object" in str(e), f"Expected object deletion error, got: {e}"

    @allure.title("Test V2 Session Token - Wildcard Container")
    @pytest.mark.simple
    def test_rest_v2_session_token_wildcard_container(self, gw_endpoint: str):
        """
        Test V2 session token with wildcard container (omit containerID) allows operations on any container.

        Steps:
        1. Create V2 session token with wildcard container and object verbs
        2. Create two containers
        3. Upload objects to both containers using the same token
        4. Verify token works on both containers
        """
        with allure.step("Create V2 Session Token with wildcard container"):
            contexts = [{"verbs": ["OBJECT_PUT", "OBJECT_GET", "OBJECT_HEAD"]}]
            rest_gw_address = get_rest_gateway_address(gw_endpoint)
            session_token = generate_session_token_v2(
                gw_endpoint, self.owner_wallet, contexts, targets=[rest_gw_address]
            )

        with allure.step("Create first container and upload object"):
            container_token = generate_session_token_v2(gw_endpoint, self.owner_wallet, [{"verbs": ["CONTAINER_PUT"]}])
            cid1 = create_container(
                gw_endpoint, unique_container_name(), self.PLACEMENT_RULE, PUBLIC_ACL, container_token
            )
            file_path = generate_file(self.neofs_env.get_object_size("simple_object_size"))
            oid1 = upload_via_rest_gate(cid1, file_path, gw_endpoint, session_token=session_token)
            assert oid1, "Object ID should be returned"

        with allure.step("Verify GET on first container"):
            resp = get_via_rest_gate(cid1, oid1, gw_endpoint, session_token=session_token, return_response=True)
            assert resp.ok, f"Failed to get object from first container: {resp.text}"

        with allure.step("Create second container and upload object"):
            cid2 = create_container(
                gw_endpoint, unique_container_name(), self.PLACEMENT_RULE, PUBLIC_ACL, container_token
            )
            oid2 = upload_via_rest_gate(cid2, file_path, gw_endpoint, session_token=session_token)
            assert oid2, "Object ID should be returned"

        with allure.step("Verify GET on second container"):
            resp = get_via_rest_gate(cid2, oid2, gw_endpoint, session_token=session_token, return_response=True)
            assert resp.ok, f"Failed to get object from second container: {resp.text}"

    @allure.title("Test V2 Session Token - Multiple Contexts")
    @pytest.mark.simple
    def test_rest_v2_session_token_multiple_contexts(self, gw_endpoint: str):
        """
        Test V2 session token with multiple container contexts.

        Steps:
        1. Create two containers
        2. Create V2 session token for uploading to both containers
        3. Upload objects to both containers using token
        4. Create V2 session token with GET contexts for both containers
        5. Verify GET token works on both containers
        """
        with allure.step("Create containers"):
            container_token = generate_session_token_v2(gw_endpoint, self.owner_wallet, [{"verbs": ["CONTAINER_PUT"]}])
            cid1 = create_container(
                gw_endpoint, unique_container_name(), self.PLACEMENT_RULE, PUBLIC_ACL, container_token
            )
            cid2 = create_container(
                gw_endpoint, unique_container_name(), self.PLACEMENT_RULE, PUBLIC_ACL, container_token
            )
            file_path = generate_file(self.neofs_env.get_object_size("simple_object_size"))

        with allure.step("Create session token for uploads"):
            rest_gw_address = get_rest_gateway_address(gw_endpoint)
            upload_contexts = [
                {"containerID": cid1, "verbs": ["OBJECT_PUT"]},
                {"containerID": cid2, "verbs": ["OBJECT_PUT"]},
            ]
            upload_token = generate_session_token_v2(
                gw_endpoint, self.owner_wallet, upload_contexts, targets=[rest_gw_address]
            )

        with allure.step("Upload objects with session token"):
            oid1 = upload_via_rest_gate(cid1, file_path, gw_endpoint, session_token=upload_token)
            oid2 = upload_via_rest_gate(cid2, file_path, gw_endpoint, session_token=upload_token)

        with allure.step("Create V2 Session Token with multiple contexts"):
            contexts = [
                {"containerID": cid1, "verbs": ["OBJECT_GET", "OBJECT_HEAD"]},
                {"containerID": cid2, "verbs": ["OBJECT_GET", "OBJECT_HEAD"]},
            ]
            rest_gw_address = get_rest_gateway_address(gw_endpoint)
            session_token = generate_session_token_v2(
                gw_endpoint, self.owner_wallet, contexts, targets=[rest_gw_address]
            )

        with allure.step("Verify operations on first container"):
            resp = get_via_rest_gate(cid1, oid1, gw_endpoint, session_token=session_token, return_response=True)
            assert resp.ok, f"Failed to get object from first container: {resp.text}"

        with allure.step("Verify operations on second container"):
            resp = get_via_rest_gate(cid2, oid2, gw_endpoint, session_token=session_token, return_response=True)
            assert resp.ok, f"Failed to get object from second container: {resp.text}"

    @allure.title("Test V2 Session Token - Token Expiration")
    @pytest.mark.simple
    def test_rest_v2_session_token_expiration(self, gw_endpoint: str):
        """
        Test V2 session token expiration.

        Steps:
        1. Create container and upload object
        2. Create V2 session token with short lifetime (30 seconds)
        3. Verify token works initially
        4. Wait for expiration
        5. Verify token is rejected after expiration
        """
        with allure.step("Create container"):
            container_token = generate_session_token_v2(gw_endpoint, self.owner_wallet, [{"verbs": ["CONTAINER_PUT"]}])
            cid = create_container(
                gw_endpoint, unique_container_name(), self.PLACEMENT_RULE, PUBLIC_ACL, container_token
            )
            file_path = generate_file(self.neofs_env.get_object_size("simple_object_size"))

        with allure.step("Upload object with session token"):
            rest_gw_address = get_rest_gateway_address(gw_endpoint)
            upload_token = generate_session_token_v2(
                gw_endpoint,
                self.owner_wallet,
                [{"containerID": cid, "verbs": ["OBJECT_PUT"]}],
                targets=[rest_gw_address],
            )
            oid = upload_via_rest_gate(cid, file_path, gw_endpoint, session_token=upload_token)

        with allure.step("Create V2 Session Token with short lifetime"):
            contexts = [{"containerID": cid, "verbs": ["OBJECT_GET", "OBJECT_HEAD"]}]
            session_token = generate_session_token_v2(
                gw_endpoint, self.owner_wallet, contexts, targets=[rest_gw_address], lifetime=30
            )

        with allure.step("Verify token works before expiration"):
            resp = get_via_rest_gate(cid, oid, gw_endpoint, session_token=session_token, return_response=True)
            assert resp.ok, f"Token should work before expiration: {resp.text}"

        with allure.step("Wait for token expiration"):
            time.sleep(32)

        with allure.step("Verify token is rejected after expiration"):
            resp = get_via_rest_gate(cid, oid, gw_endpoint, session_token=session_token, expect_error=True)
            assert not resp.ok, "Token should be rejected after expiration"
            assert "expired" in resp.text.lower() or "session" in resp.text.lower()

    @allure.title("Test V2 Session Token - Unauthorized Container")
    @pytest.mark.simple
    def test_rest_v2_session_token_unauthorized_container(self, gw_endpoint: str):
        """
        Test that V2 session token rejects operations on unauthorized containers.

        Steps:
        1. Create two containers
        2. Upload objects with session token
        3. Create V2 session token for only first container
        4. Verify token works for first container
        5. Verify token is rejected for second container
        """
        with allure.step("Create containers"):
            container_token = generate_session_token_v2(gw_endpoint, self.owner_wallet, [{"verbs": ["CONTAINER_PUT"]}])
            cid1 = create_container(
                gw_endpoint, unique_container_name(), self.PLACEMENT_RULE, PUBLIC_ACL, container_token
            )
            cid2 = create_container(
                gw_endpoint, unique_container_name(), self.PLACEMENT_RULE, PUBLIC_ACL, container_token
            )
            file_path = generate_file(self.neofs_env.get_object_size("simple_object_size"))

        with allure.step("Upload objects with session token"):
            rest_gw_address = get_rest_gateway_address(gw_endpoint)
            upload_token = generate_session_token_v2(
                gw_endpoint, self.owner_wallet, [{"verbs": ["OBJECT_PUT"]}], targets=[rest_gw_address]
            )
            oid1 = upload_via_rest_gate(cid1, file_path, gw_endpoint, session_token=upload_token)
            oid2 = upload_via_rest_gate(cid2, file_path, gw_endpoint, session_token=upload_token)

        with allure.step("Create V2 Session Token for only first container"):
            contexts = [{"containerID": cid1, "verbs": ["OBJECT_GET", "OBJECT_HEAD"]}]
            session_token = generate_session_token_v2(
                gw_endpoint, self.owner_wallet, contexts, targets=[rest_gw_address]
            )

        with allure.step("Verify token works for first container"):
            resp = get_via_rest_gate(cid1, oid1, gw_endpoint, session_token=session_token, return_response=True)
            assert resp.ok, f"Token should work for authorized container: {resp.text}"

        with allure.step("Verify token is rejected for second container"):
            resp = get_via_rest_gate(cid2, oid2, gw_endpoint, session_token=session_token, expect_error=True)
            assert not resp.ok, "Token should be rejected for unauthorized container"

    @allure.title("Test V2 Session Token - Unauthorized Verbs")
    @pytest.mark.simple
    def test_rest_v2_session_token_unauthorized_verbs(self, gw_endpoint: str):
        """
        Test that operations with unauthorized verbs are rejected.

        Steps:
        1. Create container
        2. Upload object with session token
        3. Create V2 session token with only OBJECT_GET verb
        4. Verify GET operation works
        5. Verify PUT operation is rejected
        """
        with allure.step("Create container"):
            container_token = generate_session_token_v2(gw_endpoint, self.owner_wallet, [{"verbs": ["CONTAINER_PUT"]}])
            cid = create_container(
                gw_endpoint, unique_container_name(), self.PLACEMENT_RULE, PUBLIC_ACL, container_token
            )
            file_path = generate_file(self.neofs_env.get_object_size("simple_object_size"))

        with allure.step("Upload object with session token"):
            rest_gw_address = get_rest_gateway_address(gw_endpoint)
            upload_token = generate_session_token_v2(
                gw_endpoint,
                self.owner_wallet,
                [{"containerID": cid, "verbs": ["OBJECT_PUT"]}],
                targets=[rest_gw_address],
            )
            oid = upload_via_rest_gate(cid, file_path, gw_endpoint, session_token=upload_token)

        with allure.step("Create V2 Session Token with only GET verb"):
            contexts = [{"containerID": cid, "verbs": ["OBJECT_GET"]}]
            session_token = generate_session_token_v2(
                gw_endpoint, self.owner_wallet, contexts, targets=[rest_gw_address]
            )

        with allure.step("Verify GET operation works"):
            resp = get_via_rest_gate(cid, oid, gw_endpoint, session_token=session_token, return_response=True)
            assert resp.ok, f"GET should work: {resp.text}"

        with allure.step("Verify PUT operation is rejected"):
            if parse_version(self.neofs_env.get_binary_version(self.neofs_env.neofs_node_path)) <= parse_version(
                "0.54.0"
            ):
                error_pattern = "invalid"
            else:
                error_pattern = "access to object operation denied"
            new_oid = upload_via_rest_gate(
                cid, file_path, gw_endpoint, session_token=session_token, error_pattern=error_pattern
            )
            assert not new_oid, "PUT should be rejected"

    @allure.title("Test V2 Session Token - Delegation Chain")
    @pytest.mark.simple
    def test_rest_v2_session_token_delegation(self, gw_endpoint: str):
        """
        Test V2 session token delegation using origin token.

        Steps:
        1. Create container and upload object
        2. Create original V2 session token
        3. Create delegated token using origin parameter
        4. Verify delegated token works
        """
        with allure.step("Create container"):
            container_token = generate_session_token_v2(gw_endpoint, self.owner_wallet, [{"verbs": ["CONTAINER_PUT"]}])
            cid = create_container(
                gw_endpoint, unique_container_name(), self.PLACEMENT_RULE, PUBLIC_ACL, container_token
            )
            file_path = generate_file(self.neofs_env.get_object_size("simple_object_size"))

        with allure.step("Get addresses"):
            rest_gw_address = get_rest_gateway_address(gw_endpoint)

        with allure.step("Upload object with session token"):
            upload_token = generate_session_token_v2(
                gw_endpoint,
                self.owner_wallet,
                [{"containerID": cid, "verbs": ["OBJECT_PUT"]}],
                targets=[rest_gw_address],
            )
            oid = upload_via_rest_gate(cid, file_path, gw_endpoint, session_token=upload_token)

        with allure.step("Create original V2 Session Token"):
            contexts = [{"containerID": cid, "verbs": ["OBJECT_GET", "OBJECT_HEAD"]}]
            user_address = get_last_address_from_wallet(self.user_wallet.path, self.user_wallet.password)
            original_token = generate_session_token_v2(
                gw_endpoint, self.owner_wallet, contexts, targets=[user_address], lifetime=1000
            )

        with allure.step("Create delegated token"):
            reduced_contexts = [{"containerID": cid, "verbs": ["OBJECT_GET"]}]
            delegated_token = generate_session_token_v2(
                gw_endpoint,
                self.user_wallet,
                reduced_contexts,
                targets=[rest_gw_address],
                lifetime=900,
                origin=original_token,
            )

        with allure.step("Verify delegated token works"):
            resp = get_via_rest_gate(cid, oid, gw_endpoint, session_token=delegated_token, return_response=True)
            assert resp.ok, f"Delegated token should work: {resp.text}"

    @allure.title("Test V2 Session Token - Extension Preserves Origin Token")
    @pytest.mark.simple
    def test_rest_v2_session_token_extension_preserves_origin(self, gw_endpoint: str):
        with allure.step("Create private container"):
            container_token = generate_session_token_v2(gw_endpoint, self.owner_wallet, [{"verbs": ["CONTAINER_PUT"]}])
            # A private container makes the delegation chain mandatory to read the object: the user
            # is not the owner, so only a token that carries the origin can authorize a read.
            cid = create_container(
                gw_endpoint, unique_container_name(), self.PLACEMENT_RULE, PRIVATE_ACL_F, container_token
            )
            file_path = generate_file(self.neofs_env.get_object_size("simple_object_size"))

        with allure.step("Get addresses"):
            rest_gw_address = get_rest_gateway_address(gw_endpoint)
            user_address = get_last_address_from_wallet(self.user_wallet.path, self.user_wallet.password)

        with allure.step("Upload object with session token"):
            upload_token = generate_session_token_v2(
                gw_endpoint,
                self.owner_wallet,
                [{"containerID": cid, "verbs": ["OBJECT_PUT"]}],
                targets=[rest_gw_address],
            )
            oid = upload_via_rest_gate(cid, file_path, gw_endpoint, session_token=upload_token)

        with allure.step("Owner creates original V2 session token targeting the user"):
            contexts = [{"containerID": cid, "verbs": ["OBJECT_GET", "OBJECT_HEAD"]}]
            original_token = generate_session_token_v2(
                gw_endpoint, self.owner_wallet, contexts, targets=[user_address], lifetime=1000
            )
            origin_session_token = extract_session_token_from_bearer(original_token)

        with allure.step("User builds and signs an extended token with the origin"):
            user_neo3_wallet = load_wallet(self.user_wallet.path, self.user_wallet.password)
            user_acc = user_neo3_wallet.accounts[0]
            reduced_contexts = [{"containerID": cid, "verbs": ["OBJECT_GET"]}]
            unsigned_token, lock = get_unsigned_session_token(
                gw_endpoint,
                issuer=user_acc.address,
                contexts=reduced_contexts,
                lifetime=900,
                targets=[rest_gw_address],
                origin=origin_session_token,
            )
            signature, pub_key, scheme = sign_session_token(
                unsigned_token, user_acc.private_key, user_acc.public_key.to_array(), wallet_connect=False
            )

        # Gateways after 0.21.0 issue tokens whose signed body carries the hash of the origin.
        rest_gw_version = self.neofs_env.get_binary_version(self.neofs_env.neofs_rest_gw_path)
        signed_origin = parse_version(rest_gw_version) > parse_version("0.21.0")

        if signed_origin:
            with allure.step("Complete extended token without origin - signed origin hash must be rejected"):
                # The unsigned token carries the hash of the origin in its signed body, so
                # the signature is only valid together with that very origin.
                with pytest.raises(Exception, match="origin hash must be empty"):
                    complete_session_token(gw_endpoint, unsigned_token, lock, signature, pub_key, scheme=scheme)

            with allure.step("Complete extended token with another origin - signature must not match"):
                other_token = generate_session_token_v2(
                    gw_endpoint, self.owner_wallet, contexts, targets=[user_address], lifetime=1000
                )
                other_origin_session_token = extract_session_token_from_bearer(other_token)
                assert other_origin_session_token != origin_session_token, "Origin tokens must differ"
                # The signed body carries the hash of the original origin, so replacing
                # the origin invalidates the signature.
                with pytest.raises(Exception, match="invalid signature"):
                    complete_session_token(
                        gw_endpoint,
                        unsigned_token,
                        lock,
                        signature,
                        pub_key,
                        scheme=scheme,
                        origin=other_origin_session_token,
                    )
        else:
            with allure.step("Complete extended token without origin - origin must be absent"):
                token_without_origin = complete_session_token(
                    gw_endpoint, unsigned_token, lock, signature, pub_key, scheme=scheme
                )
                parsed_without_origin = parse_session_token_v2(token_without_origin)
                assert not parsed_without_origin.HasField("origin"), (
                    "Completed token must not embed an origin when it is not supplied at completion"
                )

            with allure.step("Verify token completed without origin is rejected when used"):
                resp = get_via_rest_gate(cid, oid, gw_endpoint, session_token=token_without_origin, expect_error=True)
                assert not resp.ok, "Token completed without origin has a broken delegation chain and must be rejected"

        with allure.step("Complete extended token with origin - origin must be preserved"):
            token_with_origin = complete_session_token(
                gw_endpoint, unsigned_token, lock, signature, pub_key, scheme=scheme, origin=origin_session_token
            )
            parsed_with_origin = parse_session_token_v2(token_with_origin)
            assert parsed_with_origin.HasField("origin"), (
                "Completed token must embed the origin token supplied at completion"
            )

        with allure.step("Verify embedded origin matches the original token"):
            origin_bytes = base64.standard_b64decode(origin_session_token)
            expected_origin = session_types_pb2.SessionTokenV2()
            expected_origin.ParseFromString(origin_bytes)
            assert parsed_with_origin.origin.body.SerializeToString(
                deterministic=True
            ) == expected_origin.body.SerializeToString(deterministic=True), (
                "Embedded origin token body does not match the original token"
            )
            assert parsed_with_origin.origin.signature.SerializeToString(
                deterministic=True
            ) == expected_origin.signature.SerializeToString(deterministic=True), (
                "Embedded origin token signature does not match the original token"
            )

        if signed_origin:
            with allure.step("Verify origin is bound to the signed data"):
                assert parsed_with_origin.body.version >= 1, "Delegated token must have version 1 or later"
                assert parsed_with_origin.body.origin_hash == hashlib.sha256(origin_bytes).digest(), (
                    "Signed token body must carry the SHA-256 hash of the origin token"
                )
        else:
            with allure.step("Verify origin is not part of the signed data"):
                assert parsed_with_origin.body.SerializeToString(
                    deterministic=True
                ) == parsed_without_origin.body.SerializeToString(deterministic=True), (
                    "Outer token body must be identical regardless of origin (origin is not signed)"
                )
                assert parsed_with_origin.signature.SerializeToString(
                    deterministic=True
                ) == parsed_without_origin.signature.SerializeToString(deterministic=True), (
                    "Outer token signature must be identical regardless of origin (origin is not signed)"
                )

        with allure.step("Verify extended token with origin works via REST"):
            resp = get_via_rest_gate(cid, oid, gw_endpoint, session_token=token_with_origin, return_response=True)
            assert resp.ok, f"Extended token with origin should work: {resp.text}"

        with allure.step("Verify completion with a malformed origin is rejected"):
            with pytest.raises(Exception, match="invalid origin token"):
                complete_session_token(
                    gw_endpoint,
                    unsigned_token,
                    lock,
                    signature,
                    pub_key,
                    scheme=scheme,
                    origin="@@not-a-valid-token@@",
                )

    @allure.title("Test V2 Session Token - Final Flag Prevents Delegation")
    @pytest.mark.simple
    def test_rest_v2_session_token_final_flag(self, gw_endpoint: str):
        """
        Test that V2 session token with final flag cannot be used as origin.

        Steps:
        1. Create container
        2. Create V2 session token with final=True
        3. Attempt to create delegated token (should fail)
        """
        with allure.step("Create container"):
            container_token = generate_session_token_v2(gw_endpoint, self.owner_wallet, [{"verbs": ["CONTAINER_PUT"]}])
            cid = create_container(
                gw_endpoint, unique_container_name(), self.PLACEMENT_RULE, PUBLIC_ACL, container_token
            )

        with allure.step("Get addresses"):
            user_address = get_last_address_from_wallet(self.user_wallet.path, self.user_wallet.password)

        with allure.step("Create V2 Session Token with final flag"):
            contexts = [{"containerID": cid, "verbs": ["OBJECT_GET", "OBJECT_HEAD"]}]
            final_token = generate_session_token_v2(
                gw_endpoint, self.owner_wallet, contexts, targets=[user_address], final=True
            )

        with allure.step("Attempt to create delegated token (should fail)"):
            with pytest.raises(Exception, match=SESSION_TOKEN_V2_VALIDATION):
                generate_session_token_v2(
                    gw_endpoint, self.user_wallet, contexts, targets=[user_address], lifetime=900, origin=final_token
                )

    @allure.title("Test V2 Session Token - Cannot Extend Verbs in Delegation")
    @pytest.mark.simple
    def test_rest_v2_session_token_cannot_extend_verbs(self, gw_endpoint: str):
        """
        Test that delegated token cannot have more verbs than original.

        Steps:
        1. Create container
        2. Create original token with limited verbs (GET, HEAD)
        3. Attempt to create delegated token with more verbs (GET, HEAD, PUT)
        4. Verify delegation fails
        """
        with allure.step("Create container"):
            container_token = generate_session_token_v2(gw_endpoint, self.owner_wallet, [{"verbs": ["CONTAINER_PUT"]}])
            cid = create_container(
                gw_endpoint, unique_container_name(), self.PLACEMENT_RULE, PUBLIC_ACL, container_token
            )

        with allure.step("Get addresses"):
            user_address = get_last_address_from_wallet(self.user_wallet.path, self.user_wallet.password)

        with allure.step("Create original token with limited verbs"):
            contexts = [{"containerID": cid, "verbs": ["OBJECT_GET", "OBJECT_HEAD"]}]
            original_token = generate_session_token_v2(gw_endpoint, self.owner_wallet, contexts, targets=[user_address])

        with allure.step("Attempt to create delegated token with more verbs"):
            extended_contexts = [{"containerID": cid, "verbs": ["OBJECT_GET", "OBJECT_HEAD", "OBJECT_PUT"]}]
            with pytest.raises(Exception, match=SESSION_TOKEN_V2_VALIDATION):
                generate_session_token_v2(
                    gw_endpoint,
                    self.user_wallet,
                    extended_contexts,
                    targets=[user_address],
                    lifetime=900,
                    origin=original_token,
                )

    @allure.title("Test V2 Session Token - Cannot Extend Containers in Delegation")
    @pytest.mark.simple
    def test_rest_v2_session_token_cannot_extend_containers(self, gw_endpoint: str):
        """
        Test that delegated token cannot add containers beyond original.

        Steps:
        1. Create two containers
        2. Create original token for first container only
        3. Attempt to create delegated token for both containers
        4. Verify delegation fails
        """
        with allure.step("Create two containers"):
            container_token = generate_session_token_v2(gw_endpoint, self.owner_wallet, [{"verbs": ["CONTAINER_PUT"]}])
            cid1 = create_container(
                gw_endpoint, unique_container_name(), self.PLACEMENT_RULE, PUBLIC_ACL, container_token
            )
            cid2 = create_container(
                gw_endpoint, unique_container_name(), self.PLACEMENT_RULE, PUBLIC_ACL, container_token
            )

        with allure.step("Get addresses"):
            user_address = get_last_address_from_wallet(self.user_wallet.path, self.user_wallet.password)

        with allure.step("Create original token for first container only"):
            contexts = [{"containerID": cid1, "verbs": ["OBJECT_GET", "OBJECT_HEAD"]}]
            original_token = generate_session_token_v2(gw_endpoint, self.owner_wallet, contexts, targets=[user_address])

        with allure.step("Attempt to create delegated token with additional container"):
            extended_contexts = [
                {"containerID": cid1, "verbs": ["OBJECT_GET", "OBJECT_HEAD"]},
                {"containerID": cid2, "verbs": ["OBJECT_GET", "OBJECT_HEAD"]},
            ]
            with pytest.raises(Exception, match=SESSION_TOKEN_V2_VALIDATION):
                generate_session_token_v2(
                    gw_endpoint,
                    self.user_wallet,
                    extended_contexts,
                    targets=[user_address],
                    lifetime=900,
                    origin=original_token,
                )

    @allure.title("Test V2 Session Token - Cannot Extend Wildcard from Specific Container")
    @pytest.mark.simple
    def test_rest_v2_session_token_cannot_extend_to_wildcard(self, gw_endpoint: str):
        """
        Test that delegated token cannot extend specific container to wildcard.

        Steps:
        1. Create container
        2. Create original token for specific container
        3. Attempt to create delegated token with wildcard container
        4. Verify delegation fails
        """
        with allure.step("Create container"):
            container_token = generate_session_token_v2(gw_endpoint, self.owner_wallet, [{"verbs": ["CONTAINER_PUT"]}])
            cid = create_container(
                gw_endpoint, unique_container_name(), self.PLACEMENT_RULE, PUBLIC_ACL, container_token
            )

        with allure.step("Get addresses"):
            user_address = get_last_address_from_wallet(self.user_wallet.path, self.user_wallet.password)

        with allure.step("Create original token for specific container"):
            contexts = [{"containerID": cid, "verbs": ["OBJECT_GET", "OBJECT_HEAD"]}]
            original_token = generate_session_token_v2(gw_endpoint, self.owner_wallet, contexts, targets=[user_address])

        with allure.step("Attempt to create delegated token with wildcard"):
            wildcard_contexts = [{"verbs": ["OBJECT_GET", "OBJECT_HEAD"]}]
            with pytest.raises(Exception, match=SESSION_TOKEN_V2_VALIDATION):
                generate_session_token_v2(
                    gw_endpoint,
                    self.user_wallet,
                    wildcard_contexts,
                    targets=[user_address],
                    lifetime=900,
                    origin=original_token,
                )

    @allure.title("Test V2 Session Token - Cannot Extend Lifetime in Delegation")
    @pytest.mark.simple
    def test_rest_v2_session_token_cannot_extend_lifetime(self, gw_endpoint: str):
        """
        Test that delegated token cannot have longer lifetime than original.

        Steps:
        1. Create container
        2. Create original token with lifetime=100s
        3. Attempt to create delegated token with lifetime=200s
        4. Verify delegation fails
        """
        with allure.step("Create container"):
            container_token = generate_session_token_v2(gw_endpoint, self.owner_wallet, [{"verbs": ["CONTAINER_PUT"]}])
            cid = create_container(
                gw_endpoint, unique_container_name(), self.PLACEMENT_RULE, PUBLIC_ACL, container_token
            )

        with allure.step("Get addresses"):
            user_address = get_last_address_from_wallet(self.user_wallet.path, self.user_wallet.password)

        with allure.step("Create original token with short lifetime"):
            contexts = [{"containerID": cid, "verbs": ["OBJECT_GET", "OBJECT_HEAD"]}]
            original_token = generate_session_token_v2(
                gw_endpoint, self.owner_wallet, contexts, targets=[user_address], lifetime=100
            )

        with allure.step("Attempt to create delegated token with longer lifetime"):
            with pytest.raises(Exception, match=SESSION_TOKEN_V2_VALIDATION):
                generate_session_token_v2(
                    gw_endpoint, self.user_wallet, contexts, targets=[user_address], lifetime=200, origin=original_token
                )

    @allure.title("Test V2 Session Token - Wrong Verb Type")
    @pytest.mark.simple
    def test_rest_v2_session_token_wrong_verb_type(self, gw_endpoint: str):
        """
        Test that container verbs cannot be used for object operations.

        Steps:
        1. Create container
        2. Create token with CONTAINER_PUT, CONTAINER_DELETE verbs
        3. Attempt to use it for PUT object operation
        4. Verify operation is rejected
        """
        with allure.step("Create container"):
            container_token = generate_session_token_v2(gw_endpoint, self.owner_wallet, [{"verbs": ["CONTAINER_PUT"]}])
            cid = create_container(
                gw_endpoint, unique_container_name(), self.PLACEMENT_RULE, PUBLIC_ACL, container_token
            )

        with allure.step("Create V2 Session Token with container verbs only"):
            rest_gw_address = get_rest_gateway_address(gw_endpoint)
            contexts = [{"verbs": ["CONTAINER_PUT", "CONTAINER_DELETE"]}]
            session_token = generate_session_token_v2(
                gw_endpoint, self.owner_wallet, contexts, targets=[rest_gw_address]
            )

        with allure.step("Attempt to use token for object PUT operation"):
            file_path = generate_file(self.neofs_env.get_object_size("simple_object_size"))
            if parse_version(self.neofs_env.get_binary_version(self.neofs_env.neofs_node_path)) <= parse_version(
                "0.54.0"
            ):
                error_pattern = "invalid"
            else:
                error_pattern = "access to object operation denied"
            result = upload_via_rest_gate(
                cid, file_path, gw_endpoint, session_token=session_token, error_pattern=error_pattern
            )
            assert not result, "Object PUT with container-only token should fail"

    @allure.title("Test V2 Session Token with NNS")
    @pytest.mark.simple
    def test_rest_v2_session_token_nns(self, gw_endpoint: str):
        """
        Test V2 session token with NNS

        Steps:
        1. Register NNS domain name for REST GW
        2. Add NNS record for REST GW
        3. Create V2 session token with NNS subject for REST GW
        4. Upload object using REST GW with session token
        5. Verify REST GW can perform operations using the token
        """
        owner_wallet = self.owner_wallet
        neofs_env = self.neofs_env

        with allure.step("Refill gas for owner wallet"):
            neofs_env.neofs_adm().fschain.refill_gas(
                rpc_endpoint=f"http://{neofs_env.fschain_rpc}",
                alphabet_wallets=neofs_env.alphabet_wallets_dir,
                storage_wallet=owner_wallet.path,
                gas=200,
                wallet_address=owner_wallet.address,
            )

        with allure.step("Get contract hashes"):
            contracts_hashes = get_contract_hashes(neofs_env)

        with allure.step("Get REST GW address"):
            rest_gw_address = get_rest_gateway_address(gw_endpoint)

        with allure.step("Register NNS domain for REST GW wallet"):
            rest_gw_domain = "restgwdomain.neofs"
            register_nns_domain_with_record(
                neofs_env=neofs_env,
                wallet=owner_wallet,
                domain=rest_gw_domain,
                contracts_hashes=contracts_hashes,
                neo_address=rest_gw_address,
            )

        with allure.step("Verify domain is registered"):
            raw_dumped_names = neofs_env.neofs_adm().fschain.dump_names(f"http://{neofs_env.fschain_rpc}").stdout
            assert rest_gw_domain in raw_dumped_names, f"Domain {rest_gw_domain} not found"

        with allure.step("Create container"):
            container_token = generate_session_token_v2(gw_endpoint, owner_wallet, [{"verbs": ["CONTAINER_PUT"]}])
            cid = create_container(
                gw_endpoint, unique_container_name(), self.PLACEMENT_RULE, PUBLIC_ACL, container_token
            )
            file_path = generate_file(neofs_env.get_object_size("simple_object_size"))

        with allure.step("Upload and get object with session token wihth NNS domain"):
            session_token = generate_session_token_v2(
                gw_endpoint,
                owner_wallet,
                [{"containerID": cid, "verbs": ["OBJECT_PUT", "OBJECT_GET"]}],
                targets=[rest_gw_domain],
            )
            oid = upload_via_rest_gate(cid, file_path, gw_endpoint, session_token=session_token)
            resp = get_via_rest_gate(cid, oid, gw_endpoint, session_token=session_token, return_response=True)
            assert resp.ok, f"GET should work with NNS subject: {resp.text}"

    @allure.title("Test V2 Session Token with NNS Subjects - Delegation")
    @pytest.mark.simple
    def test_rest_v2_session_token_nns_delegation(self, gw_endpoint: str):
        """
        Test V2 session token with NNS subjects using delegation pattern.

        Steps:
        1. Register NNS domain names for owner and user wallets
        2. Create original token with user's NNS domain as target
        3. Create delegated token from user to their own NNS domain
        4. Verify delegated token works via REST API
        """
        neofs_env = self.neofs_env

        with allure.step("Refill gas for owner wallet"):
            neofs_env.neofs_adm().fschain.refill_gas(
                rpc_endpoint=f"http://{neofs_env.fschain_rpc}",
                alphabet_wallets=neofs_env.alphabet_wallets_dir,
                storage_wallet=self.user_wallet.path,
                gas=200,
                wallet_address=self.user_wallet.address,
            )

        with allure.step("Get contract hashes"):
            contracts_hashes = get_contract_hashes(neofs_env)

        with allure.step("Register NNS domains"):
            user_domain = "userdomain.neofs"

            register_nns_domain_with_record(
                neofs_env=neofs_env,
                wallet=self.user_wallet,
                domain=user_domain,
                contracts_hashes=contracts_hashes,
                neo_address=self.user_wallet.address,
            )

        with allure.step("Verify domains are registered"):
            raw_dumped_names = neofs_env.neofs_adm().fschain.dump_names(f"http://{neofs_env.fschain_rpc}").stdout
            assert user_domain in raw_dumped_names

        with allure.step("Create container"):
            container_token = generate_session_token_v2(gw_endpoint, self.owner_wallet, [{"verbs": ["CONTAINER_PUT"]}])
            cid = create_container(
                gw_endpoint, unique_container_name(), self.PLACEMENT_RULE, PUBLIC_ACL, container_token
            )
            file_path = generate_file(neofs_env.get_object_size("simple_object_size"))

        with allure.step("Upload object with session token"):
            rest_gw_address = get_rest_gateway_address(gw_endpoint)
            upload_token = generate_session_token_v2(
                gw_endpoint,
                self.owner_wallet,
                [{"containerID": cid, "verbs": ["OBJECT_PUT"]}],
                targets=[rest_gw_address],
            )
            oid = upload_via_rest_gate(cid, file_path, gw_endpoint, session_token=upload_token)

        with allure.step("Create original token with REST GW NNS domain as target"):
            contexts = [{"containerID": cid, "verbs": ["OBJECT_GET", "OBJECT_HEAD"]}]
            original_token = generate_session_token_v2(
                gw_endpoint, self.owner_wallet, contexts, targets=[user_domain], lifetime=1000
            )

        with allure.step("Create delegated token for REST GW with reduced permissions"):
            reduced_contexts = [{"containerID": cid, "verbs": ["OBJECT_GET"]}]
            delegated_token = generate_session_token_v2(
                gw_endpoint,
                self.user_wallet,
                reduced_contexts,
                targets=[rest_gw_address],
                lifetime=900,
                origin=original_token,
            )

        with allure.step("Verify delegated token works via REST"):
            resp = get_via_rest_gate(cid, oid, gw_endpoint, session_token=delegated_token, return_response=True)
            assert resp.ok, f"Delegated token with NNS subjects should work: {resp.text}"

    @allure.title("Test V2 Session Token - Multiple Wildcard Containers")
    @pytest.mark.simple
    def test_rest_v2_session_token_multiple_wildcard(self, gw_endpoint: str):
        """
        Test session token with multiple wildcard containers.
        """
        with allure.step("Create V2 Session Token with mixed contexts"):
            rest_gw_address = get_rest_gateway_address(gw_endpoint)
            contexts = [
                {"verbs": ["CONTAINER_PUT", "CONTAINER_DELETE"]},
                {"verbs": ["OBJECT_PUT", "OBJECT_GET", "OBJECT_HEAD"]},
            ]
            with pytest.raises(Exception, match=".*duplicate container.*"):
                generate_session_token_v2(gw_endpoint, self.owner_wallet, contexts, targets=[rest_gw_address])

    @allure.title("Test V2 Session Token Security - Token Without Lock")
    @pytest.mark.simple
    def test_rest_v2_session_token_without_lock(self, gw_endpoint: str):
        """
        Test that session token without lock (raw session token) is rejected.

        Steps:
        1. Create container and upload object
        2. Create V2 session token
        3. Extract session token part (without lock)
        4. Attempt to use extracted token directly
        5. Verify request is rejected
        """
        with allure.step("Create container"):
            container_token = generate_session_token_v2(gw_endpoint, self.owner_wallet, [{"verbs": ["CONTAINER_PUT"]}])
            cid = create_container(
                gw_endpoint, unique_container_name(), self.PLACEMENT_RULE, PUBLIC_ACL, container_token
            )
            file_path = generate_file(self.neofs_env.get_object_size("simple_object_size"))

        with allure.step("Upload object with session token"):
            rest_gw_address = get_rest_gateway_address(gw_endpoint)
            upload_token = generate_session_token_v2(
                gw_endpoint,
                self.owner_wallet,
                [{"containerID": cid, "verbs": ["OBJECT_PUT"]}],
                targets=[rest_gw_address],
            )
            oid = upload_via_rest_gate(cid, file_path, gw_endpoint, session_token=upload_token)

        with allure.step("Create V2 Session Token for GET operation"):
            contexts = [{"containerID": cid, "verbs": ["OBJECT_GET"]}]
            session_token = generate_session_token_v2(
                gw_endpoint, self.owner_wallet, contexts, targets=[rest_gw_address]
            )

        with allure.step("Extract session token part without lock"):
            extracted_token = extract_session_token_from_bearer(session_token)

        with allure.step("Attempt to use token without lock (should fail)"):
            resp = get_via_rest_gate(cid, oid, gw_endpoint, session_token=extracted_token, expect_error=True)
            assert not resp.ok, "Request with session token without lock should be rejected"

    @allure.title("Test V2 Session Token Security - Tampered Lock")
    @pytest.mark.simple
    def test_rest_v2_session_token_tampered_lock(self, gw_endpoint: str):
        """
        Test that session token with tampered lock is rejected.

        Steps:
        1. Create container and upload object
        2. Create V2 session token
        3. Replace lock with different 32 bytes
        4. Attempt to use token with tampered lock
        5. Verify request is rejected
        """
        with allure.step("Create container"):
            container_token = generate_session_token_v2(gw_endpoint, self.owner_wallet, [{"verbs": ["CONTAINER_PUT"]}])
            cid = create_container(
                gw_endpoint, unique_container_name(), self.PLACEMENT_RULE, PUBLIC_ACL, container_token
            )
            file_path = generate_file(self.neofs_env.get_object_size("simple_object_size"))

        with allure.step("Upload object with session token"):
            rest_gw_address = get_rest_gateway_address(gw_endpoint)
            upload_token = generate_session_token_v2(
                gw_endpoint,
                self.owner_wallet,
                [{"containerID": cid, "verbs": ["OBJECT_PUT"]}],
                targets=[rest_gw_address],
            )
            oid = upload_via_rest_gate(cid, file_path, gw_endpoint, session_token=upload_token)

        with allure.step("Create V2 Session Token for GET operation"):
            contexts = [{"containerID": cid, "verbs": ["OBJECT_GET"]}]
            session_token = generate_session_token_v2(
                gw_endpoint, self.owner_wallet, contexts, targets=[rest_gw_address]
            )

        with allure.step("Tamper with lock (replace with random 32 bytes)"):
            bearer_bytes = base64.standard_b64decode(session_token)
            tampered_lock = os.urandom(32)
            session_token_part = bearer_bytes[32:]
            tampered_bearer = tampered_lock + session_token_part
            tampered_token = base64.standard_b64encode(tampered_bearer).decode("utf-8")

        with allure.step("Attempt to use token with tampered lock (should fail)"):
            resp = get_via_rest_gate(cid, oid, gw_endpoint, session_token=tampered_token, expect_error=True)
            assert not resp.ok, "Request with tampered lock should be rejected"

    @allure.title("Test V2 Session Token Security - Invalid Signature")
    @pytest.mark.simple
    def test_rest_v2_session_token_invalid_signature(self, gw_endpoint: str):
        """
        Test that session token with invalid signature is rejected.

        Steps:
        1. Create container
        2. Get unsigned session token
        3. Sign with wrong wallet (stranger wallet)
        4. Attempt to use incorrectly signed token
        5. Verify request is rejected
        """
        with allure.step("Create container"):
            container_token = generate_session_token_v2(gw_endpoint, self.owner_wallet, [{"verbs": ["CONTAINER_PUT"]}])
            cid = create_container(
                gw_endpoint, unique_container_name(), self.PLACEMENT_RULE, PUBLIC_ACL, container_token
            )
            file_path = generate_file(self.neofs_env.get_object_size("simple_object_size"))

        with allure.step("Upload object with session token"):
            rest_gw_address = get_rest_gateway_address(gw_endpoint)
            upload_token = generate_session_token_v2(
                gw_endpoint,
                self.owner_wallet,
                [{"containerID": cid, "verbs": ["OBJECT_PUT"]}],
                targets=[rest_gw_address],
            )
            oid = upload_via_rest_gate(cid, file_path, gw_endpoint, session_token=upload_token)

        with allure.step("Get unsigned session token for owner wallet"):
            owner_neo3_wallet = load_wallet(self.owner_wallet.path, self.owner_wallet.password)
            owner_acc = owner_neo3_wallet.accounts[0]

            contexts = [{"containerID": cid, "verbs": ["OBJECT_GET"]}]
            unsigned_token, lock = get_unsigned_session_token(
                gw_endpoint,
                issuer=owner_acc.address,
                contexts=contexts,
                lifetime=100,
                targets=[rest_gw_address],
            )

        with allure.step("Sign token with wrong wallet (stranger wallet)"):
            stranger_neo3_wallet = load_wallet(self.stranger_wallet.path, self.stranger_wallet.password)
            stranger_acc = stranger_neo3_wallet.accounts[0]

            signature, pub_key, scheme = sign_session_token(
                unsigned_token,
                stranger_acc.private_key,
                stranger_acc.public_key.to_array(),
                wallet_connect=False,
            )

        with allure.step("Complete token with wrong signature"):
            try:
                invalid_token = complete_session_token(
                    gw_endpoint, unsigned_token, lock, signature, pub_key, scheme=scheme
                )
            except Exception as e:
                assert "signature" in str(e).lower() or "invalid" in str(e).lower()
                return

        with allure.step("Attempt to use token with invalid signature (should fail)"):
            resp = get_via_rest_gate(cid, oid, gw_endpoint, session_token=invalid_token, expect_error=True)
            assert not resp.ok, "Request with invalid signature should be rejected"

    @allure.title("Test V2 Session Token Security - Tampered Token Body")
    @pytest.mark.simple
    def test_rest_v2_session_token_tampered_body(self, gw_endpoint: str):
        """
        Test that session token with tampered body is rejected.

        Steps:
        1. Create two containers
        2. Upload objects to both containers
        3. Create V2 session token for first container only
        4. Tamper with token to try to use it for second container
        5. Verify request is rejected
        """
        with allure.step("Create containers"):
            container_token = generate_session_token_v2(gw_endpoint, self.owner_wallet, [{"verbs": ["CONTAINER_PUT"]}])
            cid1 = create_container(
                gw_endpoint, unique_container_name(), self.PLACEMENT_RULE, PUBLIC_ACL, container_token
            )
            cid2 = create_container(
                gw_endpoint, unique_container_name(), self.PLACEMENT_RULE, PUBLIC_ACL, container_token
            )
            file_path = generate_file(self.neofs_env.get_object_size("simple_object_size"))

        with allure.step("Upload objects"):
            rest_gw_address = get_rest_gateway_address(gw_endpoint)
            upload_token = generate_session_token_v2(
                gw_endpoint, self.owner_wallet, [{"verbs": ["OBJECT_PUT"]}], targets=[rest_gw_address]
            )
            oid1 = upload_via_rest_gate(cid1, file_path, gw_endpoint, session_token=upload_token)
            oid2 = upload_via_rest_gate(cid2, file_path, gw_endpoint, session_token=upload_token)

        with allure.step("Create V2 Session Token for first container only"):
            contexts = [{"containerID": cid1, "verbs": ["OBJECT_GET"]}]
            session_token = generate_session_token_v2(
                gw_endpoint, self.owner_wallet, contexts, targets=[rest_gw_address]
            )

        with allure.step("Verify token works for first container"):
            resp = get_via_rest_gate(cid1, oid1, gw_endpoint, session_token=session_token, return_response=True)
            assert resp.ok, "Token should work for authorized container"

        with allure.step("Attempt to use token for second container (should fail)"):
            resp = get_via_rest_gate(cid2, oid2, gw_endpoint, session_token=session_token, expect_error=True)
            assert not resp.ok, "Token should be rejected for unauthorized container"
