import logging
import re

import allure
import pytest
from helpers.chain_time import fs_chain_unix_time, rfc3339_utc, wait_until_chain_time_after
from helpers.common import DEFAULT_TOMBSTONE_LIFETIME
from helpers.complex_object_actions import get_object_holder_endpoint
from helpers.container import DEFAULT_PLACEMENT_RULE, EC_3_1_PLACEMENT_RULE, create_container
from helpers.file_helper import generate_file, get_file_hash
from helpers.grpc_responses import OBJECT_NOT_FOUND
from helpers.neofs_verbs import (
    delete_object,
    get_object,
    get_object_from_random_node,
    head_object,
    put_object,
    put_object_to_random_node,
)
from helpers.test_control import skip_without_tombstone_lifetime
from helpers.utility import wait_for_gc_pass_on_storage_nodes
from neofs_env.neofs_env_test_base import TestNeofsBase
from neofs_testlib.env.env import NeoFSEnv, NodeWallet
from pytest import FixtureRequest

logger = logging.getLogger("NeoLogger")


def _assert_tombstone_expiration(
    head_stdout: str,
    before_delete: int,
    after_delete: int,
    expected_lifetime: int,
) -> int:
    tolerance = 5  # seconds, to account for SN chain-time lag around delete
    assert "__NEOFS__EXPIRATION_EPOCH" not in head_stdout, (
        f"Unexpected expiration epoch attribute in tombstone header:\n{head_stdout}"
    )
    match = re.search(r"^ExpirationTime: (\S+) \((\d+)\)$", head_stdout, re.MULTILINE)
    assert match, f"ExpirationTime missing from tombstone header:\n{head_stdout}"
    exp_rfc3339, exp_unix_str = match.groups()
    exp_unix = int(exp_unix_str)
    assert exp_rfc3339 == rfc3339_utc(exp_unix)
    low = before_delete + expected_lifetime - tolerance
    high = after_delete + expected_lifetime + tolerance
    assert low <= exp_unix <= high, f"Tombstone ExpirationTime {exp_unix} outside [{low}, {high}]"
    return exp_unix


class TestObjectApiLifetime(TestNeofsBase):
    @allure.title("Test object life time")
    @pytest.mark.parametrize(
        "object_size,expiration_flag",
        [
            pytest.param("simple_object_size", "lifetime", id="simple object, lifetime", marks=pytest.mark.simple),
            pytest.param("complex_object_size", "expire_at", id="complex object, expire_at", marks=pytest.mark.complex),
        ],
    )
    @pytest.mark.parametrize(
        "container_policy",
        [
            pytest.param(DEFAULT_PLACEMENT_RULE, id="simple object", marks=pytest.mark.simple),
            pytest.param(EC_3_1_PLACEMENT_RULE, id="complex object", marks=pytest.mark.complex),
        ],
    )
    def test_object_api_lifetime(
        self,
        default_wallet: NodeWallet,
        request: FixtureRequest,
        object_size: int,
        expiration_flag: str,
        container_policy: str,
    ):
        """
        Test object deleted after expiration epoch.
        """

        allure.dynamic.title(f"Test object life time for {request.node.callspec.id}")

        wallet = default_wallet
        endpoint = self.neofs_env.sn_rpc
        cid = create_container(wallet.path, self.shell, endpoint, rule=container_policy)

        file_path = generate_file(self.neofs_env.get_object_size(object_size))
        file_hash = get_file_hash(file_path)
        epoch = self.ensure_fresh_epoch()

        oid = put_object_to_random_node(
            wallet.path,
            file_path,
            cid,
            self.shell,
            neofs_env=self.neofs_env,
            expire_at=epoch + 1 if expiration_flag == "expire_at" else None,
            lifetime=1 if expiration_flag == "lifetime" else None,
        )
        got_file = get_object_from_random_node(wallet.path, cid, oid, self.shell, neofs_env=self.neofs_env)
        assert get_file_hash(got_file) == file_hash

        with allure.step("Tick two epochs"):
            self.tick_epochs_and_wait(2)

        # Wait for GC, because object with expiration is counted as alive until GC removes it
        wait_for_gc_pass_on_storage_nodes()

        with allure.step("Check object deleted because it expires-on epoch"):
            with pytest.raises(Exception, match=OBJECT_NOT_FOUND):
                get_object_from_random_node(wallet.path, cid, oid, self.shell, neofs_env=self.neofs_env)

    @pytest.mark.parametrize(
        "container_policy",
        [
            pytest.param(DEFAULT_PLACEMENT_RULE, id="simple object", marks=pytest.mark.simple),
            pytest.param(EC_3_1_PLACEMENT_RULE, id="complex object", marks=pytest.mark.complex),
        ],
    )
    def test_put_of_already_expired_object(self, default_wallet: NodeWallet, container_policy: str):
        """
        Test put of an object with expired epoch.
        """

        wallet = default_wallet
        endpoint = self.neofs_env.sn_rpc
        cid = create_container(wallet.path, self.shell, endpoint, rule=container_policy)

        file_path = generate_file(self.neofs_env.get_object_size("simple_object_size"))
        current_epoch = self.ensure_fresh_epoch()

        with pytest.raises(Exception, match=".*object has expired.*"):
            put_object_to_random_node(
                wallet.path,
                file_path,
                cid,
                self.shell,
                neofs_env=self.neofs_env,
                expire_at=current_epoch - 1,
            )

    @allure.title("Test object life time by expiration time")
    @pytest.mark.parametrize(
        "object_size,container_policy",
        [
            pytest.param(
                "simple_object_size",
                DEFAULT_PLACEMENT_RULE,
                id="rep-simple object",
                marks=pytest.mark.simple,
            ),
            pytest.param(
                "complex_object_size",
                DEFAULT_PLACEMENT_RULE,
                id="rep-complex object",
                marks=pytest.mark.complex,
            ),
            pytest.param(
                "complex_object_size",
                EC_3_1_PLACEMENT_RULE,
                id="ec-complex object",
                marks=pytest.mark.complex,
            ),
        ],
    )
    def test_object_api_lifetime_by_time(
        self,
        default_wallet: NodeWallet,
        request: FixtureRequest,
        object_size: str,
        container_policy: str,
    ):
        allure.dynamic.title(f"Test object life time by expiration time for {request.node.callspec.id}")

        wallet = default_wallet
        endpoint = self.neofs_env.storage_nodes[1].rpc_endpoint
        cid = create_container(wallet.path, self.shell, endpoint, rule=container_policy)

        file_path = generate_file(self.neofs_env.get_object_size(object_size))
        file_hash = get_file_hash(file_path)
        _EXPIRATION_LEAD_SEC = {
            "simple_object_size": 25,
            "complex_object_size": 40,
        }
        expiration = fs_chain_unix_time(self.neofs_env) + _EXPIRATION_LEAD_SEC[object_size]
        expire_at_time = rfc3339_utc(expiration)

        oid = put_object(
            wallet.path,
            file_path,
            cid,
            self.shell,
            endpoint,
            expire_at_time=expire_at_time,
        )
        holder = get_object_holder_endpoint(self.neofs_env, self.shell, cid, oid)
        got_file = get_object(wallet.path, cid, oid, self.shell, holder)
        assert get_file_hash(got_file) == file_hash

        with allure.step("Check header reports expiration time"):
            head = head_object(
                wallet.path,
                cid,
                oid,
                self.shell,
                holder,
                json_output=False,
            )
            assert f"ExpirationTime: {expire_at_time} ({expiration})" in head.stdout

        with allure.step(f"Wait until FS chain time passes {expire_at_time}"):
            wait_until_chain_time_after(self.neofs_env, expiration)

        wait_for_gc_pass_on_storage_nodes()

        with allure.step("Check object deleted because its expiration time has passed"):
            with pytest.raises(Exception, match=OBJECT_NOT_FOUND):
                get_object(wallet.path, cid, oid, self.shell, holder)

    @allure.title("Time-based expiration is not an epoch expiration")
    @pytest.mark.parametrize(
        "container_policy",
        [
            pytest.param(DEFAULT_PLACEMENT_RULE, id="rep", marks=pytest.mark.complex),
            pytest.param(EC_3_1_PLACEMENT_RULE, id="ec", marks=pytest.mark.complex),
        ],
    )
    def test_time_expiration_is_independent_of_epoch(self, default_wallet: NodeWallet, container_policy: str):
        wallet = default_wallet
        endpoint = self.neofs_env.storage_nodes[1].rpc_endpoint
        cid = create_container(wallet.path, self.shell, endpoint, rule=container_policy)

        file_path = generate_file(self.neofs_env.get_object_size("complex_object_size"))
        file_hash = get_file_hash(file_path)
        expiration = fs_chain_unix_time(self.neofs_env) + 3600

        oid = put_object(
            wallet.path,
            file_path,
            cid,
            self.shell,
            endpoint,
            expire_at_time=rfc3339_utc(expiration),
        )
        holder = get_object_holder_endpoint(self.neofs_env, self.shell, cid, oid)
        got_file = get_object(wallet.path, cid, oid, self.shell, holder)
        assert get_file_hash(got_file) == file_hash

        with allure.step("Tick two epochs"):
            self.tick_epochs_and_wait(2)
            wait_for_gc_pass_on_storage_nodes()

        got_file = get_object(wallet.path, cid, oid, self.shell, holder)
        assert get_file_hash(got_file) == file_hash

    @allure.title("Small EC object with expiration time is readable")
    @pytest.mark.complex
    def test_small_ec_object_with_expiration_time_is_readable(self, default_wallet: NodeWallet):
        wallet = default_wallet
        endpoint = self.neofs_env.storage_nodes[1].rpc_endpoint
        cid = create_container(wallet.path, self.shell, endpoint, rule=EC_3_1_PLACEMENT_RULE)

        file_path = generate_file(self.neofs_env.get_object_size("simple_object_size"))
        file_hash = get_file_hash(file_path)
        expiration = fs_chain_unix_time(self.neofs_env) + 3600

        oid = put_object(
            wallet.path,
            file_path,
            cid,
            self.shell,
            endpoint,
            expire_at_time=rfc3339_utc(expiration),
        )
        got_file = get_object(wallet.path, cid, oid, self.shell, endpoint)
        assert get_file_hash(got_file) == file_hash

    @allure.title("Small replicated object stays readable across epochs")
    @pytest.mark.simple
    def test_small_replicated_object_stays_readable_across_epochs(self, default_wallet: NodeWallet):
        wallet = default_wallet
        endpoint = self.neofs_env.storage_nodes[1].rpc_endpoint
        cid = create_container(wallet.path, self.shell, endpoint, rule=DEFAULT_PLACEMENT_RULE)

        file_path = generate_file(self.neofs_env.get_object_size("simple_object_size"))
        file_hash = get_file_hash(file_path)
        expiration = fs_chain_unix_time(self.neofs_env) + 3600

        oid = put_object(
            wallet.path,
            file_path,
            cid,
            self.shell,
            endpoint,
            expire_at_time=rfc3339_utc(expiration),
        )
        holder = get_object_holder_endpoint(self.neofs_env, self.shell, cid, oid)
        got_file = get_object(wallet.path, cid, oid, self.shell, holder)
        assert get_file_hash(got_file) == file_hash

        with allure.step("Tick two epochs"):
            self.tick_epochs_and_wait(2)
            wait_for_gc_pass_on_storage_nodes()

        chain_now = fs_chain_unix_time(self.neofs_env)
        assert chain_now < expiration, f"FS chain time {chain_now} passed expiration {expiration}"

        for node in self.neofs_env.storage_nodes:
            got_file = get_object(wallet.path, cid, oid, self.shell, node.endpoint)
            assert get_file_hash(got_file) == file_hash

    @pytest.mark.parametrize(
        "container_policy",
        [
            pytest.param(DEFAULT_PLACEMENT_RULE, id="rep", marks=pytest.mark.simple),
            pytest.param(EC_3_1_PLACEMENT_RULE, id="ec", marks=pytest.mark.complex),
        ],
    )
    def test_put_of_already_expired_by_time_object(self, default_wallet: NodeWallet, container_policy: str):
        wallet = default_wallet
        endpoint = self.neofs_env.sn_rpc
        cid = create_container(wallet.path, self.shell, endpoint, rule=container_policy)

        file_path = generate_file(self.neofs_env.get_object_size("simple_object_size"))
        expired_at = fs_chain_unix_time(self.neofs_env) - 60

        with pytest.raises(Exception, match=".*object has expired.*"):
            put_object_to_random_node(
                wallet.path,
                file_path,
                cid,
                self.shell,
                neofs_env=self.neofs_env,
                expire_at_time=rfc3339_utc(expired_at),
            )

    @allure.title("Put rejects invalid expiration time")
    @pytest.mark.simple
    def test_put_rejects_invalid_expiration_time(self, default_wallet: NodeWallet):
        wallet = default_wallet
        endpoint = self.neofs_env.sn_rpc
        cid = create_container(wallet.path, self.shell, endpoint)
        file_path = generate_file(self.neofs_env.get_object_size("simple_object_size"))
        future = rfc3339_utc(fs_chain_unix_time(self.neofs_env) + 3600)

        cases = [
            (
                "expire-at together with expire-at-time",
                {"expire_at": 10, "expire_at_time": future},
                "none of the others can be",
            ),
            (
                "lifetime together with expire-at-time",
                {"lifetime": 1, "expire_at_time": future},
                "none of the others can be",
            ),
            ("not RFC3339", {"expire_at_time": "not-a-time"}, "invalid --expire-at-time"),
            (
                "non-positive unix time",
                {"expire_at_time": "1970-01-01T00:00:00Z"},
                "positive Unix timestamp",
            ),
            (
                "expiration epoch attribute together with expire-at-time",
                {
                    "expire_at_time": future,
                    "attributes": {"__NEOFS__EXPIRATION_EPOCH": "100"},
                },
                "expiration epoch attribute cannot be used with --expire-at-time",
            ),
        ]
        for title, kwargs, error in cases:
            with allure.step(title):
                with pytest.raises(Exception, match=error):
                    put_object_to_random_node(
                        wallet.path,
                        file_path,
                        cid,
                        self.shell,
                        neofs_env=self.neofs_env,
                        **kwargs,
                    )

    @allure.title("Expiration time user attribute does not expire an object")
    @pytest.mark.parametrize(
        "container_policy",
        [
            pytest.param(DEFAULT_PLACEMENT_RULE, id="rep", marks=pytest.mark.simple),
            pytest.param(EC_3_1_PLACEMENT_RULE, id="ec", marks=pytest.mark.complex),
        ],
    )
    def test_expiration_time_attribute_does_not_expire_object(self, default_wallet: NodeWallet, container_policy: str):
        wallet = default_wallet
        endpoint = self.neofs_env.sn_rpc
        cid = create_container(wallet.path, self.shell, endpoint, rule=container_policy)

        file_path = generate_file(self.neofs_env.get_object_size("simple_object_size"))
        file_hash = get_file_hash(file_path)

        oid = put_object_to_random_node(
            wallet.path,
            file_path,
            cid,
            self.shell,
            neofs_env=self.neofs_env,
            attributes={"$Object:expirationTime": "1"},
        )
        got_file = get_object_from_random_node(wallet.path, cid, oid, self.shell, neofs_env=self.neofs_env)
        assert get_file_hash(got_file) == file_hash

        head = head_object(wallet.path, cid, oid, self.shell, endpoint, json_output=False)
        assert "ExpirationTime:" not in head.stdout

    # Temporary migration-period check ensuring tombstones no longer expire under the old
    # hardcoded 5-epoch lifetime. Remove after the migration is complete and a couple of
    # subsequent IR and contract releases have passed.
    @allure.title("Tombstone uses default time-based lifetime and survives past 5 epochs")
    @pytest.mark.simple
    def test_tombstone_default_lifetime(self, default_wallet: NodeWallet):
        skip_without_tombstone_lifetime(self.neofs_env)

        wallet = default_wallet
        endpoint = self.neofs_env.sn_rpc
        cid = create_container(wallet.path, self.shell, endpoint)
        file_path = generate_file(self.neofs_env.get_object_size("simple_object_size"))
        oid = put_object(wallet.path, file_path, cid, self.shell, endpoint)

        before_delete = fs_chain_unix_time(self.neofs_env)
        tombstone_oid = delete_object(wallet.path, cid, oid, self.shell, endpoint)
        after_delete = fs_chain_unix_time(self.neofs_env)

        with allure.step("Check tombstone header uses ExpirationTime with default lifetime"):
            head = head_object(wallet.path, cid, tombstone_oid, self.shell, endpoint, json_output=False)
            exp_unix = _assert_tombstone_expiration(
                head.stdout,
                before_delete,
                after_delete,
                DEFAULT_TOMBSTONE_LIFETIME,
            )

        with allure.step("Tick 6 epochs and wait for GC pass"):
            self.tick_epochs_and_wait(6)
            wait_for_gc_pass_on_storage_nodes()

        with allure.step("Check tombstone is still present after 6 epochs"):
            head_after = head_object(wallet.path, cid, tombstone_oid, self.shell, endpoint, json_output=False)
            assert f"ExpirationTime: {rfc3339_utc(exp_unix)} ({exp_unix})" in head_after.stdout

    @allure.title("Tombstone respects custom TombstoneLifetime and expires by time")
    @pytest.mark.simple
    def test_tombstone_custom_lifetime_and_expiration(self, default_wallet: NodeWallet, request: FixtureRequest):
        skip_without_tombstone_lifetime(self.neofs_env)
        neofs_env: NeoFSEnv = request.getfixturevalue("neofs_env_function_scope")

        custom_lifetime = 20
        neofs_env.set_network_config(TombstoneLifetime=custom_lifetime)

        wallet = default_wallet
        endpoint = neofs_env.sn_rpc
        shell = neofs_env.shell
        cid = create_container(wallet.path, shell, endpoint)
        file_path = generate_file(neofs_env.get_object_size("simple_object_size"))
        oid = put_object(wallet.path, file_path, cid, shell, endpoint)

        before_delete = fs_chain_unix_time(neofs_env)
        tombstone_oid = delete_object(wallet.path, cid, oid, shell, endpoint)
        after_delete = fs_chain_unix_time(neofs_env)

        with allure.step("Check tombstone header uses configured TombstoneLifetime"):
            head = head_object(wallet.path, cid, tombstone_oid, shell, endpoint, json_output=False)
            exp_unix = _assert_tombstone_expiration(head.stdout, before_delete, after_delete, custom_lifetime)

        with allure.step(f"Wait until FS chain time passes {rfc3339_utc(exp_unix)}"):
            wait_until_chain_time_after(neofs_env, exp_unix)

        wait_for_gc_pass_on_storage_nodes()

        with allure.step("Check expired tombstone is removed by GC"):
            with pytest.raises(Exception, match=OBJECT_NOT_FOUND):
                head_object(wallet.path, cid, tombstone_oid, shell, endpoint, json_output=False)
