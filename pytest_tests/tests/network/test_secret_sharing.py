import os
import time

import allure
import pytest
from helpers.container import refill_gas
from helpers.nns import (
    add_nns_neo_record,
    delete_nns_neo_record,
    get_contract_hashes,
    has_nns_neo_record,
    register_nns_domain,
)
from helpers.secret_sharing import SecretSharingHelper
from helpers.test_control import wait_for_success
from helpers.wallet_helpers import create_wallet
from neofs_testlib.blockchain.rpc_client import RPCClient
from neofs_testlib.env.env import InnerRing, NeoFSEnv
from neofs_testlib.utils import wallet as wallet_utils

DKG_PHASE_KEYS = 1
DKG_PHASE_ACTIVE = 5
COMMITTEE_SIZE = 7
COMMITTEE_THRESHOLD = 5
# Long TTL for the primary secret reused across 5-of-7 recovery and revocation.
PRIMARY_SECRET_TTL_MS = 10 * 60 * 1000
# 60s record deadline so slow CI runs have time to collect all 4 replies before expiry.
EXPIRING_SECRET_TTL_MS = 60 * 1000


def _wait_for_blocks(neofs_env: NeoFSEnv, delta: int, min_seconds: float = 3.0, timeout: int = 30) -> int:
    client = RPCClient(f"http://{neofs_env.fschain_rpc}")
    target = client.get_block_count() + delta
    started = time.monotonic()
    deadline = started + timeout
    while time.monotonic() < deadline:
        height = client.get_block_count()
        if height >= target and (time.monotonic() - started) >= min_seconds:
            return height
        time.sleep(0.5)
    raise AssertionError(f"FS chain height did not reach {target} within {timeout}s")


def _ir_member_address(ir: InnerRing) -> str:
    accounts = wallet_utils.get_accounts_from_wallet(ir.alphabet_wallet.path, ir.alphabet_wallet.password)
    single_sig = next((acc for acc in accounts if acc.is_single_sig), None)
    assert single_sig is not None, f"No single-sig account found in {ir.alphabet_wallet.path}"
    return single_sig.address


def _assert_all_irs_ready(neofs_env: NeoFSEnv) -> None:
    for ir in neofs_env.inner_ring_nodes:
        ir._wait_until_ready()


@pytest.fixture(scope="module")
def secret_sharing_helper_bin(neofs_env_7_ir_secret_sharing, tmp_path_factory) -> str:
    return SecretSharingHelper.build(str(tmp_path_factory.mktemp("secretsharing-helper")))


@allure.title("Secret sharing E2E: DKG, restart persistence, 5/7 recovery, 4/7 expiry, and NNS revocation")
def test_secret_sharing_e2e(neofs_env_7_ir_secret_sharing: NeoFSEnv, secret_sharing_helper_bin: str):
    neofs_env = neofs_env_7_ir_secret_sharing
    contracts_hashes = get_contract_hashes(neofs_env)
    assert "secretsharing" in contracts_hashes, f"secretsharing contract not found in {contracts_hashes}"
    assert "nns" in contracts_hashes, f"nns contract not found in {contracts_hashes}"

    helper = SecretSharingHelper(
        binary_path=secret_sharing_helper_bin,
        rpc_endpoint=f"http://{neofs_env.fschain_rpc}",
        contract_hash=contracts_hashes["secretsharing"],
    )

    with allure.step("Verify DKG starts automatically on 6 of 7 IRs and does not activate"):

        @wait_for_success(120, 1)
        def _wait_for_dkg_started() -> tuple[dict, dict[int, int]]:
            dkg = helper.get_dkg()
            assert dkg["phase"] == DKG_PHASE_KEYS, f"Expected DKG phase {DKG_PHASE_KEYS}, got {dkg}"
            assert len(dkg["members"]) == COMMITTEE_SIZE, f"Expected {COMMITTEE_SIZE} DKG members, got {dkg}"
            mapping = {
                idx: dkg["members"].index(_ir_member_address(ir)) for idx, ir in enumerate(neofs_env.inner_ring_nodes)
            }
            return dkg, mapping

        dkg, ir_to_committee = _wait_for_dkg_started()
        disabled_committee_idx = ir_to_committee[6]
        assert (dkg["submitted"] & (1 << disabled_committee_idx)) == 0, (
            f"Disabled IR committee slot {disabled_committee_idx} unexpectedly submitted: {dkg}"
        )

        inactive = helper.get_active_committee()
        assert not inactive["active"], f"Committee unexpectedly active: {inactive}"
        assert "committee not active" in inactive["error"], f"Unexpected error: {inactive}"

        _wait_for_blocks(neofs_env, delta=5)
        dkg_after = helper.get_dkg()
        assert dkg_after["phase"] == DKG_PHASE_KEYS
        assert (dkg_after["submitted"] & (1 << disabled_committee_idx)) == 0, (
            f"Disabled IR committee slot {disabled_committee_idx} unexpectedly submitted: {dkg_after}"
        )
        inactive_after = helper.get_active_committee()
        assert not inactive_after["active"]
        assert "committee not active" in inactive_after["error"]

    with allure.step("Enable secret sharing on the 7th IR and verify automatic DKG activation"):
        neofs_env.inner_ring_nodes[6].restart(secret_sharing=True)

        @wait_for_success(120, 1)
        def _wait_for_dkg_active() -> dict:
            dkg = helper.get_dkg()
            assert dkg["phase"] == DKG_PHASE_ACTIVE, f"Expected DKG phase {DKG_PHASE_ACTIVE}, got {dkg}"
            return dkg

        _wait_for_dkg_active()

        committee = helper.get_active_committee()
        assert committee["active"], f"Committee should be active: {committee}"
        assert committee["epoch"] == 1
        assert committee["threshold"] == COMMITTEE_THRESHOLD
        assert committee["size"] == COMMITTEE_SIZE
        assert committee["commitment"]
        assert committee["public_key_b64"]

    with allure.step("Restart an IR node and verify committee commitment is unchanged"):
        restarted_ir = neofs_env.inner_ring_nodes[5]
        state_file = f"{restarted_ir.ir_state_file}.secret-sharing"
        assert os.path.isfile(state_file), f"Expected persistent secret-sharing state at {state_file}"

        restarted_ir.restart(secret_sharing=True)
        _assert_all_irs_ready(neofs_env)

        committee_after_restart = helper.get_active_committee()
        assert committee_after_restart["active"]
        assert committee_after_restart["commitment"] == committee["commitment"]
        assert committee_after_restart["public_key_b64"] == committee["public_key_b64"]
        assert committee_after_restart["epoch"] == 1
        assert committee_after_restart["threshold"] == COMMITTEE_THRESHOLD
        assert committee_after_restart["size"] == COMMITTEE_SIZE

    with allure.step("Prepare publisher and recipient wallets and NNS access group"):
        publisher_wallet = create_wallet()
        recipient_wallet = create_wallet()
        for wallet in (publisher_wallet, recipient_wallet):
            refill_gas(neofs_env, wallet.address, amount="200")

        group = "secretgroup.neofs"
        register_nns_domain(
            neofs_env=neofs_env,
            wallet=publisher_wallet,
            domain=group,
            contracts_hashes=contracts_hashes,
        )

        @wait_for_success(30, 1)
        def _wait_for_nns_member(expected: bool) -> None:
            actual = has_nns_neo_record(neofs_env, group, contracts_hashes, recipient_wallet.address)
            assert actual is expected, f"Expected NNS membership={expected}, got {actual}"

        _wait_for_nns_member(False)

    with allure.step("Recover secret with exactly 5 valid replies including the restarted IR (all 7 IRs online)"):
        for idx in (1, 2):
            neofs_env.inner_ring_nodes[idx].restart(secret_sharing=False)
        _assert_all_irs_ready(neofs_env)

        secret_1 = b"neofs-secret-sharing-e2e-primary-secret"
        published_1 = helper.publish(
            wallet=publisher_wallet,
            group=group,
            secret=secret_1,
            ttl_ms=PRIMARY_SECRET_TTL_MS,
        )
        assert published_1["commitment"] == committee["commitment"]

        add_nns_neo_record(
            neofs_env=neofs_env,
            wallet=publisher_wallet,
            domain=group,
            contracts_hashes=contracts_hashes,
            neo_address=recipient_wallet.address,
        )
        _wait_for_nns_member(True)

        rec_5 = helper.recover(
            wallet=recipient_wallet,
            record_id=published_1["record_id"],
            issuer=published_1["issuer"],
            group=group,
        )
        assert rec_5["status"] == "recovered", f"Expected 5-of-7 recovery to succeed, got {rec_5}"
        assert rec_5["plaintext"] == secret_1

        expected_5_responders = sorted(ir_to_committee[idx] for idx in (0, 3, 4, 5, 6))
        assert rec_5["raw_shares_count"] == 5, f"Expected exactly 5 shares, got {rec_5}"
        assert rec_5["responder_indices"] == expected_5_responders
        assert ir_to_committee[5] in rec_5["responder_indices"]
        assert ir_to_committee[1] not in rec_5["responder_indices"]
        assert ir_to_committee[2] not in rec_5["responder_indices"]

        _wait_for_blocks(neofs_env, delta=5)
        shares_after = helper.get_shares(rec_5["request_id"], COMMITTEE_SIZE)
        assert shares_after["raw_shares_count"] == 5
        assert shares_after["responder_indices"] == expected_5_responders

    with allure.step("Verify request expires without recovery when exactly 4 valid replies arrive (all 7 IRs online)"):
        neofs_env.inner_ring_nodes[3].restart(secret_sharing=False)
        _assert_all_irs_ready(neofs_env)

        secret_2 = b"neofs-secret-sharing-e2e-expiring-secret"
        published_2 = helper.publish(
            wallet=publisher_wallet,
            group=group,
            secret=secret_2,
            ttl_ms=EXPIRING_SECRET_TTL_MS,
        )

        rec_4 = helper.recover(
            wallet=recipient_wallet,
            record_id=published_2["record_id"],
            issuer=published_2["issuer"],
            group=group,
        )
        assert rec_4["status"] == "expired", f"Expected 4-of-7 recovery to expire, got {rec_4}"
        assert rec_4["valid_shares"] == 4, f"Expected 4 valid replies before expiry, got {rec_4}"
        assert rec_4["threshold"] == COMMITTEE_THRESHOLD
        assert rec_4["request_deadline"] == published_2["deadline"]

        expected_4_responders = sorted(ir_to_committee[idx] for idx in (0, 4, 5, 6))
        assert rec_4["raw_shares_count"] == 4
        assert rec_4["responder_indices"] == expected_4_responders

        helper.prune_request(wallet=recipient_wallet, request_id=rec_4["request_id"])

    with allure.step("Revoke recipient from NNS group and verify fresh recovery attempt is denied"):
        neofs_env.inner_ring_nodes[3].restart(secret_sharing=True)
        _assert_all_irs_ready(neofs_env)

        delete_nns_neo_record(
            neofs_env=neofs_env,
            wallet=publisher_wallet,
            domain=group,
            contracts_hashes=contracts_hashes,
            neo_address=recipient_wallet.address,
        )
        _wait_for_nns_member(False)

        auth = helper.authorize(
            wallet=recipient_wallet,
            record_id=published_1["record_id"],
            issuer=published_1["issuer"],
            group=group,
        )
        assert auth["status"] == "denied", f"Expected authorization denial, got {auth}"
        assert "recipient is not a member" in auth["error"]

        rec_revoked = helper.recover(
            wallet=recipient_wallet,
            record_id=published_1["record_id"],
            issuer=published_1["issuer"],
            group=group,
        )
        assert rec_revoked["status"] == "denied", f"Expected recovery denial after revocation, got {rec_revoked}"
        assert "recipient is not a member" in rec_revoked["error"]

        req_res = helper.request_share(wallet=recipient_wallet, record_id=published_1["record_id"], check=False)
        assert req_res.returncode != 0, f"Expected direct RequestShare to fail after revocation: {req_res.stdout}"
        assert "recipient is not a member" in req_res.stderr
