import base64
import json
import os
import subprocess
import tempfile
from pathlib import Path
from typing import Any, Optional

import allure
from neofs_testlib.env.env import NodeWallet

_HELPER_SOURCE_DIR = Path(__file__).resolve().parents[3] / "tools" / "secretsharing-helper"
# neofs-ir validates config keys (UnmarshalExact) before parsing logger.level,
# so an invalid level makes supported binaries exit cleanly right after decode.
_PROBE_LOG_LEVEL = "__secret_sharing_capability_probe__"


def _is_unknown_secret_sharing_key_error(output: str) -> bool:
    lines = [line.strip() for line in output.splitlines() if line.strip()]
    return (
        len(lines) == 2
        and lines[0].startswith("unable to decode config:")
        and lines[1] in ("'' has invalid keys: secret_sharing", "* '' has invalid keys: secret_sharing")
    )


def ir_supports_secret_sharing(neofs_ir_path: str) -> bool:
    """Probe whether neofs-ir accepts the secret_sharing config section."""
    probe_cfg = f"logger:\n  level: {_PROBE_LOG_LEVEL}\nsecret_sharing:\n  enabled: true\n"
    with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False) as fp:
        fp.write(probe_cfg)
        cfg_path = fp.name
    try:
        result = subprocess.run(
            [neofs_ir_path, "--config", cfg_path],
            capture_output=True,
            text=True,
            timeout=15,
        )
    finally:
        if os.path.exists(cfg_path):
            os.remove(cfg_path)

    output = f"{result.stdout}\n{result.stderr}"
    if _PROBE_LOG_LEVEL in output and "unrecognized level" in output:
        return True
    if _is_unknown_secret_sharing_key_error(output):
        return False
    raise RuntimeError(f"Unexpected neofs-ir capability probe output (rc={result.returncode}): {output.strip()}")


class SecretSharingHelper:
    """Thin wrapper around tools/secretsharing-helper."""

    def __init__(self, binary_path: str, rpc_endpoint: str, contract_hash: str, timeout: str = "120s") -> None:
        self.binary_path = binary_path
        self.rpc_endpoint = rpc_endpoint
        self.contract_hash = contract_hash
        self.timeout = timeout

    @classmethod
    @allure.step("Build secretsharing-helper binary")
    def build(cls, output_dir: str) -> str:
        override = os.getenv("NEOFS_SECRETSHARING_HELPER_BIN")
        if override:
            return override
        binary_path = os.path.join(output_dir, "secretsharing-helper")
        result = subprocess.run(
            ["go", "build", "-o", binary_path, "."],
            cwd=_HELPER_SOURCE_DIR,
            capture_output=True,
            text=True,
            timeout=300,
        )
        if result.returncode != 0:
            raise RuntimeError(
                f"Failed to build secretsharing-helper (rc={result.returncode}):\n"
                f"stdout: {result.stdout}\nstderr: {result.stderr}"
            )
        return binary_path

    def _run(self, subcommand: str, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
        cmd = [
            self.binary_path,
            subcommand,
            "--rpc",
            self.rpc_endpoint,
            "--contract",
            self.contract_hash,
            "--timeout",
            self.timeout,
            *args,
        ]
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=180)
        if check and result.returncode != 0:
            raise RuntimeError(
                f"secretsharing-helper {subcommand} failed (rc={result.returncode}): {result.stderr.strip()}"
            )
        return result

    def _run_json(self, subcommand: str, *args: str) -> dict[str, Any]:
        result = self._run(subcommand, *args, check=True)
        return json.loads(result.stdout)

    def get_dkg(self) -> dict[str, Any]:
        return self._run_json("dkg")

    def get_active_committee(self) -> dict[str, Any]:
        return self._run_json("committee")

    @allure.step("Publish threshold secret")
    def publish(
        self,
        wallet: NodeWallet,
        group: str,
        secret: bytes,
        ttl_ms: Optional[int] = None,
        deadline_ms: Optional[int] = None,
    ) -> dict[str, Any]:
        args = [
            "--wallet",
            str(wallet.path),
            "--password",
            wallet.password,
            "--address",
            wallet.address,
            "--group",
            group,
            "--secret-b64",
            base64.b64encode(secret).decode("ascii"),
        ]
        if ttl_ms is not None:
            args.extend(["--ttl-ms", str(ttl_ms)])
        if deadline_ms is not None:
            args.extend(["--deadline-ms", str(deadline_ms)])
        return self._run_json("publish", *args)

    @allure.step("Recover threshold secret on-chain")
    def recover(self, wallet: NodeWallet, record_id: str, issuer: str, group: str) -> dict[str, Any]:
        result = self._run_json(
            "recover",
            "--wallet",
            str(wallet.path),
            "--password",
            wallet.password,
            "--address",
            wallet.address,
            "--record-id",
            record_id,
            "--issuer",
            issuer,
            "--group",
            group,
        )
        if result.get("status") == "recovered":
            result["plaintext"] = base64.b64decode(result["plaintext_b64"])
        return result

    def get_shares(self, request_id: str, size: int) -> dict[str, Any]:
        return self._run_json("shares", "--request-id", request_id, "--size", str(size))

    @allure.step("Check on-chain authorization for threshold secret")
    def authorize(self, wallet: NodeWallet, record_id: str, issuer: str, group: str) -> dict[str, Any]:
        return self._run_json(
            "authorize",
            "--wallet",
            str(wallet.path),
            "--password",
            wallet.password,
            "--address",
            wallet.address,
            "--record-id",
            record_id,
            "--issuer",
            issuer,
            "--group",
            group,
        )

    @allure.step("Submit direct RequestShare call")
    def request_share(self, wallet: NodeWallet, record_id: str, check: bool = True) -> subprocess.CompletedProcess[str]:
        return self._run(
            "request-share",
            "--wallet",
            str(wallet.path),
            "--password",
            wallet.password,
            "--address",
            wallet.address,
            "--record-id",
            record_id,
            check=check,
        )

    @allure.step("Prune expired share request")
    def prune_request(self, wallet: NodeWallet, request_id: str) -> dict[str, Any]:
        return self._run_json(
            "prune-request",
            "--wallet",
            str(wallet.path),
            "--password",
            wallet.password,
            "--address",
            wallet.address,
            "--request-id",
            request_id,
        )
