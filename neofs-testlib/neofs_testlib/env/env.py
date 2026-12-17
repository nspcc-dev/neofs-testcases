import datetime
import fcntl
import ipaddress
import json
import logging
import os
import pickle
import platform
import random
import secrets
import shutil
import socket
import ssl
import stat
import string
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
import uuid
from collections import namedtuple
from contextlib import contextmanager
from dataclasses import dataclass
from enum import Enum
from importlib.resources import files
from pathlib import Path
from subprocess import Popen, TimeoutExpired
from typing import Optional

import allure
import certifi
import jinja2
import psutil
import requests
import yaml
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID
from helpers.common import (
    ALLOCATED_PORTS_FILE,
    ALLOCATED_PORTS_LOCK_FILE,
    BINARY_DOWNLOADS_LOCK_FILE,
    COMPLEX_OBJECT_CHUNKS_COUNT,
    COMPLEX_OBJECT_TAIL_SIZE,
    DEFAULT_OBJECT_OPERATION_TIMEOUT,
    DEFAULT_REST_OPERATION_TIMEOUT,
    SIMPLE_OBJECT_SIZE,
    STORAGE_GC_TIME,
    get_assets_dir_path,
)
from helpers.neofs_verbs import CONFIG_KEYS_MAPPING, get_netmap_netinfo
from helpers.utility import parse_container_payment_status
from tenacity import retry, stop_after_attempt, wait_exponential, wait_fixed

from neofs_testlib.cli import NeofsAdm, NeofsCli, NeofsLens, NeoGo
from neofs_testlib.live_log import ENV
from neofs_testlib.shell import LocalShell
from neofs_testlib.utils import wallet as wallet_utils
from neofs_testlib.utils.log_uploader import NeofsConfig, NeofsUploader, build_logs_neofs_path

logger = logging.getLogger("neofs.testlib.env")
_thread_lock = threading.Lock()
_binary_downloads_thread_lock = threading.Lock()

_tls_ca_bundle_lock = threading.Lock()
_tls_ca_bundle_path = None

_local_ca_lock = threading.Lock()
_local_ca_trusted = False
_local_ca_cert_path = Path.home() / ".neofs-testlib" / "local_ca.pem"
_local_ca_key_path = Path.home() / ".neofs-testlib" / "local_ca.key"
_macos_system_keychain = "/Library/Keychains/System.keychain"
# enough for a user to notice the macOS dialog and confirm it, it only shows up once per CA
_macos_trust_prompt_timeout = 120


_PORT_RANGE_START = 20000
_PORT_RANGE_END = 32767


def _is_pid_alive(pid: int) -> bool:
    return pid > 0 and psutil.pid_exists(pid)


def _read_port_reservations() -> dict[int, int]:
    reservations: dict[int, int] = {}
    if not os.path.exists(ALLOCATED_PORTS_FILE):
        return reservations
    with open(ALLOCATED_PORTS_FILE, "r") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            parts = line.split()
            try:
                port = int(parts[0])
                pid = int(parts[1]) if len(parts) > 1 else 0
            except ValueError:
                continue
            reservations[port] = pid
    return reservations


def _write_port_reservations(reservations: dict[int, int]) -> None:
    dir_name = os.path.dirname(ALLOCATED_PORTS_FILE) or "/tmp"
    fd, tmp_path = tempfile.mkstemp(dir=dir_name, prefix="allocated_ports.")
    try:
        with os.fdopen(fd, "w") as f:
            for port, pid in sorted(reservations.items()):
                f.write(f"{port} {pid}\n")
        os.replace(tmp_path, ALLOCATED_PORTS_FILE)
    except Exception:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)
        raise


@contextmanager
def _binary_downloads_lock():
    with _binary_downloads_thread_lock:
        with open(BINARY_DOWNLOADS_LOCK_FILE, "w") as lock_file:
            fcntl.flock(lock_file, fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(lock_file, fcntl.LOCK_UN)


@contextmanager
def _ports_allocation_lock():
    with _thread_lock:
        with open(ALLOCATED_PORTS_LOCK_FILE, "a+") as lock_file:
            fcntl.flock(lock_file, fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(lock_file, fcntl.LOCK_UN)


def _can_bind_port(port: int) -> bool:
    for host in ("127.0.0.1", ""):
        probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            probe.bind((host, port))
        except OSError:
            return False
        finally:
            probe.close()
    return True


@dataclass
class NodeWallet:
    path: str
    address: str
    password: str
    cli_config: str = None
    neo_go_config: str = None


class WalletType(Enum):
    STORAGE = 1
    ALPHABET = 2


class ObjectType(Enum):
    SIMPLE = "simple_object_size"
    COMPLEX = "complex_object_size"


def terminate_process(process: Popen):
    with allure.step(f"Check if process is already terminated: {process.pid}"):
        if process.poll() is not None:
            return True

    with allure.step(f"Terminate process: {process.pid}"):
        process.terminate()
    try:
        process.wait(timeout=60)
        return True
    except TimeoutExpired as e:
        with allure.step(f"Didn't manage to terminate process gracefully: {e}, going to kill it."):
            process.kill()
            process.wait(timeout=60)
            with allure.step("List available processes in the system"):
                result = subprocess.run(["ps", "axo", "pid,ppid,comm"], capture_output=True, text=True, timeout=10)
                allure.attach(result.stdout, "Available processes", allure.attachment_type.TEXT)
        return False


class NeoFSEnv:
    def __init__(self, neofs_env_config: dict = None):
        self._id = datetime.datetime.now(datetime.UTC).strftime("%Y-%m-%d-%H-%M-%S")
        self._env_dir = f"{get_assets_dir_path()}/env_files/neofs-env-{self._id}-{threading.current_thread().ident}"

        self.domain = "localhost"
        self.default_password = "password"
        self.shell = LocalShell()
        # utilities
        self.neofs_env_config = neofs_env_config
        self.neofs_adm_path = os.getenv("NEOFS_ADM_BIN", "./neofs-adm")
        self.neofs_cli_path = os.getenv("NEOFS_CLI_BIN", "./neofs-cli")
        default_lens_path = "./neofs-lancet" if os.path.isfile("./neofs-lancet") else "./neofs-lens"
        self.neofs_lens_path = os.getenv("NEOFS_LENS_BIN", default_lens_path)
        self.neo_go_path = os.getenv("NEO_GO_BIN", "./neo-go")
        self.neofs_ir_path = self._default_ir_binary_path()
        self.neofs_node_path = os.getenv("NEOFS_NODE_BIN", "./neofs-node")
        self.neofs_s3_authmate_path = os.getenv("NEOFS_S3_AUTHMATE_BIN", "./neofs-s3-authmate")
        self.neofs_s3_gw_path = os.getenv("NEOFS_S3_GW_BIN", "./neofs-s3-gw")
        self.neofs_rest_gw_path = os.getenv("NEOFS_REST_GW_BIN", "./neofs-rest-gw")
        self.warp_path = os.getenv("WARP_BIN", "./warp")
        self.alphabet_wallets_dir = self._generate_temp_dir(prefix="ir_alphabet")
        self.neofs_contract_dir = os.getenv("NEOFS_CONTRACT_DIR", "./neofs-contract")
        self._init_default_wallet()
        # nodes inside env
        self.storage_nodes = []
        self.inner_ring_nodes = []
        self.s3_gw = None
        self.rest_gw = None
        self.main_chain = None
        self.max_object_size = None
        self.tls_ca_bundle_path = None

    @property
    def fschain_rpc(self):
        if len(self.inner_ring_nodes) > 0:
            return self.inner_ring_nodes[0].endpoint
        raise ValueError("No Inner Ring nodes configured in this env")

    @property
    def sn_rpc(self):
        if len(self.storage_nodes) > 0:
            return self.storage_nodes[0].rpc_endpoint
        raise ValueError("No storage nodes configured in this env")

    @property
    def network_config(self):
        if len(self.inner_ring_nodes) > 0:
            return self.inner_ring_nodes[0].network_config
        raise ValueError("No Inner Ring nodes configured in this env")

    def neofs_adm(self, network_config: Optional[str] = None) -> NeofsAdm:
        if not network_config:
            if len(self.inner_ring_nodes) > 0:
                network_config = self.network_config
            else:
                raise ValueError("Network config need to be specified for neofs-adm commands")
        return NeofsAdm(self.shell, self.neofs_adm_path, network_config)

    def neofs_cli(self, cli_config_path: str) -> NeofsCli:
        return NeofsCli(self.shell, self.neofs_cli_path, cli_config_path)

    def neofs_lens(
        self,
    ) -> NeofsLens:
        return NeofsLens(self.shell, self.neofs_lens_path)

    def neo_go(self) -> NeoGo:
        return NeoGo(self.shell, self.neo_go_path)

    def generate_cli_config(self, wallet: NodeWallet):
        cli_config_path = self._generate_temp_file(os.path.dirname(wallet.path), extension="yml", prefix="cli_config")
        NeoFSEnv.generate_config_file(config_template="cli_cfg.yaml", config_path=cli_config_path, wallet=wallet)
        return cli_config_path

    def generate_neo_go_config(self, wallet: NodeWallet):
        neo_go_config_path = self._generate_temp_file(
            os.path.dirname(wallet.path), extension="yml", prefix="neo_go_config"
        )
        NeoFSEnv.generate_config_file(config_template="neo_go_cfg.yaml", config_path=neo_go_config_path, wallet=wallet)
        return neo_go_config_path

    def netmap_netinfo(self) -> dict:
        node = self.storage_nodes[0]
        return get_netmap_netinfo(
            wallet=node.wallet.path,
            wallet_config=node.cli_config,
            endpoint=node.rpc_endpoint,
            shell=self.shell,
        )

    def set_config(self, post_data: str):
        return self.neofs_adm().fschain.set_config(
            rpc_endpoint=f"http://{self.fschain_rpc}",
            alphabet_wallets=self.alphabet_wallets_dir,
            post_data=post_data,
        )

    @allure.step("Set network config and wait until storage nodes observe it")
    def set_network_config(self, **config: int) -> None:
        import neofs_env.neofs_epoch as neofs_epoch

        unknown = [key for key in config if key not in CONFIG_KEYS_MAPPING]
        assert not unknown, f"no netinfo field for {unknown}"
        self.set_config(" ".join(f"{key}={value}" for key, value in config.items()))
        neofs_epoch.tick_epoch_and_wait(self)
        net_info = self.netmap_netinfo()
        for key, value in config.items():
            observed = net_info[CONFIG_KEYS_MAPPING[key]]
            assert observed == value, f"{key} is {observed}, expected {value}"

    def mint_balance(self, wallet_address: str, amount: str, deposit_tx: Optional[str] = None):
        return self.neofs_adm().fschain.mint_balance(
            alphabet_wallets=self.alphabet_wallets_dir,
            amount=amount,
            deposit_tx=deposit_tx or secrets.token_hex(32),
            rpc_endpoint=f"http://{self.fschain_rpc}",
            wallet_address=wallet_address,
        )

    def container_unpaid_since(self, cid: str) -> Optional[int]:
        result = self.neofs_adm().fschain.container_status(
            rpc_endpoint=f"http://{self.fschain_rpc}",
            cid=cid,
        )
        return parse_container_payment_status(result.stdout)

    @allure.step("Provision node-key TLS certificate")
    def generate_node_tls_cert(self, wallet: "NodeWallet", cert_path: str):
        raw_key = wallet_utils.get_private_key_from_wallet(wallet.path, wallet.address, wallet.password)
        private_key = ec.derive_private_key(int.from_bytes(raw_key, "big"), ec.SECP256R1())
        ca_cert, ca_key = self.init_local_ca()
        now = datetime.datetime.now(datetime.timezone.utc)
        cert = (
            x509.CertificateBuilder()
            .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, self.domain)]))
            .issuer_name(ca_cert.subject)
            .public_key(private_key.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(now - datetime.timedelta(hours=1))
            .not_valid_after(now + datetime.timedelta(days=825))
            .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
            .add_extension(
                x509.KeyUsage(
                    digital_signature=True,
                    content_commitment=False,
                    key_encipherment=False,
                    data_encipherment=False,
                    key_agreement=False,
                    key_cert_sign=False,
                    crl_sign=False,
                    encipher_only=False,
                    decipher_only=False,
                ),
                critical=True,
            )
            .add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), critical=False)
            .add_extension(
                x509.SubjectAlternativeName(
                    [
                        x509.DNSName(self.domain),
                        x509.DNSName(f"*.{self.domain}"),
                        x509.IPAddress(ipaddress.ip_address("127.0.0.1")),
                    ]
                ),
                critical=False,
            )
            .sign(ca_key, hashes.SHA256())
        )
        Path(cert_path).write_bytes(cert.public_bytes(serialization.Encoding.PEM))

    def init_local_ca(self) -> tuple[x509.Certificate, ec.EllipticCurvePrivateKey]:
        """
        Node TLS certificates are signed by a CA that is reused between runs, so that clients have to
        be taught to trust it only once. That matters on macOS, where the only way to make go binaries
        accept a certificate is to put it into the platform trust store, which is an interactive
        operation unless the run has passwordless sudo at hand.
        """
        global _local_ca_trusted
        with _local_ca_lock:
            ca_cert, ca_key = self._read_local_ca()
            if ca_cert is None:
                ca_cert, ca_key = self._create_local_ca()
            if not _local_ca_trusted:
                self.trust_tls_cert(str(_local_ca_cert_path))
                _local_ca_trusted = True
        return ca_cert, ca_key

    @staticmethod
    def _read_local_ca() -> tuple[Optional[x509.Certificate], Optional[ec.EllipticCurvePrivateKey]]:
        if not (_local_ca_cert_path.is_file() and _local_ca_key_path.is_file()):
            return None, None
        try:
            ca_cert = x509.load_pem_x509_certificate(_local_ca_cert_path.read_bytes())
            ca_key = serialization.load_pem_private_key(_local_ca_key_path.read_bytes(), password=None)
        except ValueError as exc:
            logger.warning(f"Could not read the local CA at {_local_ca_cert_path}, going to recreate it: {exc}")
            return None, None
        if ca_cert.not_valid_after_utc <= datetime.datetime.now(datetime.timezone.utc):
            return None, None
        return ca_cert, ca_key

    @staticmethod
    def _create_local_ca() -> tuple[x509.Certificate, ec.EllipticCurvePrivateKey]:
        ca_key = ec.generate_private_key(ec.SECP256R1())
        now = datetime.datetime.now(datetime.timezone.utc)
        name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "NeoFS testlib local CA")])
        ca_cert = (
            x509.CertificateBuilder()
            .subject_name(name)
            .issuer_name(name)
            .public_key(ca_key.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(now - datetime.timedelta(hours=1))
            .not_valid_after(now + datetime.timedelta(days=3650))
            .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
            .add_extension(
                x509.KeyUsage(
                    digital_signature=True,
                    content_commitment=False,
                    key_encipherment=False,
                    data_encipherment=False,
                    key_agreement=False,
                    key_cert_sign=True,
                    crl_sign=True,
                    encipher_only=False,
                    decipher_only=False,
                ),
                critical=True,
            )
            .sign(ca_key, hashes.SHA256())
        )
        _local_ca_cert_path.parent.mkdir(parents=True, exist_ok=True)
        _local_ca_cert_path.write_bytes(ca_cert.public_bytes(serialization.Encoding.PEM))
        _local_ca_key_path.write_bytes(
            ca_key.private_bytes(
                serialization.Encoding.PEM,
                serialization.PrivateFormat.PKCS8,
                serialization.NoEncryption(),
            )
        )
        _local_ca_key_path.chmod(0o600)
        logger.log(ENV, f"Created a local CA for node TLS certificates at {_local_ca_cert_path}")
        return ca_cert, ca_key

    def init_tls_ca_bundle(self):
        global _tls_ca_bundle_path
        with _tls_ca_bundle_lock:
            if _tls_ca_bundle_path is None:
                bundle_path = os.path.join(tempfile.mkdtemp(prefix="neofs_tls_ca_"), "ca_bundle.pem")
                system_ca = ssl.get_default_verify_paths().cafile
                if not (system_ca and os.path.isfile(system_ca)):
                    system_ca = certifi.where()
                Path(bundle_path).write_text(Path(system_ca).read_text())
                _tls_ca_bundle_path = bundle_path
            os.environ["SSL_CERT_FILE"] = _tls_ca_bundle_path
            self.tls_ca_bundle_path = _tls_ca_bundle_path

    def trust_tls_cert(self, cert_path: str):
        self.init_tls_ca_bundle()
        with _tls_ca_bundle_lock, open(self.tls_ca_bundle_path, "a") as bundle:
            bundle.write("\n" + Path(cert_path).read_text())
        if sys.platform == "darwin":
            self._trust_cert_macos(cert_path)

    def _trust_cert_macos(self, cert_path: str):
        # go ignores SSL_CERT_FILE on macOS and always verifies against the platform trust store,
        # so the certificate has to be registered there for neofs binaries to accept it
        if self._is_cert_trusted_macos(cert_path):
            return

        add_cert_args = ["-r", "trustRoot", "-p", "ssl", "-k"]
        # CI runners provide passwordless sudo, adding to the system keychain as root asks nothing
        commands = [["sudo", "-n", "security", "add-trusted-cert", "-d", *add_cert_args, _macos_system_keychain]]
        # the login keychain is writable without admin rights, but macOS asks the user to confirm it
        login_keychain = self._macos_login_keychain()
        if login_keychain:
            commands.append(["security", "add-trusted-cert", *add_cert_args, login_keychain])

        for command in commands:
            if command[0] != "sudo":
                logger.warning(
                    f"Going to add {cert_path} to the macOS trust store, "
                    "confirm the dialog macOS is about to show to let clients talk to TLS-enabled nodes"
                )
            try:
                result = subprocess.run(
                    [*command, str(cert_path)],
                    capture_output=True,
                    text=True,
                    timeout=_macos_trust_prompt_timeout,
                )
            except (OSError, subprocess.TimeoutExpired) as exc:
                logger.warning(f"Could not run '{command[0]}' to trust the TLS certificate on macOS: {exc}")
                continue
            if result.returncode == 0:
                return
            logger.warning(f"Could not trust the TLS certificate via '{command[0]}': {result.stderr.strip()}")

        logger.warning(
            "Could not add the TLS certificate to the macOS trust store, TLS-enabled nodes are unreachable "
            f"from clients until {cert_path} is trusted manually"
        )

    @staticmethod
    def _is_cert_trusted_macos(cert_path: str) -> bool:
        try:
            result = subprocess.run(
                ["security", "verify-cert", "-c", str(cert_path), "-p", "ssl"], capture_output=True, text=True
            )
        except OSError as exc:
            logger.warning(f"Could not run 'security' to check the macOS trust store: {exc}")
            return False
        return result.returncode == 0

    @staticmethod
    def _macos_login_keychain() -> Optional[str]:
        try:
            result = subprocess.run(["security", "login-keychain"], capture_output=True, text=True)
        except OSError as exc:
            logger.warning(f"Could not run 'security' to locate the macOS login keychain: {exc}")
            return None
        if result.returncode != 0:
            return None
        return result.stdout.strip().strip('"')

    @allure.step("Deploy inner ring nodes")
    def deploy_inner_ring_nodes(
        self,
        count=1,
        with_main_chain=False,
        chain_meta_data=True,
        sn_validator_url=None,
        allow_ec=True,
        secret_sharing_ir_indices: Optional[set[int]] = None,
    ):
        for _ in range(count):
            new_ir_index = len(self.inner_ring_nodes)
            new_inner_ring_node = InnerRing(
                self,
                new_ir_index + 1,
                chain_meta_data=chain_meta_data,
                sn_validator_url=sn_validator_url,
                allow_ec=allow_ec,
                secret_sharing=secret_sharing_ir_indices is not None and new_ir_index in secret_sharing_ir_indices,
            )
            new_inner_ring_node.generate_network_config()
            self.inner_ring_nodes.append(new_inner_ring_node)

        alphabet_wallets = self.generate_alphabet_wallets(self.inner_ring_nodes[0].network_config, size=count)

        for ir_node in reversed(self.inner_ring_nodes):
            ir_node.alphabet_wallet = alphabet_wallets.pop()

        for ir_node in self.inner_ring_nodes:
            ir_node.generate_cli_config()

        if with_main_chain:
            self.main_chain = MainChain(self)
            self.main_chain.start()
            self.deploy_neofs_contract()

        for ir_node in self.inner_ring_nodes:
            ir_node.start(wait_until_ready=False, with_main_chain=with_main_chain)

        with allure.step("Wait until all IR nodes are READY"):
            try:
                for ir_node_idx, ir_node in enumerate(self.inner_ring_nodes):
                    with allure.step(f"Wait until IR: {ir_node} is READY"):
                        ir_node._wait_until_ready()
            except Exception as e:
                for ir_node_idx, ir_node in enumerate(self.inner_ring_nodes):
                    temp_logs_dir = self._generate_temp_dir(prefix=f"ir{ir_node_idx}_logs")
                    if os.path.isfile(ir_node.stderr):
                        shutil.copy(ir_node.stderr, os.path.join(temp_logs_dir, f"ir{ir_node_idx}_stderr.log"))
                    if os.path.isfile(ir_node.stdout):
                        shutil.copy(ir_node.stdout, os.path.join(temp_logs_dir, f"ir{ir_node_idx}_stdout.log"))
                    zip_path = shutil.make_archive(
                        os.path.join(os.path.dirname(ir_node.stderr), f"ir{ir_node_idx}_logs"), "zip", temp_logs_dir
                    )
                    self._attach_logs_archive(zip_path, name=f"ir{ir_node_idx} node logs")
                raise e

    @allure.step("Deploy storage node")
    def deploy_storage_nodes(
        self,
        count=1,
        node_attrs: Optional[dict] = None,
        writecache=False,
        fschain_endpoints: Optional[list[str]] = None,
        shards_count=2,
        gc_remover_batch_size=200,
        gc_sleep_interval=STORAGE_GC_TIME,
        replication_cooldown="10s",
        disable_post_initial_queue=False,
        object_batch_size=None,
        sn_with_tls_index=None,
    ):
        logger.info(f"Going to deploy {count} storage nodes")
        deploy_threads = []
        for idx in range(count):
            node_attrs_list = None
            if node_attrs:
                node_attrs_list = node_attrs.get(idx, None)
            new_sn_index = len(self.storage_nodes)
            new_storage_node = StorageNode(
                self,
                new_sn_index + 1,
                writecache=writecache,
                node_attrs=node_attrs_list,
                fschain_endpoints=fschain_endpoints,
                shards_count=shards_count,
                gc_remover_batch_size=gc_remover_batch_size,
                gc_sleep_interval=gc_sleep_interval,
                replication_cooldown=replication_cooldown,
                disable_post_initial_queue=disable_post_initial_queue,
                object_batch_size=object_batch_size,
                with_tls=sn_with_tls_index is not None and new_sn_index == sn_with_tls_index,
            )
            self.storage_nodes.append(new_storage_node)
            deploy_threads.append(threading.Thread(target=new_storage_node.start))
        for t in deploy_threads:
            t.start()
        logger.debug("Wait until storage nodes are deployed")
        try:
            self._wait_until_all_storage_nodes_are_ready()
        except Exception as e:
            temp_logs_dir = self._generate_temp_dir(prefix="storage_nodes_logs")
            for sn in self.storage_nodes:
                if os.path.isfile(sn.stderr):
                    shutil.copy(sn.stderr, os.path.join(temp_logs_dir, f"sn{sn.sn_number}_stderr.log"))
                if os.path.isfile(sn.stdout):
                    shutil.copy(sn.stdout, os.path.join(temp_logs_dir, f"sn{sn.sn_number}_stdout.log"))
            zip_path = shutil.make_archive(os.path.join(self._env_dir, "storage_nodes_logs"), "zip", temp_logs_dir)
            self._attach_logs_archive(zip_path, name="storage nodes logs")
            raise e
        if self._network_has_containers():
            self.neofs_adm().fschain.force_new_epoch(
                rpc_endpoint=f"http://{self.fschain_rpc}",
                alphabet_wallets=self.alphabet_wallets_dir,
            )
        for t in deploy_threads:
            t.join()

    def _network_has_containers(self) -> bool:
        try:
            hashes = self.neofs_adm().fschain.parse_dump_hashes(
                self.neofs_adm().fschain.dump_hashes(rpc_endpoint=f"http://{self.fschain_rpc}").stdout
            )
            result = self.neo_go().contract.testinvokefunction(
                scripthash=hashes["container"],
                method="totalSupply",
                rpc_endpoint=f"http://{self.fschain_rpc}",
            )
            invoked = json.loads(result.stdout)
            return int(invoked["stack"][0]["value"]) > 0
        except Exception:
            logger.warning("Could not read container totalSupply; ticking epoch", exc_info=True)
            return True

    @retry(wait=wait_fixed(1), stop=stop_after_attempt(120), reraise=True)
    def _wait_until_all_storage_nodes_are_ready(self):
        ready_counter = 0
        for sn in self.storage_nodes:
            neofs_cli = self.neofs_cli(sn.cli_config)
            result = neofs_cli.control.healthcheck(endpoint=sn.control_endpoint)
            if "Health status: READY" in result.stdout:
                ready_counter += 1
        assert ready_counter == len(self.storage_nodes)

    @allure.step("Deploy s3 gateway")
    def deploy_s3_gw(self):
        self.s3_gw = S3_GW(self)
        self.s3_gw.start()
        allure.attach(str(self.s3_gw), "s3_gw", allure.attachment_type.TEXT, ".txt")

    @allure.step("Deploy rest gateway")
    def deploy_rest_gw(self):
        self.rest_gw = REST_GW(self)
        self.rest_gw.start()
        allure.attach(str(self.rest_gw), "rest_gw", allure.attachment_type.TEXT, ".txt")

    @allure.step("Deploy neofs contract")
    def deploy_neofs_contract(self):
        if len(self.inner_ring_nodes) < 1:
            raise RuntimeError(
                "There should be at least a single IR instance configured(not started) to deploy neofs contract"
            )
        neo_go = self.neo_go()
        neo_go.nep17.balance(
            self.main_chain.wallet.address,
            "GAS",
            f"http://{self.main_chain.rpc_address}",
            wallet_config=self.main_chain.neo_go_config,
        )
        neo_go.nep17.transfer(
            "GAS",
            self.default_wallet.address,
            f"http://{self.main_chain.rpc_address}",
            from_address=self.main_chain.wallet.address,
            amount=9000,
            force=True,
            wallet_config=self.main_chain.neo_go_config,
            await_=True,
        )

        for ir_node in self.inner_ring_nodes:
            accounts = wallet_utils.get_accounts_from_wallet(ir_node.alphabet_wallet.path, self.default_password)
            for acc in accounts:
                neo_go.nep17.transfer(
                    "GAS",
                    acc.address,
                    f"http://{self.main_chain.rpc_address}",
                    from_address=self.main_chain.wallet.address,
                    amount=9000,
                    force=True,
                    wallet_config=self.main_chain.neo_go_config,
                    await_=True,
                )

        pub_keys_of_existing_ir_nodes = " ".join(
            wallet_utils.get_last_public_key_from_wallet_with_neogo(
                self.neo_go(),
                ir_node.alphabet_wallet.path,
            ).splitlines()
        )
        result = neo_go.contract.deploy(
            input_file=f"{self.neofs_contract_dir}/neofs/contract.nef",
            manifest=f"{self.neofs_contract_dir}/neofs/manifest.json",
            force=True,
            rpc_endpoint=f"http://{self.main_chain.rpc_address}",
            post_data=f"[ true ffffffffffffffffffffffffffffffffffffffff [ {pub_keys_of_existing_ir_nodes} ] [ WithdrawFee 10 ] ]",
            wallet_config=self.default_wallet_neogo_config,
        )
        contract_hash = result.stdout.split("Contract: ")[-1].strip()
        self.main_chain.neofs_contract_hash = contract_hash
        assert self.main_chain.neofs_contract_hash, "Couldn't calculate neofs contract hash"
        result = neo_go.util.convert(contract_hash).stdout
        for line in result.splitlines():
            if "LE ScriptHash to Address" in line:
                self.main_chain.neofs_contract_address = line.split("LE ScriptHash to Address")[-1].strip()
                break
        assert self.main_chain.neofs_contract_address, "Couldn't calculate neofs contract address"

    @allure.step("Generate storage wallet")
    def generate_storage_wallet(
        self,
        prepared_wallet: NodeWallet,
        network_config: Optional[str] = None,
        label: Optional[str] = None,
    ):
        neofs_adm = self.neofs_adm(network_config)

        neofs_adm.fschain.generate_storage_wallet(
            alphabet_wallets=self.alphabet_wallets_dir,
            storage_wallet=prepared_wallet.path,
            initial_gas="10",
            label=label,
        )

        # neo-go requires some attributes to be set
        with open(prepared_wallet.path, "r") as wallet_file:
            wallet_json = json.load(wallet_file)

        wallet_json["name"] = None
        for acc in wallet_json["accounts"]:
            acc["extra"] = None

        with open(prepared_wallet.path, "w") as wallet_file:
            json.dump(wallet_json, wallet_file)
        ###

        prepared_wallet.address = wallet_utils.get_last_address_from_wallet(
            prepared_wallet.path, prepared_wallet.password
        )

    @allure.step("Generate alphabet wallets")
    def generate_alphabet_wallets(
        self, network_config: Optional[str] = None, size: Optional[int] = 1, alphabet_wallets_dir: Optional[str] = None
    ) -> list[NodeWallet]:
        neofs_adm = self.neofs_adm(network_config)

        if not alphabet_wallets_dir:
            alphabet_wallets_dir = self.alphabet_wallets_dir
        neofs_adm.fschain.generate_alphabet(alphabet_wallets=alphabet_wallets_dir, size=size)

        generated_wallets = []

        for generated_wallet in os.listdir(alphabet_wallets_dir):
            # neo3 package requires some attributes to be set
            with open(os.path.join(alphabet_wallets_dir, generated_wallet), "r") as wallet_file:
                wallet_json = json.load(wallet_file)

            wallet_json["name"] = None
            for acc in wallet_json["accounts"]:
                acc["extra"] = None

            with open(os.path.join(alphabet_wallets_dir, generated_wallet), "w") as wallet_file:
                json.dump(wallet_json, wallet_file)

            generated_wallets.append(
                NodeWallet(
                    path=os.path.join(alphabet_wallets_dir, generated_wallet),
                    password=self.default_password,
                    address=wallet_utils.get_last_address_from_wallet(
                        os.path.join(alphabet_wallets_dir, generated_wallet), self.default_password
                    ),
                )
            )
        return generated_wallets

    @allure.step("Kill current neofs env")
    def kill(self):
        if self.rest_gw and self.rest_gw.process:
            self.rest_gw.process.kill()
        if self.s3_gw and self.s3_gw.process:
            self.s3_gw.process.kill()
        if self.main_chain and self.main_chain.process:
            self.main_chain.process.kill()
        for sn in self.storage_nodes:
            if sn.process:
                sn.process.kill()
        for ir in self.inner_ring_nodes:
            if ir.process:
                ir.process.kill()

    def persist(self) -> str:
        persisted_path = self._generate_temp_file(os.path.dirname(self._env_dir), prefix="persisted_env")
        with open(persisted_path, "wb") as fp:
            pickle.dump(self, fp)
        logger.log(ENV, f"Persist env at: {persisted_path}")
        return persisted_path

    def log_env_details_to_file(self):
        env_details = f"{self.main_chain}\n"
        for ir_node in self.inner_ring_nodes:
            env_details += f"{ir_node}\n"
        for sn_node in self.storage_nodes:
            env_details += f"{sn_node}\n"
        env_details += f"{self.s3_gw}\n"
        env_details += f"{self.rest_gw}\n"

        details_path = Path(get_assets_dir_path()) / "env_details"
        details_path.parent.mkdir(parents=True, exist_ok=True)
        details_path.write_text(env_details)
        allure.attach(env_details, "neofs env details", allure.attachment_type.TEXT, ".txt")
        logger.log(ENV, env_details)

    def log_versions_to_allure(self):
        versions = ""
        versions += NeoFSEnv._run_single_command(self.neofs_adm_path, "--version")
        versions += NeoFSEnv._run_single_command(self.neofs_cli_path, "--version")
        versions += NeoFSEnv._run_single_command(self.neo_go_path, "--version")
        versions += NeoFSEnv._run_single_command(self.neofs_ir_path, "--version")
        versions += NeoFSEnv._run_single_command(self.neofs_node_path, "--version")
        versions += NeoFSEnv._run_single_command(self.neofs_s3_authmate_path, "--version")
        versions += NeoFSEnv._run_single_command(self.neofs_s3_gw_path, "--version")
        versions += NeoFSEnv._run_single_command(self.neofs_rest_gw_path, "--version")
        allure.attach(versions, "neofs env versions", allure.attachment_type.TEXT, ".txt")

    @allure.step("Download and install AWS CLI v2")
    def download_and_install_awscli(self):
        install_dir = os.path.abspath("aws-cli-local")
        bin_dir = os.path.join(install_dir, "bin")
        aws_binary = os.path.join(bin_dir, "aws")
        required_version = self.neofs_env_config["binaries"]["awscli"]["version"]

        if os.path.isfile(aws_binary):
            try:
                result = subprocess.run([aws_binary, "--version"], check=True, capture_output=True, text=True)
                # for 2.22.35 version output is "aws-cli/2.22.35 Python/3.12.6 Linux/6.14.0-29-generic exe/x86_64.ubuntu.24"
                installed_version = result.stdout.split(" ")[0].split("/")[1]
                if installed_version != required_version:
                    logger.warning(
                        f"AWS CLI already installed at {aws_binary}, but version is {installed_version} (expected {required_version})"
                    )
                else:
                    logger.info(f"AWS CLI v{required_version} already installed at {aws_binary}")
                    return
            except Exception as e:
                logger.warning(f"Failed to verify existing AWS CLI version: {e}, re-installing")

        subprocess.run(["mkdir", "-p", bin_dir], check=True)

        system = platform.system().lower()
        if system == "darwin":
            base_url = f"https://awscli.amazonaws.com/AWSCLIV2-{required_version}.pkg"
            is_macos = True
        elif system == "linux":
            base_url = f"https://awscli.amazonaws.com/awscli-exe-linux-x86_64-{required_version}.zip"
            is_macos = False
        else:
            raise RuntimeError(f"Unsupported OS for AWS CLI install: {system}")

        with tempfile.TemporaryDirectory() as tmpdir:
            archive_path = os.path.join(tmpdir, "awscliv2.pkg" if is_macos else "awscliv2.zip")
            logger.info(f"Downloading AWS CLI v{required_version} from {base_url}")
            subprocess.run(["curl", "-sS", "-o", archive_path, base_url], check=True)

            if is_macos:
                logger.info(f"Installing AWS CLI v{required_version}")
                jinja_env = jinja2.Environment()
                config_template = files("neofs_testlib.env.templates").joinpath("choices.xml").read_text()
                jinja_template = jinja_env.from_string(config_template)
                choices_xml = jinja_template.render(aws_cli_local_folder=bin_dir)
                with open(os.path.join(tmpdir, "choices.xml"), "w") as choices_file:
                    choices_file.write(choices_xml)
                subprocess.run(
                    [
                        "installer",
                        "-pkg",
                        archive_path,
                        "-target",
                        "CurrentUserHomeDirectory",
                        "-applyChoiceChangesXML",
                        os.path.join(tmpdir, "choices.xml"),
                    ],
                    check=True,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                )
                try:
                    subprocess.run(
                        [
                            "ln",
                            "-s",
                            os.path.join(bin_dir, "aws-cli", "aws"),
                            os.path.join(bin_dir, "aws"),
                        ],
                        check=True,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE,
                        text=True,
                    )
                except Exception as e:
                    logger.warning(f"Error creating symlink: {e.stderr=}; {e.stdout=}")
            else:
                subprocess.run(["unzip", "-q", archive_path, "-d", tmpdir], check=True)
                logger.info(f"Installing AWS CLI v{required_version} to {install_dir}")
                try:
                    subprocess.run(
                        [os.path.join(tmpdir, "aws", "install"), "--install-dir", install_dir, "--bin-dir", bin_dir],
                        check=True,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE,
                        text=True,
                    )
                except Exception as e:
                    logger.warning(f"Error installing awscli: {e.stderr=}; {e.stdout=}")

            st = os.stat(aws_binary)
            os.chmod(aws_binary, st.st_mode | stat.S_IEXEC)

            logger.info(f"AWS CLI v{required_version} installed at {aws_binary}")

    @staticmethod
    def _default_ir_binary_path() -> str:
        return os.getenv("NEOFS_IR_BIN", "./neofs-ir")

    @classmethod
    def _download_missing_binary(cls, binary_path: str, binary_name: str, neofs_env_config: dict) -> None:
        if os.path.isfile(binary_path) or os.path.isdir(binary_path):
            logger.debug(f"'{binary_path}' already exists, will not be downloaded")
            return
        neofs_binary_params = neofs_env_config["binaries"][binary_name]
        allure_step_name = "Downloading "
        allure_step_name += f" {neofs_binary_params['repo']}/"
        allure_step_name += f"{neofs_binary_params['version']}/"
        allure_step_name += f"{neofs_binary_params['file']}"
        with allure.step(allure_step_name):
            cls.download_binary(
                neofs_binary_params["repo"],
                neofs_binary_params["version"],
                neofs_binary_params["file"],
                binary_path,
            )

    @classmethod
    def ensure_ir_binary(cls) -> str:
        binary_path = cls._default_ir_binary_path()
        with _binary_downloads_lock():
            cls._download_missing_binary(binary_path, "neofs_ir", cls._generate_default_neofs_env_config())
        return binary_path

    @allure.step("Download binaries")
    def download_binaries(self):
        with _binary_downloads_lock():
            logger.info("Going to download missing binaries and contracts, if needed")
            binaries = [
                (self.neofs_adm_path, "neofs_adm"),
                (self.neofs_cli_path, "neofs_cli"),
                (self.neofs_lens_path, "neofs_lancet"),
                (self.neo_go_path, "neo_go"),
                (self.neofs_ir_path, "neofs_ir"),
                (self.neofs_node_path, "neofs_node"),
                (self.neofs_s3_authmate_path, "neofs_s3_authmate"),
                (self.neofs_s3_gw_path, "neofs_s3_gw"),
                (self.neofs_rest_gw_path, "neofs_rest_gw"),
                (self.neofs_contract_dir, "neofs_contract"),
                (self.warp_path, "warp"),
            ]

            for binary_path, binary_name in binaries:
                self._download_missing_binary(binary_path, binary_name, self.neofs_env_config)

            self.download_and_install_awscli()

    def _is_binary_compatible(self, expected_platform: str = None, expected_arch: str = None) -> bool:
        if expected_platform is None or expected_arch is None:
            return True
        return expected_platform == sys.platform and expected_arch == platform.machine()

    def _init_default_wallet(self):
        self.default_wallet = NodeWallet(
            path=self._generate_temp_file(self._env_dir, prefix="default_neofs_env_wallet"),
            address="",
            password=self.default_password,
        )
        wallet_utils.init_wallet(self.default_wallet.path, self.default_wallet.password)
        self.default_wallet.address = wallet_utils.get_last_address_from_wallet(
            self.default_wallet.path, self.default_wallet.password
        )
        self.default_wallet_config = self.generate_cli_config(self.default_wallet)
        self.default_wallet_neogo_config = self.generate_neo_go_config(self.default_wallet)

    @classmethod
    def load(cls, persisted_path: str) -> "NeoFSEnv":
        with open(persisted_path, "rb") as fp:
            neofs_env = pickle.load(fp)
        logger.log(ENV, f"Loaded persisted env from: {persisted_path}")
        neofs_env.log_env_details_to_file()
        return neofs_env

    @classmethod
    def _generate_default_neofs_env_config(cls) -> dict:
        jinja_env = jinja2.Environment()
        config_template = files("neofs_testlib.env.templates").joinpath("neofs_env_config.yaml").read_text()
        jinja_template = jinja_env.from_string(config_template)
        arch = platform.machine()
        if arch == "x86_64":
            config_arch = "linux-amd64"
            warp_binary_name = "warp_Linux_x86_64.tar.gz"
        elif arch == "arm64":
            config_arch = "darwin-arm64"
            warp_binary_name = "warp_Darwin_arm64.tar.gz"
        else:
            raise RuntimeError(f"Unsupported arch: {arch}")
        neofs_env_config = jinja_template.render(arch=config_arch, warp_binary_name=warp_binary_name)
        neofs_env_config = yaml.safe_load(str(neofs_env_config))
        return neofs_env_config

    @classmethod
    @allure.step("Deploy NeoFS Environment")
    def deploy(
        cls,
        neofs_env_config: dict = None,
        with_main_chain=False,
        storage_nodes_count=4,
        inner_ring_nodes_count=1,
        writecache=False,
        with_s3_gw=True,
        with_rest_gw=True,
        request=None,
        chain_meta_data=True,
        sn_validator_url=None,
        allow_ec=True,
        fschain_endpoints: Optional[list[str]] = None,
        shards_count=2,
        gc_remover_batch_size=200,
        gc_sleep_interval=STORAGE_GC_TIME,
        replication_cooldown="10s",
        disable_post_initial_queue=False,
        object_batch_size=None,
        sn_with_tls_index=None,
        secret_sharing_ir_indices: Optional[set[int]] = None,
    ) -> "NeoFSEnv":
        if not neofs_env_config:
            neofs_env_config = cls._generate_default_neofs_env_config()

        neofs_env = NeoFSEnv(neofs_env_config=neofs_env_config)
        neofs_env.download_binaries()

        if sn_with_tls_index is not None:
            neofs_env.init_tls_ca_bundle()

        try:
            neofs_env.deploy_inner_ring_nodes(
                count=inner_ring_nodes_count,
                with_main_chain=with_main_chain,
                chain_meta_data=chain_meta_data,
                sn_validator_url=sn_validator_url,
                allow_ec=allow_ec,
                secret_sharing_ir_indices=secret_sharing_ir_indices,
            )

            if storage_nodes_count:
                node_attrs = {
                    0: ["UN-LOCODE:RU MOW", "Price:22"],
                    1: ["UN-LOCODE:RU LED", "Price:33"],
                    2: ["UN-LOCODE:SE STO", "Price:11"],
                    3: ["UN-LOCODE:FI HEL", "Price:44"],
                }
                adjusted_node_attrs = {k: node_attrs[k] for k in list(node_attrs.keys())[:storage_nodes_count]}
                neofs_env.deploy_storage_nodes(
                    count=storage_nodes_count,
                    node_attrs=adjusted_node_attrs,
                    writecache=writecache,
                    fschain_endpoints=fschain_endpoints,
                    shards_count=shards_count,
                    gc_remover_batch_size=gc_remover_batch_size,
                    gc_sleep_interval=gc_sleep_interval,
                    replication_cooldown=replication_cooldown,
                    disable_post_initial_queue=disable_post_initial_queue,
                    object_batch_size=object_batch_size,
                    sn_with_tls_index=sn_with_tls_index,
                )
            if with_main_chain:
                neofs_adm = neofs_env.neofs_adm()
                for sn in neofs_env.storage_nodes:
                    neofs_adm.fschain.refill_gas(
                        rpc_endpoint=f"http://{neofs_env.fschain_rpc}",
                        alphabet_wallets=neofs_env.alphabet_wallets_dir,
                        storage_wallet=sn.wallet.path,
                        gas="10.0",
                    )
                neofs_env.neofs_adm().fschain.set_config(
                    rpc_endpoint=f"http://{neofs_env.fschain_rpc}",
                    alphabet_wallets=neofs_env.alphabet_wallets_dir,
                    post_data="WithdrawFee=5",
                )
            else:
                neofs_env.neofs_adm().fschain.set_config(
                    rpc_endpoint=f"http://{neofs_env.fschain_rpc}",
                    alphabet_wallets=neofs_env.alphabet_wallets_dir,
                    post_data="ContainerFee=0 ContainerAliasFee=0 MaxObjectSize=524288",
                )
            if with_s3_gw:
                neofs_env.deploy_s3_gw()
            if with_rest_gw:
                neofs_env.deploy_rest_gw()
        except Exception as e:
            neofs_env.finalize(request, force_collect_logs=True)
            raise e
        if len(neofs_env.storage_nodes) > 0:
            storage_node = neofs_env.storage_nodes[0]
            net_info = get_netmap_netinfo(
                wallet=storage_node.wallet.path,
                wallet_config=storage_node.cli_config,
                endpoint=storage_node.rpc_endpoint,
                shell=neofs_env.shell,
            )
            neofs_env.max_object_size = net_info["maximum_object_size"]
        neofs_env.log_env_details_to_file()
        neofs_env.log_versions_to_allure()
        return neofs_env

    @allure.step("Cleanup neofs env")
    def finalize(self, request, force_collect_logs=False):
        if request.config.getoption("--persist-env"):
            self.persist()
        else:
            if not request.config.getoption("--load-env"):
                self.kill()

        if not request.config.getoption("--persist-env") and not request.config.getoption("--load-env"):
            try:
                for ir in self.inner_ring_nodes:
                    os.remove(ir.ir_storage_path)

                for sn in self.storage_nodes:
                    for shard in sn.shards:
                        os.remove(shard.metabase_path)
                        shutil.rmtree(shard.fstree_path, ignore_errors=True)
                        os.remove(shard.pilorama_path)
                        shutil.rmtree(shard.wc_path, ignore_errors=True)
            except OSError as e:
                logger.warning(f"Failed to remove some files during env cleanup: {e}")

            if request.session.testsfailed or force_collect_logs:
                zip_path = shutil.make_archive(
                    os.path.join(get_assets_dir_path(), f"neofs_env_{self._id}"), "zip", self._env_dir
                )
                self._attach_logs_archive(zip_path, name="NeoFS ENV LOGS")

            shutil.rmtree(self._env_dir, ignore_errors=True)

        NeoFSEnv.cleanup_unused_ports()

    @staticmethod
    def generate_config_file(config_template: str, config_path: str, custom=False, **kwargs):
        jinja_env = jinja2.Environment()
        if custom:
            config_template = Path(config_template).read_text()
        else:
            config_template = files("neofs_testlib.env.templates").joinpath(config_template).read_text()
        jinja_template = jinja_env.from_string(config_template)
        rendered_config = jinja_template.render(**kwargs)
        with open(config_path, mode="w") as fp:
            fp.write(rendered_config)

    @staticmethod
    def _run_single_command(binary: str, command: str) -> str:
        result = subprocess.run([binary, command], capture_output=True, text=True)
        return f"{result.stdout}\n{result.stderr}\n"

    @staticmethod
    def get_available_port() -> str:
        with _ports_allocation_lock():
            reservations = _read_port_reservations()
            my_pid = os.getpid()
            for port in range(_PORT_RANGE_START, _PORT_RANGE_END + 1):
                owner_pid = reservations.get(port)
                if owner_pid is not None and _is_pid_alive(owner_pid):
                    continue
                if not _can_bind_port(port):
                    continue
                reservations[port] = my_pid
                _write_port_reservations(reservations)
                return str(port)
        raise RuntimeError(f"No free TCP port in range {_PORT_RANGE_START}-{_PORT_RANGE_END}")

    @staticmethod
    def cleanup_unused_ports():
        with _ports_allocation_lock():
            reservations = _read_port_reservations()
            my_pid = os.getpid()
            still_needed = {}
            for port, owner_pid in reservations.items():
                if NeoFSEnv.is_port_in_use(port):
                    still_needed[port] = owner_pid
                elif owner_pid != my_pid and _is_pid_alive(owner_pid):
                    still_needed[port] = owner_pid
            _write_port_reservations(still_needed)

    @staticmethod
    def is_port_in_use(port: int | str):
        return not _can_bind_port(int(port))

    @staticmethod
    @retry(wait=wait_exponential(multiplier=1, min=2, max=15), stop=stop_after_attempt(5), reraise=True)
    def download_binary(repo: str, version: str, file: str, target: str):
        download_url = f"https://github.com/{repo}/releases/download/{version}/{file}"
        resp = requests.get(download_url, timeout=DEFAULT_OBJECT_OPERATION_TIMEOUT)
        if not resp.ok:
            raise AssertionError(
                f"Can not download binary from url: {download_url}: {resp.status_code}/{resp.reason}/{resp.json()}"
            )
        tmp_target = f"{target}.tmp.{os.getpid()}.{uuid.uuid4().hex}"
        extract_dir = f"{tmp_target}_extract"
        try:
            with open(tmp_target, mode="wb") as binary_file:
                binary_file.write(resp.content)
            if "contract" in file:
                os.makedirs(extract_dir, exist_ok=True)
                with tarfile.open(tmp_target) as tar_file:
                    tar_file.extractall(path=extract_dir)
                archive_root = file.removesuffix(".tar.gz")
                extracted = os.path.join(extract_dir, archive_root)
                if not os.path.exists(extracted):
                    entries = os.listdir(extract_dir)
                    if len(entries) != 1:
                        raise AssertionError(f"Unexpected contract archive layout in {extract_dir}: {entries}")
                    extracted = os.path.join(extract_dir, entries[0])
                logger.debug(f"rename: {extracted} into {target}")
                os.replace(extracted, target)
            elif "warp" in file:
                os.makedirs(extract_dir, exist_ok=True)
                with tarfile.open(tmp_target) as tar_file:
                    tar_file.extractall(
                        path=extract_dir, filter=lambda tarinfo, _: tarinfo if tarinfo.name == "warp" else None
                    )
                os.replace(os.path.join(extract_dir, "warp"), target)
                os.chmod(target, os.stat(target).st_mode | stat.S_IEXEC)
            else:
                current_perm = os.stat(tmp_target)
                os.chmod(tmp_target, current_perm.st_mode | stat.S_IEXEC)
                os.replace(tmp_target, target)
        finally:
            if os.path.exists(tmp_target):
                os.remove(tmp_target)
            shutil.rmtree(extract_dir, ignore_errors=True)

    def get_binary_version(self, binary_path: str) -> str:
        raw_version_output = self._run_single_command(binary_path, "--version")
        for line in raw_version_output.splitlines():
            if "Version:" in line:
                return line.split("Version:")[1].strip()
        return ""

    def get_object_size(self, object_type: str) -> int:
        if object_type == ObjectType.SIMPLE.value:
            return int(SIMPLE_OBJECT_SIZE) if int(SIMPLE_OBJECT_SIZE) < self.max_object_size else self.max_object_size
        elif object_type == ObjectType.COMPLEX.value:
            return self.max_object_size * int(COMPLEX_OBJECT_CHUNKS_COUNT) + int(COMPLEX_OBJECT_TAIL_SIZE)
        else:
            raise AssertionError(f"Invalid {object_type=}")

    def _generate_temp_file(self, base_dir: str, extension: str = "", prefix: str = "tmp_file") -> str:
        file_path = f"{base_dir}/{prefix}_{''.join(random.choices(string.ascii_lowercase, k=10))}"
        if extension:
            file_path += f".{extension}"
        file_path = Path(file_path)
        file_path.parent.mkdir(parents=True, exist_ok=True)
        file_path.touch()
        return file_path

    def _generate_temp_dir(self, prefix: str = "tmp_dir") -> str:
        dir_path = f"{self._env_dir}/{prefix}_{''.join(random.choices(string.ascii_lowercase, k=10))}"
        Path(dir_path).mkdir(parents=True, exist_ok=True)
        return dir_path

    def _attach_logs_archive(self, archive_path: str, name: str) -> None:
        neofs_config = NeofsConfig.from_env()
        if neofs_config is None:
            logger.warning("NeoFS upload is not configured, attaching logs archive directly to allure")
            allure.attach.file(archive_path, name=name, extension="zip")
            return

        try:
            uploader = NeofsUploader(neofs_config, cli_path=self.neofs_cli_path, work_dir=self._env_dir)
            neofs_path = build_logs_neofs_path(neofs_config, self._id, name)
            url = uploader.upload_file(archive_path, neofs_path, content_type="application/zip")
            logger.info(f"Uploaded logs archive '{name}' to NeoFS: {url}")
            allure.attach(url, name=f"{name} (NeoFS URL)", attachment_type=allure.attachment_type.TEXT)
            allure.dynamic.link(url, name=f"{name} (Click Here)")
        except Exception as exc:
            logger.error(f"Failed to upload logs archive '{name}' to NeoFS: {exc}, attaching file directly")
            allure.attach.file(archive_path, name=name, extension="zip")


class ResurrectableProcess:
    def __getstate__(self):
        attributes = self.__dict__.copy()
        del attributes["process"]
        return attributes

    def __setstate__(self, state):
        self.__dict__.update(state)
        try:
            if psutil.pid_exists(self.pid):
                self.process = psutil.Process(self.pid)
            else:
                logger.debug(f"Process {self.pid} no longer exists.")
                self.process = None
        except Exception as e:
            logger.warning(f"Failed to reattach to process {self.pid}: {e}")
            self.process = None


class MainChain(ResurrectableProcess):
    def __init__(self, neofs_env: NeoFSEnv):
        self.neofs_env = neofs_env
        self.main_chain_dir = self.neofs_env._generate_temp_dir("main_chain")
        self.cli_config = self.neofs_env._generate_temp_file(
            self.main_chain_dir, extension="yml", prefix="main_chain_cli_config"
        )
        self.neo_go_config = self.neofs_env._generate_temp_file(
            self.main_chain_dir, extension="yml", prefix="main_chain_neo_go_config"
        )
        self.main_chain_config_path = os.getenv(
            "MAINCHAIN_CONFIG_PATH",
            self.neofs_env._generate_temp_file(self.main_chain_dir, extension="yml", prefix="main_chain_config"),
        )
        self.main_chain_boltdb = self.neofs_env._generate_temp_file(
            self.main_chain_dir, extension="db", prefix="main_chain_bolt_db"
        )
        self.rpc_address = f"{self.neofs_env.domain}:{NeoFSEnv.get_available_port()}"
        self.p2p_address = f"{self.neofs_env.domain}:{NeoFSEnv.get_available_port()}"
        self.pprof_address = f"{self.neofs_env.domain}:{NeoFSEnv.get_available_port()}"
        self.prometheus_address = f"{self.neofs_env.domain}:{NeoFSEnv.get_available_port()}"
        self.wallet_dir = self.neofs_env._generate_temp_dir(prefix="mainchain_wallet")
        self.wallet = None
        self.stdout = "Not initialized"
        self.stderr = "Not initialized"
        self.process = None
        self.pid = None
        self.neofs_contract_address = None
        self.neofs_contract_hash = None

    def __str__(self):
        return f"""
            Main Chain:
            - Config path: {self.main_chain_config_path}
            - BoltDB path: {self.main_chain_boltdb}
            - RPC address: {self.rpc_address}
            - P2P address: {self.p2p_address}
            - Pprof address: {self.pprof_address}
            - Prometheus address: {self.prometheus_address}
            - STDOUT: {self.stdout}
            - STDERR: {self.stderr}
        """

    @allure.step("Start Main Chain")
    def start(self, wait_until_ready=True):
        if self.process is not None:
            raise RuntimeError("This main chain instance has already been started")

        self.wallet = self.neofs_env.generate_alphabet_wallets(alphabet_wallets_dir=self.wallet_dir)[0]

        standby_committee = wallet_utils.get_last_public_key_from_wallet_with_neogo(
            self.neofs_env.neo_go(), self.wallet.path
        )

        ir_alphabet_pubkey_from_neogo = wallet_utils.get_last_public_key_from_wallet_with_neogo(
            self.neofs_env.neo_go(), self.neofs_env.inner_ring_nodes[-1].alphabet_wallet.path
        )

        if len(self.neofs_env.inner_ring_nodes) > 1:
            ir_public_keys = ir_alphabet_pubkey_from_neogo.splitlines()
        else:
            ir_public_keys = [ir_alphabet_pubkey_from_neogo]

        logger.debug(f"Generating main chain config at: {self.main_chain_config_path}")
        main_chain_config_template = "main_chain.yaml"

        if not os.getenv("MAINCHAIN_CONFIG_PATH", None):
            NeoFSEnv.generate_config_file(
                config_template=main_chain_config_template,
                config_path=self.main_chain_config_path,
                custom=Path(main_chain_config_template).is_file(),
                wallet=self.wallet,
                standby_committee=standby_committee,
                ir_public_keys=ir_public_keys,
                main_chain_boltdb=self.main_chain_boltdb,
                p2p_address=self.p2p_address,
                rpc_address=self.rpc_address,
                sn_addresses=[sn.endpoint for sn in self.neofs_env.storage_nodes],
                pprof_address=self.pprof_address,
                prometheus_address=self.prometheus_address,
            )
        logger.debug(f"Generating CLI config at: {self.cli_config}")
        NeoFSEnv.generate_config_file(config_template="cli_cfg.yaml", config_path=self.cli_config, wallet=self.wallet)
        logger.debug(f"Generating NEO GO config at: {self.neo_go_config}")
        NeoFSEnv.generate_config_file(
            config_template="neo_go_cfg.yaml", config_path=self.neo_go_config, wallet=self.wallet
        )
        self._launch_process()
        logger.log(ENV, f"Launched Main Chain:{self}")
        if wait_until_ready:
            logger.debug("Wait until Main Chain is READY")
            self._wait_until_ready()

    def _launch_process(self):
        self.stdout = self.neofs_env._generate_temp_file(self.main_chain_dir, prefix="main_chain_stdout")
        self.stderr = self.neofs_env._generate_temp_file(self.main_chain_dir, prefix="main_chain_stderr")
        stdout_fp = open(self.stdout, "w")
        stderr_fp = open(self.stderr, "w")
        self.process = subprocess.Popen(
            [self.neofs_env.neo_go_path, "node", "--config-file", self.main_chain_config_path, "--debug"],
            stdout=stdout_fp,
            stderr=stderr_fp,
        )
        self.pid = self.process.pid

    @retry(wait=wait_fixed(1), stop=stop_after_attempt(500), reraise=True)
    def _wait_until_ready(self):
        result = self.neofs_env.neo_go().query.height(rpc_endpoint=f"http://{self.rpc_address}")
        logger.debug("WAIT UNTIL MAIN CHAIN IS READY:")
        logger.debug(result.stdout)
        logger.debug(result.stderr)


class InnerRing(ResurrectableProcess):
    def __init__(
        self,
        neofs_env: NeoFSEnv,
        ir_number: int,
        chain_meta_data=True,
        sn_validator_url=None,
        allow_ec=True,
        secret_sharing: bool = False,
    ):
        self.neofs_env = neofs_env
        self.ir_number = ir_number
        self.inner_ring_dir = self.neofs_env._generate_temp_dir("inner_ring")
        self.network_config = self.neofs_env._generate_temp_file(
            self.inner_ring_dir, extension="yml", prefix="ir_network_config"
        )
        self.cli_config = self.neofs_env._generate_temp_file(
            self.inner_ring_dir, extension="yml", prefix="ir_cli_config"
        )
        self.alphabet_wallet = None
        self.ir_node_config_path = os.getenv(
            f"IR{self.ir_number}_CONFIG_PATH",
            self.neofs_env._generate_temp_file(self.inner_ring_dir, extension="yml", prefix="ir_node_config"),
        )
        self.ir_storage_path = self.neofs_env._generate_temp_file(
            self.inner_ring_dir, extension="db", prefix="ir_storage"
        )
        self.endpoint = f"{self.neofs_env.domain}:{NeoFSEnv.get_available_port()}"
        self.p2p_address = f"{self.neofs_env.domain}:{NeoFSEnv.get_available_port()}"
        self.control_endpoint = f"{self.neofs_env.domain}:{NeoFSEnv.get_available_port()}"
        self.pprof_address = f"{self.neofs_env.domain}:{NeoFSEnv.get_available_port()}"
        self.prometheus_address = f"{self.neofs_env.domain}:{NeoFSEnv.get_available_port()}"
        self.ir_state_file = self.neofs_env._generate_temp_file(self.inner_ring_dir, prefix="ir_state_file")
        self.chain_meta_data = chain_meta_data
        self.chain_metadata_seed_port = NeoFSEnv.get_available_port()
        self.chain_metadata_p2p_port = self.chain_metadata_seed_port
        self.chain_metadata_rpc_port = NeoFSEnv.get_available_port()
        self.sn_validator_url = sn_validator_url
        self.allow_ec = allow_ec
        self.secret_sharing = secret_sharing
        self._with_main_chain = False
        self._fschain_autodeploy = True
        self._pub_keys_of_existing_ir_nodes = None
        self._seed_node_addresses_of_existing_ir_nodes = None
        self.stdout = "Not initialized"
        self.stderr = "Not initialized"
        self.process = None
        self.pid = None

    def __str__(self):
        return f"""
            Inner Ring:
            - Alphabet wallet: {self.alphabet_wallet}
            - IR Config path: {self.ir_node_config_path}
            - Endpoint: {self.endpoint}
            - Control endpoint: {self.control_endpoint}
            - P2P address: {self.p2p_address}
            - Pprof address: {self.pprof_address}
            - Prometheus address: {self.prometheus_address}
            - IR State file path: {self.ir_state_file}
            - STDOUT: {self.stdout}
            - STDERR: {self.stderr}
        """

    def generate_network_config(self):
        logger.debug(f"Generating network config at: {self.network_config}")

        network_config_template = "network.yaml"

        NeoFSEnv.generate_config_file(
            config_template=network_config_template,
            config_path=self.network_config,
            custom=Path(network_config_template).is_file(),
            fschain_endpoint=self.endpoint,
            alphabet_wallets_path=self.neofs_env.alphabet_wallets_dir,
            default_password=self.neofs_env.default_password,
        )

    def generate_cli_config(self):
        logger.debug(f"Generating CLI config at: {self.cli_config}")
        NeoFSEnv.generate_config_file(
            config_template="cli_cfg.yaml", config_path=self.cli_config, wallet=self.alphabet_wallet
        )

    @allure.step("Start Inner Ring node")
    def start(
        self,
        wait_until_ready=True,
        with_main_chain=False,
        pub_keys_of_existing_ir_nodes=None,
        seed_node_addresses_of_existing_ir_nodes=None,
        fschain_autodeploy=True,
    ):
        if self.process is not None:
            raise RuntimeError("This inner ring node instance has already been started")
        self._with_main_chain = with_main_chain
        self._fschain_autodeploy = fschain_autodeploy
        self._pub_keys_of_existing_ir_nodes = pub_keys_of_existing_ir_nodes
        self._seed_node_addresses_of_existing_ir_nodes = seed_node_addresses_of_existing_ir_nodes
        logger.debug(f"Generating IR config at: {self.ir_node_config_path}")
        ir_config_template = "ir.yaml"

        if not pub_keys_of_existing_ir_nodes:
            pub_keys_of_existing_ir_nodes = [
                wallet_utils.get_last_public_key_from_wallet(
                    ir_node.alphabet_wallet.path, ir_node.alphabet_wallet.password
                )
                for ir_node in self.neofs_env.inner_ring_nodes
            ]

        if not seed_node_addresses_of_existing_ir_nodes:
            seed_node_addresses_of_existing_ir_nodes = [
                ir_node.p2p_address for ir_node in self.neofs_env.inner_ring_nodes
            ]

        if not os.getenv(f"IR{self.ir_number}_CONFIG_PATH", None):
            NeoFSEnv.generate_config_file(
                config_template=ir_config_template,
                config_path=self.ir_node_config_path,
                custom=Path(ir_config_template).is_file(),
                wallet=self.alphabet_wallet,
                public_keys=pub_keys_of_existing_ir_nodes,
                ir_storage_path=self.ir_storage_path,
                seed_nodes_addresses=seed_node_addresses_of_existing_ir_nodes,
                rpc_address=self.endpoint,
                p2p_address=self.p2p_address,
                grpc_address=self.control_endpoint,
                ir_state_file=self.ir_state_file,
                peers_min_number=int(
                    len(self.neofs_env.inner_ring_nodes) - (len(self.neofs_env.inner_ring_nodes) - 1) / 3 - 1
                ),
                set_roles_in_genesis=str(False if len(self.neofs_env.inner_ring_nodes) == 1 else True).lower(),
                fschain_autodeploy=f"{not fschain_autodeploy}".lower(),
                control_public_key=wallet_utils.get_last_public_key_from_wallet(
                    self.alphabet_wallet.path, self.alphabet_wallet.password
                ),
                with_main_chain=f"{with_main_chain}".lower(),
                main_chain_rpc="localhost:1234" if not with_main_chain else self.neofs_env.main_chain.rpc_address,
                neofs_contract_hash="123" if not with_main_chain else self.neofs_env.main_chain.neofs_contract_hash,
                pprof_address=self.pprof_address,
                prometheus_address=self.prometheus_address,
                chain_meta_data=self.chain_meta_data,
                chain_metadata_seed_port=self.chain_metadata_seed_port,
                chain_metadata_p2p_port=self.chain_metadata_p2p_port,
                chain_metadata_rpc_port=self.chain_metadata_rpc_port,
                sn_validator_url=self.sn_validator_url,
                allow_ec=self.allow_ec,
                secret_sharing=self.secret_sharing,
            )
        self._launch_process()
        logger.log(ENV, f"Launched Inner Ring Node:{self}")
        if wait_until_ready:
            logger.debug("Wait until IR is READY")
            self._wait_until_ready()

    def stop(self, expect_graceful: bool = False) -> None:
        with allure.step(f"Stop IR: {self.pid=}; {self.endpoint=}; {self.stderr=}"):
            if self.process:
                terminated_by_sigterm = terminate_process(self.process)
                self.process = None
                self.pid = None
                if expect_graceful:
                    assert terminated_by_sigterm, (
                        "Inner Ring node was not stopped by SIGTERM within timeout; it had to be force-killed with SIGKILL"
                    )
            else:
                raise RuntimeError("Inner Ring node has been already stopped")

    @allure.step("Restart Inner Ring node")
    def restart(
        self,
        secret_sharing: Optional[bool] = None,
        wait_until_ready: bool = True,
    ) -> None:
        if (
            secret_sharing is not None
            and secret_sharing != self.secret_sharing
            and os.getenv(f"IR{self.ir_number}_CONFIG_PATH")
        ):
            raise RuntimeError(
                f"Cannot toggle secret_sharing on IR {self.ir_number} while IR{self.ir_number}_CONFIG_PATH is set"
            )
        if self.process is not None:
            self.stop()
        if secret_sharing is not None:
            self.secret_sharing = secret_sharing
        self.start(
            wait_until_ready=wait_until_ready,
            with_main_chain=self._with_main_chain,
            pub_keys_of_existing_ir_nodes=self._pub_keys_of_existing_ir_nodes,
            seed_node_addresses_of_existing_ir_nodes=self._seed_node_addresses_of_existing_ir_nodes,
            fschain_autodeploy=self._fschain_autodeploy,
        )

    def _launch_process(self):
        self.stdout = self.neofs_env._generate_temp_file(self.inner_ring_dir, prefix="ir_stdout")
        self.stderr = self.neofs_env._generate_temp_file(self.inner_ring_dir, prefix="ir_stderr")
        stdout_fp = open(self.stdout, "w")
        stderr_fp = open(self.stderr, "w")
        self.process = subprocess.Popen(
            [self.neofs_env.neofs_ir_path, "--config", self.ir_node_config_path],
            stdout=stdout_fp,
            stderr=stderr_fp,
        )
        self.pid = self.process.pid

    @retry(wait=wait_fixed(1), stop=stop_after_attempt(200), reraise=True)
    def _wait_until_ready(self):
        neofs_cli = self.neofs_env.neofs_cli(self.cli_config)
        result = neofs_cli.control.healthcheck(endpoint=self.control_endpoint, post_data="--ir")
        assert "READY" in result.stdout


class Shard:
    def __init__(self, neofs_env: NeoFSEnv, sn_dir: str, gc_remover_batch_size=200, gc_sleep_interval=STORAGE_GC_TIME):
        self.metabase_path = neofs_env._generate_temp_file(sn_dir, prefix="shard_metabase")
        self.fstree_path = neofs_env._generate_temp_dir(prefix="shards/shard_fstree")
        self.pilorama_path = neofs_env._generate_temp_file(sn_dir, prefix="shard_pilorama")
        self.wc_path = neofs_env._generate_temp_dir(prefix="shards/shard_wc")
        self.gc_remover_batch_size = gc_remover_batch_size
        self.gc_sleep_interval = gc_sleep_interval


class StorageNode(ResurrectableProcess):
    def __init__(
        self,
        neofs_env: NeoFSEnv,
        sn_number: int,
        writecache=False,
        node_attrs: Optional[list] = None,
        attrs: Optional[dict] = None,
        fschain_endpoints: Optional[list] = None,
        shards_count=2,
        gc_remover_batch_size=200,
        gc_sleep_interval=STORAGE_GC_TIME,
        replication_cooldown="10s",
        disable_post_initial_queue=False,
        object_batch_size=None,
        with_tls=False,
    ):
        self.neofs_env = neofs_env
        self.sn_dir = self.neofs_env._generate_temp_dir(prefix=f"sn_{sn_number}")
        self.wallet = NodeWallet(
            path=self.neofs_env._generate_temp_file(self.sn_dir, prefix=f"sn_{sn_number}_wallet"),
            address="",
            password=self.neofs_env.default_password,
        )
        self.cli_config = self.neofs_env._generate_temp_file(
            self.sn_dir, extension="yml", prefix=f"sn_{sn_number}_cli_config"
        )
        self.storage_node_config_path = os.getenv(
            f"SN{sn_number}_CONFIG_PATH",
            self.neofs_env._generate_temp_file(self.sn_dir, extension="yml", prefix=f"sn_{sn_number}_config"),
        )
        self.state_file = self.neofs_env._generate_temp_file(self.sn_dir, prefix=f"sn_{sn_number}_state")
        self.shards = [
            Shard(
                neofs_env, self.sn_dir, gc_remover_batch_size=gc_remover_batch_size, gc_sleep_interval=gc_sleep_interval
            )
            for _ in range(shards_count)
        ]
        self.endpoint = f"{self.neofs_env.domain}:{NeoFSEnv.get_available_port()}"
        self.control_endpoint = f"{self.neofs_env.domain}:{NeoFSEnv.get_available_port()}"
        self.pprof_address = f"{self.neofs_env.domain}:{NeoFSEnv.get_available_port()}"
        self.prometheus_address = f"{self.neofs_env.domain}:{NeoFSEnv.get_available_port()}"
        self.metadata_path = self.neofs_env._generate_temp_dir(prefix=f"sn_{sn_number}_metadata")
        self.metadata_seed_port = self.neofs_env.inner_ring_nodes[0].chain_metadata_seed_port
        self.metadata_p2p_address = f"{self.neofs_env.domain}:{NeoFSEnv.get_available_port()}"
        self.metadata_rpc_address = f"{self.neofs_env.domain}:{NeoFSEnv.get_available_port()}"
        self.fschain_endpoints = fschain_endpoints
        self.stdout = "Not initialized"
        self.stderr = "Not initialized"
        self.sn_number = sn_number
        self.process = None
        self.pid = None
        self.attrs = {}
        self.node_attrs = node_attrs
        self.writecache = writecache
        self.replication_cooldown = replication_cooldown
        self.disable_post_initial_queue = disable_post_initial_queue
        self.object_batch_size = object_batch_size
        self.tls_enabled = with_tls
        self.tls_cert_path = None
        self.tls_endpoint = f"{self.neofs_env.domain}:{NeoFSEnv.get_available_port()}" if with_tls else None
        if attrs:
            self.attrs.update(attrs)

    @property
    def rpc_endpoint(self):
        return self.endpoint

    @property
    def tls_rpc_endpoint(self):
        if self.tls_enabled:
            return f"grpcs://{self.tls_endpoint}"
        return None

    @property
    def netmap_endpoint(self):
        if self.tls_enabled:
            return f"grpcs://{self.tls_endpoint}"
        return self.endpoint

    def __str__(self):
        return f"""
            Storage node:
            - Endpoint: {self.endpoint}
            - TLS endpoint: {self.tls_endpoint}
            - Control endpoint: {self.control_endpoint}
            - Pprof address: {self.pprof_address}
            - Prometheus address: {self.prometheus_address}
            - Metadata seed port: {self.metadata_seed_port}
            - Metadata p2p address: {self.metadata_p2p_address}
            - Metadata rpc address: {self.metadata_rpc_address}
            - Attributes: {self.attrs}
            - Process ID: {self.pid}
            - STDOUT: {self.stdout}
            - STDERR: {self.stderr}
        """

    def get_config_template(self):
        return "sn.yaml"

    def _generate_tls_cert(self):
        self.tls_cert_path = self.neofs_env._generate_temp_file(
            self.sn_dir, extension="crt", prefix=f"sn_{self.sn_number}_tls_cert"
        )
        self.neofs_env.generate_node_tls_cert(self.wallet, self.tls_cert_path)

    @allure.step("Start storage node")
    def start(self, fresh=True, prepared_wallet: Optional[NodeWallet] = None, wait_until_ready=True):
        if self.process is not None or self.pid is not None:
            raise RuntimeError(f"This storage node instance has already been started \n{self}")
        if fresh:
            logger.debug("Generating wallet for storage node")
            if prepared_wallet:
                self.wallet = prepared_wallet
            else:
                self.neofs_env.generate_storage_wallet(self.wallet, label=f"sn{self.sn_number}")
            if self.tls_enabled:
                self._generate_tls_cert()
            logger.debug(f"Generating config for storage node at {self.storage_node_config_path}")

            if not os.getenv(f"SN{self.sn_number}_CONFIG_PATH", None):
                sn_config_template = self.get_config_template()

                NeoFSEnv.generate_config_file(
                    config_template=sn_config_template,
                    config_path=self.storage_node_config_path,
                    custom=Path(sn_config_template).is_file(),
                    fschain_endpoints=[self.neofs_env.fschain_rpc]
                    if self.fschain_endpoints is None
                    else self.fschain_endpoints,
                    shards=self.shards,
                    writecache=self.writecache,
                    wallet=self.wallet,
                    state_file=self.state_file,
                    pprof_address=self.pprof_address,
                    prometheus_address=self.prometheus_address,
                    attrs=self.node_attrs,
                    metadata_path=self.metadata_path,
                    metadata_seed_port=self.metadata_seed_port,
                    metadata_p2p_address=self.metadata_p2p_address,
                    metadata_rpc_address=self.metadata_rpc_address,
                    replication_cooldown=self.replication_cooldown,
                    disable_post_initial_queue=self.disable_post_initial_queue,
                    object_batch_size=self.object_batch_size,
                    tls_enabled=self.tls_enabled,
                    grpc_endpoint=self.endpoint,
                    tls_grpc_endpoint=self.tls_endpoint,
                    tls_cert_path=self.tls_cert_path,
                )
            logger.debug(f"Generating cli config for storage node at: {self.cli_config}")
            NeoFSEnv.generate_config_file(
                config_template="cli_cfg.yaml", config_path=self.cli_config, wallet=self.wallet
            )
        self._launch_process()
        logger.log(ENV, f"Launched Storage Node:{self}")
        if wait_until_ready:
            logger.debug("Wait until storage node is READY")
            self._wait_until_ready()
        allure.attach(str(self), f"sn_{self.sn_number}", allure.attachment_type.TEXT, ".txt")

    def stop(self, expect_graceful=False):
        with allure.step(f"Stop SN: {self.pid=}; {self.endpoint=}; {self.stderr=}"):
            if self.process:
                terminated_by_sigterm = terminate_process(self.process)
                self.process = None
                self.pid = None
                with allure.step("Wait until storage node is not ready"):
                    self._wait_until_not_ready()
                if expect_graceful:
                    assert terminated_by_sigterm, (
                        "Storage node was not stopped by SIGTERM within timeout; it had to be force-killed with SIGKILL"
                    )
            else:
                AssertionError("Storage node has been already stopped")

    def kill(self, wait_until_not_ready=True):
        with allure.step(f"Kill SN: {self.endpoint}; {self.stderr}"):
            if self.process:
                self.process.kill()
                self.process = None
                self.pid = None
                if wait_until_not_ready:
                    with allure.step("Wait until storage node is not ready"):
                        self._wait_until_not_ready()
            else:
                AssertionError("Storage node has been already killed")

    @allure.step("Delete storage node data")
    def delete_data(self):
        self.stop()
        for shard in self.shards:
            os.remove(shard.metabase_path)
            shutil.rmtree(shard.fstree_path, ignore_errors=True)
            os.remove(shard.pilorama_path)
            shutil.rmtree(shard.wc_path, ignore_errors=True)
        os.remove(self.state_file)
        self.shards = [Shard(self.neofs_env, self.sn_dir), Shard(self.neofs_env, self.sn_dir)]

        if not os.getenv(f"SN{self.sn_number}_CONFIG_PATH", None):
            sn_config_template = self.get_config_template()

            NeoFSEnv.generate_config_file(
                config_template=sn_config_template,
                config_path=self.storage_node_config_path,
                custom=Path(sn_config_template).is_file(),
                fschain_endpoints=[self.neofs_env.fschain_rpc]
                if self.fschain_endpoints is None
                else self.fschain_endpoints,
                shards=self.shards,
                writecache=self.writecache,
                wallet=self.wallet,
                state_file=self.state_file,
                pprof_address=self.pprof_address,
                prometheus_address=self.prometheus_address,
                attrs=self.node_attrs,
                metadata_path=self.metadata_path,
                metadata_seed_port=self.metadata_seed_port,
                metadata_p2p_address=self.metadata_p2p_address,
                metadata_rpc_address=self.metadata_rpc_address,
                replication_cooldown=self.replication_cooldown,
                disable_post_initial_queue=self.disable_post_initial_queue,
                object_batch_size=self.object_batch_size,
                tls_enabled=self.tls_enabled,
                grpc_endpoint=self.endpoint,
                tls_grpc_endpoint=self.tls_endpoint,
                tls_cert_path=self.tls_cert_path,
            )
        time.sleep(1)

    @allure.step("Delete storage node metadata")
    def delete_metadata(self):
        self.stop()
        for shard in self.shards:
            os.remove(shard.metabase_path)
            shard.metabase_path = self.neofs_env._generate_temp_file(self.sn_dir, prefix="shard_metabase")

        if not os.getenv(f"SN{self.sn_number}_CONFIG_PATH", None):
            sn_config_template = self.get_config_template()

            NeoFSEnv.generate_config_file(
                config_template=sn_config_template,
                config_path=self.storage_node_config_path,
                custom=Path(sn_config_template).is_file(),
                fschain_endpoints=[self.neofs_env.fschain_rpc]
                if self.fschain_endpoints is None
                else self.fschain_endpoints,
                shards=self.shards,
                writecache=self.writecache,
                wallet=self.wallet,
                state_file=self.state_file,
                pprof_address=self.pprof_address,
                prometheus_address=self.prometheus_address,
                attrs=self.node_attrs,
                metadata_path=self.metadata_path,
                metadata_seed_port=self.metadata_seed_port,
                metadata_p2p_address=self.metadata_p2p_address,
                metadata_rpc_address=self.metadata_rpc_address,
                replication_cooldown=self.replication_cooldown,
                disable_post_initial_queue=self.disable_post_initial_queue,
                object_batch_size=self.object_batch_size,
                tls_enabled=self.tls_enabled,
                grpc_endpoint=self.endpoint,
                tls_grpc_endpoint=self.tls_endpoint,
                tls_cert_path=self.tls_cert_path,
            )
        time.sleep(1)

    @allure.step("Set metabase resync")
    def set_metabase_resync(self, resync_state: bool):
        self.stop()
        for shard in self.shards:
            self.neofs_env.neofs_lens().meta.resync(shard.fstree_path, shard.metabase_path)
        self.start(fresh=False)

    def _launch_process(self):
        self.stdout = self.neofs_env._generate_temp_file(self.sn_dir, prefix=f"sn_{self.sn_number}_stdout")
        self.stderr = self.neofs_env._generate_temp_file(self.sn_dir, prefix=f"sn_{self.sn_number}_stderr")
        stdout_fp = open(self.stdout, "w")
        stderr_fp = open(self.stderr, "w")
        env_dict = {
            "NEOFS_NODE_WALLET_PATH": self.wallet.path,
            "NEOFS_NODE_WALLET_PASSWORD": self.wallet.password,
            "NEOFS_NODE_ADDRESSES": self.netmap_endpoint,
            "NEOFS_CONTROL_GRPC_ENDPOINT": self.control_endpoint,
        }
        if not self.tls_enabled:
            env_dict["NEOFS_GRPC_0_ENDPOINT"] = self.endpoint
        if self.neofs_env.tls_ca_bundle_path:
            env_dict["SSL_CERT_FILE"] = str(self.neofs_env.tls_ca_bundle_path)
        env_dict.update(self.attrs)
        self.process = subprocess.Popen(
            [self.neofs_env.neofs_node_path, "--config", self.storage_node_config_path],
            stdout=stdout_fp,
            stderr=stderr_fp,
            env=env_dict,
        )
        self.pid = self.process.pid

    @retry(wait=wait_fixed(1), stop=stop_after_attempt(200), reraise=True)
    def _wait_until_ready(self):
        neofs_cli = self.neofs_env.neofs_cli(self.cli_config)
        result = neofs_cli.control.healthcheck(endpoint=self.control_endpoint)
        assert "Health status: READY" in result.stdout, "Health is not ready"
        assert "Network status: ONLINE" in result.stdout, "Network is not online"

    @retry(wait=wait_fixed(1), stop=stop_after_attempt(150), reraise=True)
    def _wait_until_not_ready(self):
        neofs_cli = self.neofs_env.neofs_cli(self.cli_config)
        try:
            result = neofs_cli.control.healthcheck(endpoint=self.control_endpoint)
        except Exception as e:
            with allure.step(f"Exception caught: {e}, node is not ready"):
                time.sleep(2)
                return
        assert "Health status: READY" not in result.stdout, "Health is ready"
        assert "Network status: ONLINE" not in result.stdout, "Network is online"


class S3_GW(ResurrectableProcess):
    def __init__(
        self,
        neofs_env: NeoFSEnv,
        internal_slicer=False,
        peer_addresses: Optional[list[str]] = None,
        peers_from_netmap: bool = False,
    ):
        self.neofs_env = neofs_env
        self.peer_addresses = peer_addresses
        self.peers_from_netmap = peers_from_netmap
        self.s3_gw_dir = self.neofs_env._generate_temp_dir("s3-gw")
        self.config_path = os.getenv(
            "S3_GW_CONFIG_PATH",
            self.neofs_env._generate_temp_file(self.s3_gw_dir, extension="yml", prefix="s3gw_config"),
        )
        self.wallet = NodeWallet(
            path=self.neofs_env._generate_temp_file(self.s3_gw_dir, prefix="s3gw_wallet"),
            address="",
            password=self.neofs_env.default_password,
        )
        self.endpoint = f"{self.neofs_env.domain}:{NeoFSEnv.get_available_port()}"
        self.pprof_address = f"{self.neofs_env.domain}:{NeoFSEnv.get_available_port()}"
        self.prometheus_address = f"{self.neofs_env.domain}:{NeoFSEnv.get_available_port()}"
        self.tls_cert_path = self.neofs_env._generate_temp_file(self.s3_gw_dir, prefix="s3gw_tls_cert")
        self.tls_key_path = self.neofs_env._generate_temp_file(self.s3_gw_dir, prefix="s3gw_tls_key")
        self.stdout = "Not initialized"
        self.stderr = "Not initialized"
        self.tls_enabled = True
        self.process = None
        self.pid = None
        self.internal_slicer = internal_slicer

    def __str__(self):
        return f"""
            S3 Gateway:
            - Endpoint: {self.endpoint}
            - Pprof address: {self.pprof_address}
            - Prometheus address: {self.prometheus_address}
            - S3 GW Config path: {self.config_path}
            - STDOUT: {self.stdout}
            - STDERR: {self.stderr}
        """

    def start(self, fresh=True):
        if self.process is not None:
            raise RuntimeError(f"This s3 gw instance has already been started:\n{self}")
        if fresh:
            self.neofs_env.generate_storage_wallet(self.wallet, label="s3")
        logger.debug(f"Generating config for s3 gw at {self.config_path}")
        self._generate_config()
        self._launch_process()
        logger.log(ENV, f"Launched S3 GW:{self}")
        try:
            self._wait_until_ready()
        except Exception as e:
            allure.attach.file(self.stderr, name="s3 gw stderr", extension="txt")
            allure.attach.file(self.stdout, name="s3 gw stdout", extension="txt")
            allure.attach.file(self.config_path, name="s3 gw config", extension="txt")
            raise e

    @allure.step("Stop s3 gw")
    def stop(self):
        logger.log(ENV, f"Stopping s3 gw:{self}")
        self.process.terminate()
        terminate_process(self.process)
        self.process = None
        self.pid = None

    @retry(wait=wait_fixed(1), stop=stop_after_attempt(100), reraise=True)
    def _wait_until_ready(self):
        endpoint = f"https://{self.endpoint}" if self.tls_enabled else f"http://{self.endpoint}"
        resp = requests.get(endpoint, verify=False, timeout=DEFAULT_REST_OPERATION_TIMEOUT)
        assert resp.status_code == 200

    def _generate_config(self):
        if os.getenv("S3_GW_CONFIG_PATH", None):
            return
        tls_crt_template = files("neofs_testlib.env.templates").joinpath("tls.crt").read_text()
        with open(self.tls_cert_path, mode="w") as fp:
            fp.write(tls_crt_template)
        tls_key_template = files("neofs_testlib.env.templates").joinpath("tls.key").read_text()
        with open(self.tls_key_path, mode="w") as fp:
            fp.write(tls_key_template)

        s3_config_template = "s3.yaml"

        S3peer = namedtuple("S3peer", ["address", "priority", "weight"])

        peer_addresses = (
            self.peer_addresses
            if self.peer_addresses is not None
            else [sn.rpc_endpoint for sn in self.neofs_env.storage_nodes]
        )
        peers = [S3peer(address, 1, 1) for address in peer_addresses]

        NeoFSEnv.generate_config_file(
            config_template=s3_config_template,
            config_path=self.config_path,
            custom=Path(s3_config_template).is_file(),
            address=self.endpoint,
            tls_enabled=str(self.tls_enabled).lower(),
            cert_file_path=self.tls_cert_path,
            key_file_path=self.tls_key_path,
            wallet=self.wallet,
            fschain_endpoint=self.neofs_env.fschain_rpc,
            peers=peers,
            tree_service_endpoint=self.neofs_env.storage_nodes[0].endpoint,
            listen_domain=self.neofs_env.domain,
            pprof_address=self.pprof_address,
            prometheus_address=self.prometheus_address,
            internal_slicer=self.internal_slicer,
            peers_from_netmap=str(self.peers_from_netmap).lower(),
        )

    def _launch_process(self):
        self.stdout = self.neofs_env._generate_temp_file(self.s3_gw_dir, prefix="s3gw_stdout")
        self.stderr = self.neofs_env._generate_temp_file(self.s3_gw_dir, prefix="s3gw_stderr")
        stdout_fp = open(self.stdout, "w")
        stderr_fp = open(self.stderr, "w")

        self.process = subprocess.Popen(
            [self.neofs_env.neofs_s3_gw_path, "--config", self.config_path],
            stdout=stdout_fp,
            stderr=stderr_fp,
        )
        self.pid = self.process.pid


class REST_GW(ResurrectableProcess):
    def __init__(
        self, neofs_env: NeoFSEnv, default_timestamp: bool = False, peer_addresses: Optional[list[str]] = None
    ):
        self.neofs_env = neofs_env
        self.peer_addresses = peer_addresses
        self.rest_gw_dir = self.neofs_env._generate_temp_dir("rest-gw")
        self.config_path = os.getenv(
            "REST_GW_CONFIG_PATH",
            self.neofs_env._generate_temp_file(self.rest_gw_dir, extension="yml", prefix="rest_gw_config"),
        )
        self.wallet = NodeWallet(
            path=self.neofs_env._generate_temp_file(self.rest_gw_dir, prefix="rest_gw_wallet"),
            address="",
            password=self.neofs_env.default_password,
        )
        self.endpoint = f"{self.neofs_env.domain}:{NeoFSEnv.get_available_port()}"
        self.pprof_address = f"{self.neofs_env.domain}:{NeoFSEnv.get_available_port()}"
        self.prometheus_address = f"{self.neofs_env.domain}:{NeoFSEnv.get_available_port()}"
        self.default_timestamp = default_timestamp
        self.stdout = "Not initialized"
        self.stderr = "Not initialized"
        self.process = None
        self.pid = None

    def __str__(self):
        return f"""
            REST Gateway:
            - Endpoint: {self.endpoint}
            - Pprof address: {self.pprof_address}
            - Prometheus address: {self.prometheus_address}
            - REST GW Config path: {self.config_path}
            - STDOUT: {self.stdout}
            - STDERR: {self.stderr}
        """

    def start(self, fresh=True):
        if self.process is not None:
            raise RuntimeError(f"This rest gw instance has already been started:\n{self}")
        if fresh:
            self.neofs_env.generate_storage_wallet(self.wallet, label="rest")
        logger.debug(f"Generating config for rest gw at {self.config_path}")
        self._generate_config()
        self._launch_process()
        logger.log(ENV, f"Launched REST GW:{self}")
        try:
            self._wait_until_ready()
        except Exception as e:
            allure.attach.file(self.stderr, name="rest gw stderr", extension="txt")
            allure.attach.file(self.stdout, name="rest gw stdout", extension="txt")
            allure.attach.file(self.config_path, name="rest gw config", extension="txt")
            raise e

    @allure.step("Stop rest gw")
    def stop(self):
        logger.log(ENV, f"Stopping rest gw:{self}")
        self.process.terminate()
        terminate_process(self.process)
        self.process = None
        self.pid = None

    @retry(wait=wait_fixed(1), stop=stop_after_attempt(100), reraise=True)
    def _wait_until_ready(self):
        endpoint = f"http://{self.endpoint}"
        resp = requests.get(endpoint, verify=False, timeout=DEFAULT_REST_OPERATION_TIMEOUT)
        assert resp.status_code == 200

    def _generate_config(self):
        if os.getenv("REST_GW_CONFIG_PATH", None):
            return

        rest_config_template = "rest.yaml"

        peer_addresses = (
            self.peer_addresses
            if self.peer_addresses is not None
            else [sn.rpc_endpoint for sn in self.neofs_env.storage_nodes]
        )
        peers = [{"address": address, "priority": 1, "weight": 1} for address in peer_addresses]

        NeoFSEnv.generate_config_file(
            config_template=rest_config_template,
            config_path=self.config_path,
            custom=Path(rest_config_template).is_file(),
            address=self.endpoint,
            wallet=self.wallet,
            pprof_address=self.pprof_address,
            metrics_address=self.prometheus_address,
            default_timestamp=self.default_timestamp,
            peers=peers,
        )

    def _launch_process(self):
        self.stdout = self.neofs_env._generate_temp_file(self.rest_gw_dir, prefix="rest_gw_stdout")
        self.stderr = self.neofs_env._generate_temp_file(self.rest_gw_dir, prefix="rest_gw_stderr")
        stdout_fp = open(self.stdout, "w")
        stderr_fp = open(self.stderr, "w")

        self.process = subprocess.Popen(
            [self.neofs_env.neofs_rest_gw_path, "--config", self.config_path],
            stdout=stdout_fp,
            stderr=stderr_fp,
        )
        self.pid = self.process.pid


class XK6:
    def __init__(self, neofs_env: NeoFSEnv):
        self.neofs_env = neofs_env
        self.xk6_dir = os.getenv("XK6_DIR", "../xk6-neofs")
        self.wallet = NodeWallet(
            path=neofs_env._generate_temp_file(self.xk6_dir, prefix="xk6_wallet"),
            address="",
            password=self.neofs_env.default_password,
        )
        self.neofs_env.generate_storage_wallet(self.wallet, label="xk6")
        self.config = neofs_env.generate_cli_config(self.wallet)

    def _preset_python(self) -> str:
        venv_python = os.path.join(self.xk6_dir, ".venv", "bin", "python")
        if not os.path.exists(venv_python):
            result = self.neofs_env.shell.exec(f"make -C {self.xk6_dir} install_preset")
            assert not result.return_code, "Failed to install xk6 preset Python dependencies"
            assert os.path.exists(venv_python), f"xk6 preset venv python not found: {venv_python}"
        return venv_python

    @allure.step("Run K6 Loader")
    def run(
        self,
        endpoints: list[str],
        out="grpc.json",
        duration=30,
        write_obj_size=8192,
        readers=2,
        writers=2,
        registry_file="registry.bolt",
        scenario="grpc.js",
    ):
        if not os.path.exists(self.xk6_dir):
            raise RuntimeError("Invalid xk6 directory")
        command = (
            f"{self.xk6_dir}/xk6-neofs "
            f"run "
            f"-e DURATION={duration} "
            f"-e WRITE_OBJ_SIZE={write_obj_size} "
            f"-e READERS={readers} "
            f"-e WRITERS={writers} "
            f"-e REGISTRY_FILE={registry_file} "
            f"-e GRPC_ENDPOINTS={endpoints[0]} "
            f"-e PREGEN_JSON={out} "
            f"{self.xk6_dir}/scenarios/{scenario} "
        )
        result = self.neofs_env.shell.exec(command)
        assert not result.return_code, "RC after k6 load is not zero"
        assert "neofs_obj_get_fails" not in result.stdout, "some GET requests failed, see logs"
        assert "neofs_obj_put_fails" not in result.stdout, "some PUT requests failed, see logs"

    @allure.step("Prepare containers and objects for k6 load run")
    def prepare(
        self,
        endpoints: list[str],
        size=1024,
        containers=1,
        out="grpc.json",
        preload_obj=100,
        policy="REP 2 IN X CBF 1 SELECT 2 FROM * AS X",
        workers=2,
    ):
        if not os.path.exists(self.xk6_dir):
            raise RuntimeError("Invalid xk6 directory")

        command = (
            f"{self._preset_python()} "
            f"{self.xk6_dir}/scenarios/preset/preset_grpc.py "
            f"--size {size}  "
            f"--containers {containers} "
            f"--out {out} "
            f"--endpoint {endpoints[0]} "
            f"--preload_obj {preload_obj} "
            f'--policy "{policy}" '
            f"--wallet {self.wallet.path} "
            f"--config {self.config} "
            f"--workers {workers} "
        )
        result = self.neofs_env.shell.exec(command)
        assert not result.return_code, "RC after k6 prepare script is not zero"
        assert f"Total Containers has been created: {containers}" in result.stdout, (
            "Prepare script didn't create requested containers"
        )
        assert f"Total Objects has been created: {preload_obj}" in result.stdout, (
            "Prepare script didn't create requested objects"
        )

        shutil.copy(out, os.path.join(self.xk6_dir, "scenarios"))
