from importlib.resources import files
from types import SimpleNamespace
from unittest import TestCase

import jinja2
import yaml


class TestInnerRingTemplate(TestCase):
    def _render_ir_config(self, **extra_kwargs) -> tuple[str, dict]:
        params = dict(
            wallet=SimpleNamespace(path="/tmp/wallet.json", address="NV1", password="pass"),
            public_keys=["02" + "11" * 32],
            ir_storage_path="/tmp/ir.db",
            seed_nodes_addresses=["localhost:20333"],
            rpc_address="localhost:30333",
            p2p_address="localhost:20333",
            grpc_address="localhost:8090",
            ir_state_file="/tmp/ir.state",
            peers_min_number=0,
            set_roles_in_genesis="false",
            fschain_autodeploy="false",
            control_public_key="02" + "11" * 32,
            with_main_chain="false",
            main_chain_rpc="localhost:1234",
            neofs_contract_hash="123",
            pprof_address="localhost:6060",
            prometheus_address="localhost:9090",
            chain_meta_data=False,
            chain_metadata_seed_port="20334",
            chain_metadata_p2p_port="20334",
            chain_metadata_rpc_port="30334",
            sn_validator_url=None,
            allow_ec=True,
        )
        params.update(extra_kwargs)
        template_text = files("neofs_testlib.env.templates").joinpath("ir.yaml").read_text()
        raw = jinja2.Environment().from_string(template_text).render(**params)
        return raw, yaml.safe_load(raw)

    def test_ir_template_omits_secret_sharing_by_default(self):
        raw_default, parsed_default = self._render_ir_config()
        self.assertNotIn("secret_sharing", raw_default)
        self.assertNotIn("secret_sharing", parsed_default)

        raw_false, parsed_false = self._render_ir_config(secret_sharing=False)
        self.assertEqual(raw_default, raw_false)
        self.assertNotIn("secret_sharing", parsed_false)

    def test_ir_template_emits_secret_sharing_when_enabled(self):
        _, parsed = self._render_ir_config(secret_sharing=True)
        self.assertEqual(parsed["secret_sharing"], {"enabled": True})
