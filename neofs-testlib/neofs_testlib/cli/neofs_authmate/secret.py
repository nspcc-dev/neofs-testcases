from typing import Optional, Union

from neofs_testlib.cli.cli_command import CliCommand
from neofs_testlib.shell import CommandOptions, CommandResult, InteractiveInput


class NeofsAuthmateSecret(CliCommand):
    def obtain(
        self,
        wallet: Optional[str] = None,
        wallet_password: str = "",
        peer: Optional[str] = None,
        gate_wallet: Optional[str] = None,
        access_key_id: Optional[str] = None,
        address: Optional[str] = None,
        gate_address: Optional[str] = None,
        rpc_endpoint: Optional[str] = None,
        gate_wallet_password: Optional[str] = None,
    ) -> CommandResult:
        """Obtain an S3 secret from an access box.

        Args:
            wallet: Path to the NeoFS wallet (required for legacy object-backed keys).
            wallet_password: Password for interactive wallet decryption prompt.
            peer: Address of NeoFS peer to connect to (required for legacy keys).
            gate_wallet: Path to the gateway wallet.
            access_key_id: Access key id for S3.
            address: Address of the NeoFS wallet account (for legacy keys).
            gate_address: Address of the gateway wallet account.
            rpc_endpoint: Address of FS-chain RPC endpoint to connect to.
            gate_wallet_password: Optional second interactive password when both
                ``wallet`` and ``gate_wallet`` prompt for decryption.

        Returns:
            Command's result.
        """
        params = {
            param: param_value
            for param, param_value in locals().items()
            if param not in ["self", "wallet_password", "gate_wallet_password"]
        }
        if gate_wallet_password is not None:
            return self.shell.exec(
                self._format_command("obtain-secret", **params),
                options=CommandOptions(
                    interactive_inputs=[
                        InteractiveInput(prompt_pattern="assword", input=wallet_password),
                        InteractiveInput(prompt_pattern="assword", input=gate_wallet_password),
                    ]
                ),
            )
        return self._execute_with_password("obtain-secret", wallet_password, **params)

    def issue(
        self,
        wallet: str,
        wallet_password: str,
        gate_public_key: Union[str, list[str]],
        peer: Optional[str] = None,
        address: Optional[str] = None,
        container_id: Optional[str] = None,
        container_friendly_name: Optional[str] = None,
        container_placement_policy: Optional[str] = None,
        session_tokens: Optional[str] = None,
        lifetime: Optional[str] = None,
        container_policy: Optional[str] = None,
        aws_cli_credentials: Optional[str] = None,
        contract_access_box: bool = False,
        rpc_endpoint: Optional[str] = None,
        namespace: Optional[str] = None,
    ) -> CommandResult:
        """Issue an S3 secret in NeoFS or in the accessbox.neofs contract.

        Args:
            wallet: Path to the wallet.
            wallet_password: Wallet password.
            gate_public_key: Public 256r1 key of a gate (send list[str] of keys to use multiple gates).
            peer: Address of a NeoFS peer to connect to (required unless contract_access_box is set).
            address: Address of wallet account.
            container_id: Auth container id to put the secret into (legacy mode).
            container_friendly_name: Friendly name of auth container to put the secret into (legacy mode).
            container_placement_policy: Placement policy of auth container to put the secret into
                (legacy mode; default: "REP 2 IN X CBF 3 SELECT 2 FROM * AS X").
            session_tokens: Create session tokens with given rules.
            lifetime: Lifetime of tokens. For example 50h30m (note: max time unit is an hour so to
                set a day you should use 24h). (default: 720h0m0s; minimum 1m30s for contract boxes).
            container_policy: Mapping AWS storage class to NeoFS storage policy as plain json string
                or path to json file (legacy mode).
            aws_cli_credentials: Path to the aws cli credential file.
            contract_access_box: Store the access box in accessbox.neofs instead of a NeoFS auth container.
            rpc_endpoint: Address of FS-chain RPC endpoint used with contract_access_box.
            namespace: Namespace for bucket name resolution when using contract_access_box.

        Returns:
            Command's result.
        """
        return self._execute_with_password(
            "issue-secret",
            wallet_password,
            **{
                param: param_value
                for param, param_value in locals().items()
                if param not in ["self", "wallet_password"]
            },
        )
