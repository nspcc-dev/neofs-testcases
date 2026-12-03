from typing import Optional, Union

from neofs_testlib.cli.cli_command import CliCommand
from neofs_testlib.shell import CommandResult


class NeofsAuthmateSecret(CliCommand):
    def obtain(
        self,
        rpc_endpoint: str,
        gate_wallet: str,
        access_key_id: str,
        wallet_password: str,
        wallet: Optional[str] = None,
        address: Optional[str] = None,
        peer: Optional[str] = None,
        gate_address: Optional[str] = None,
    ) -> CommandResult:
        """Obtain an S3 secret from an access box.

        Args:
            rpc_endpoint: Address of FS-chain RPC endpoint to connect to.
            gate_wallet: Path to the gateway wallet.
            access_key_id: Access key id for S3.
            wallet_password: Password for interactive wallet decryption prompt.
            wallet: Path to the NeoFS wallet (required for legacy object-backed keys).
            address: Address of the NeoFS wallet account (for legacy keys).
            peer: Address of NeoFS peer to connect to (required for legacy keys).
            gate_address: Address of the gateway wallet account.

        Returns:
            Command's result.
        """
        return self._execute_with_password(
            "obtain-secret",
            wallet_password,
            **{
                param: param_value
                for param, param_value in locals().items()
                if param not in ["self", "wallet_password"]
            },
        )

    def issue(
        self,
        wallet: str,
        wallet_password: str,
        rpc_endpoint: str,
        gate_public_key: Union[str, list[str]],
        address: Optional[str] = None,
        session_tokens: Optional[str] = None,
        namespace: Optional[str] = None,
        lifetime: Optional[str] = None,
        aws_cli_credentials: Optional[str] = None,
    ) -> CommandResult:
        """Issue an S3 secret stored in the accessbox.neofs contract.

        Args:
            wallet: Path to the wallet.
            wallet_password: Wallet password.
            rpc_endpoint: Address of FS-chain RPC endpoint to connect to.
            gate_public_key: Public 256r1 key of a gate (send list[str] of keys to use multiple gates).
            address: Address of wallet account.
            session_tokens: Session token rules as a JSON string or path to a JSON file.
            namespace: Namespace for bucket name resolution.
            lifetime: Lifetime of tokens, e.g. 50h30m (minimum 1m30s, default 720h0m0s).
            aws_cli_credentials: Path to the AWS CLI credential file.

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
