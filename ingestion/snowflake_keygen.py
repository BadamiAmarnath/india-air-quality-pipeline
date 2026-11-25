"""Create the key pair for the Snowflake service user, and the setup script that uses it.

Usage::

    python -m ingestion.snowflake_keygen           # keeps an existing key
    python -m ingestion.snowflake_keygen --new     # makes a new key (then re-run the setup SQL)

Writes (both git-ignored, in secrets/):
    snowflake_key.p8       the private key; never share or commit it
    snowflake_setup.sql    snowflake/setup_account.sql with the public key filled in

Snowflake no longer allows password-only logins for programs, so the pipeline logs in
with this key (key-pair / JWT auth). Only the public half is stored in Snowflake.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import sys

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

from ingestion.config import PROJECT_ROOT, get_settings

TEMPLATE = PROJECT_ROOT / "snowflake" / "setup_account.sql"
FILLED = PROJECT_ROOT / "secrets" / "snowflake_setup.sql"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--new", action="store_true", help="replace an existing key")
    args = parser.parse_args(argv)

    settings = get_settings().snowflake
    key_path = settings.private_key_path
    passphrase = settings.private_key_passphrase.encode() if settings.private_key_passphrase else None

    if key_path.exists() and not args.new:
        private_key = serialization.load_pem_private_key(key_path.read_bytes(), password=passphrase)
        print(f"Using the existing key {key_path}")
    else:
        private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        encryption = (
            serialization.BestAvailableEncryption(passphrase) if passphrase else serialization.NoEncryption()
        )
        key_path.parent.mkdir(parents=True, exist_ok=True)
        key_path.write_bytes(
            private_key.private_bytes(
                serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, encryption
            )
        )
        print(f"Created a new private key: {key_path}")

    public_der = private_key.public_key().public_bytes(
        serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo
    )
    public_b64 = base64.b64encode(public_der).decode()
    fingerprint = "SHA256:" + base64.b64encode(hashlib.sha256(public_der).digest()).decode()

    FILLED.parent.mkdir(parents=True, exist_ok=True)
    FILLED.write_text(TEMPLATE.read_text("utf-8").replace("<RSA_PUBLIC_KEY>", public_b64), "utf-8")

    print(f"Wrote the setup script:   {FILLED}")
    print(f"Public key fingerprint:   {fingerprint}")
    print("Next: paste the setup script into a Snowsight SQL worksheet and click 'Run All'.")
    print("The RSA_PUBLIC_KEY_FP shown by the last statement should match the fingerprint above.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
