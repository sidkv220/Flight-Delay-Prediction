"""Create a private local .env with URL-safe credentials; never overwrite one."""

import base64
import os
import secrets
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PASSWORD_BYTES = 16
KEY_BYTES = 32


def create_env(template: Path, destination: Path) -> None:
    """Keep template comments while replacing placeholder secrets and the Linux UID."""
    replacements = {
        key: secrets.token_hex(PASSWORD_BYTES)
        for key in ("POSTGRES_PASSWORD", "AIRFLOW_ADMIN_PASSWORD", "GRAFANA_ADMIN_PASSWORD")
    }
    replacements.update(
        {
            "AIRFLOW_SECRET_KEY": secrets.token_hex(KEY_BYTES),
            "AIRFLOW_JWT_SECRET": secrets.token_hex(KEY_BYTES),
            "AIRFLOW_FERNET_KEY": base64.urlsafe_b64encode(os.urandom(KEY_BYTES)).decode(),
        }
    )
    if hasattr(os, "getuid") and os.getuid():
        replacements["AIRFLOW_UID"] = str(os.getuid())
    lines = []
    for line in template.read_text().splitlines():
        key = line.split("=", 1)[0]
        lines.append(f"{key}={replacements[key]}" if key in replacements else line)
    with destination.open("x") as output:
        output.write("\n".join(lines) + "\n")
    if os.name == "posix":
        destination.chmod(0o600)


if __name__ == "__main__":
    create_env(ROOT / ".env.example", ROOT / ".env")
    print("Created .env. Set both Teams webhook URLs; credentials stay in that private file.")
