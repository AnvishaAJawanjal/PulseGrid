"""Create local credentials once. Never overwrite an existing environment."""
from pathlib import Path
from secrets import token_hex


if __name__ == "__main__":
    with Path(".env").open("x", encoding="ascii") as config:
        for name in ("POSTGRES_PASSWORD", "WRITER_PASSWORD"):
            config.write(f"{name}={token_hex(32)}\n")
