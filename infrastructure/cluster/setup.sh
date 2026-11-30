#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"

# Ensure private files are accessible only to their owner.
umask 077

# Create local configuration without overwriting existing settings.
if [ ! -f .env ]; then
    cp .env.example .env
    echo "[OK] Created .env from .env.example"
else
    echo "[OK] Existing .env preserved"
fi

# Generate a random SHA-512-crypt password hash.
# The upstream bootstrap.sh expects this format.
if [ ! -f .password ]; then
    if ! command -v openssl >/dev/null 2>&1; then
        echo "[ERROR] OpenSSL is required." >&2
        exit 1
    fi

    openssl rand -hex 32 | openssl passwd -6 -stdin > .password
    echo "[OK] Generated unique password hash"
else
    echo "[OK] Existing password hash preserved"
fi

chmod 600 .env .password

# Validate the hash format without displaying its contents.
if ! grep -q '^\$6\$' .password; then
    echo "[ERROR] Password file is not a SHA-512-crypt hash." >&2
    exit 1
fi

echo "[OK] Local environment setup complete"
