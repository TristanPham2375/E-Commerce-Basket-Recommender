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
    # macOS often ships LibreSSL, whose passwd command may not support -6.
    # Prefer host OpenSSL where compatible; otherwise generate the same
    # SHA-512-crypt hash using Linux OpenSSL inside a temporary Alpine container.
    if command -v openssl >/dev/null 2>&1 &&
        openssl passwd -6 -stdin </dev/null >/dev/null 2>&1; then
        openssl rand -hex 32 | openssl passwd -6 -stdin > .password
        echo "[OK] Generated password hash with host OpenSSL"
    else
        if ! command -v docker >/dev/null 2>&1; then
            echo "[ERROR] Docker is required for portable password generation" >&2
            exit 1
        fi
        echo "[INFO] Host OpenSSL lacks SHA-512-crypt; using Docker Alpine"
        docker run --rm --entrypoint sh alpine:3.22.0 -c \
            'set -e; apk add -q --no-cache openssl >/dev/null; openssl rand -hex 32 | openssl passwd -6 -stdin' \
            > .password
        echo "[OK] Generated password hash with container OpenSSL"
    fi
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
