#!/usr/bin/env bash
# Build the mao image without network access inside docker build.
set -euo pipefail
cd "$(dirname "$0")/.."
uv export --no-dev --no-hashes --no-emit-project --frozen -o requirements.lock
mkdir -p var/wheelhouse
pip download -q -r requirements.lock -d var/wheelhouse --only-binary=:all: --python-version 3.12 \
  --platform manylinux2014_x86_64 --platform manylinux_2_17_x86_64 --platform manylinux_2_28_x86_64 \
  --platform linux_x86_64 --implementation cp
docker build -q -t mao:local .
