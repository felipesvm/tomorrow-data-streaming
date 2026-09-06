#!/usr/bin/env bash
# Empacota o Lambda "producer" para deploy manual.
#
# Importante: NÃO empacotamos boto3/botocore, pois o runtime do Lambda
# já os disponibiliza nativamente. Empacotamos apenas dependências externas
# (ex.: requests), reduzindo drasticamente o tamanho do .zip.
#
# Uso:
#   ./infra/build_producer_zip.sh
# Gera: dist/lambda_function_producer.zip

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SRC_DIR="$ROOT_DIR/src/producer"
BUILD_DIR="$ROOT_DIR/.build/producer"
DIST_DIR="$ROOT_DIR/dist"

rm -rf "$BUILD_DIR"
mkdir -p "$BUILD_DIR" "$DIST_DIR"

pip install -r "$SRC_DIR/requirements.txt" --target "$BUILD_DIR" --break-system-packages
cp "$SRC_DIR/lambda_function.py" "$BUILD_DIR/"

cd "$BUILD_DIR"
zip -r "$DIST_DIR/lambda_function_producer.zip" . -x "*.pyc" -x "__pycache__/*"

echo "Zip gerado em: $DIST_DIR/lambda_function_producer.zip"
