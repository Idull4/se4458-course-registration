#!/usr/bin/env bash
# Upload one registration file to the incoming bucket (handy during the demo video).
# Usage: ./scripts/upload.sh <stack-name> test-data/T01-valid-registration.json [region]
set -euo pipefail
STACK="${1:?usage: upload.sh <stack-name> <file> [region]}"
FILE="${2:?usage: upload.sh <stack-name> <file> [region]}"
REGION_ARG=()
if [[ -n "${3:-}" ]]; then REGION_ARG=(--region "$3"); fi
BUCKET="$(aws cloudformation describe-stacks --stack-name "$STACK" "${REGION_ARG[@]}" \
  --query "Stacks[0].Outputs[?OutputKey=='IncomingBucketName'].OutputValue" --output text)"
KEY="incoming/$(date +%H%M%S)-$(basename "$FILE")"
aws s3 cp "$FILE" "s3://$BUCKET/$KEY" "${REGION_ARG[@]}"
echo "Uploaded to s3://$BUCKET/$KEY - watch the execution in the Step Functions console."
