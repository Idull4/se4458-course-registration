#!/usr/bin/env bash
# Remove every AWS resource of the stack after the demo (avoids unexpected charges).
# Usage: ./scripts/cleanup.sh <stack-name> [region]
set -euo pipefail
STACK="${1:?usage: cleanup.sh <stack-name> [region]}"
REGION_ARG=()
if [[ -n "${2:-}" ]]; then REGION_ARG=(--region "$2"); fi

output() {
  aws cloudformation describe-stacks --stack-name "$STACK" "${REGION_ARG[@]}" \
    --query "Stacks[0].Outputs[?OutputKey=='$1'].OutputValue" --output text
}

for key in IncomingBucketName ReportsBucketName; do
  bucket="$(output "$key")"
  if [[ -n "$bucket" && "$bucket" != "None" ]]; then
    echo "Emptying s3://$bucket ..."
    aws s3 rm "s3://$bucket" --recursive "${REGION_ARG[@]}"
  fi
done

echo "Deleting stack $STACK ..."
sam delete --stack-name "$STACK" "${REGION_ARG[@]}" --no-prompts
echo "Done. The Lambda and workflow log groups were part of the stack and have been deleted too."
