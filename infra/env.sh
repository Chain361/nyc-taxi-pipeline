# Settings for deploy.sh and teardown.sh. Run `source infra/env.sh` from the repo root to get them in your shell too.
# AWS credentials live in ~/.aws/credentials (aws configure), never in .env: an expired token there would win.
# .env holds the rest (ALERT_EMAIL, and any override of the defaults below).
if [ -f .env ]; then
  if grep -q '^AWS_' .env; then echo ".env must not hold AWS_* keys: put them in ~/.aws/credentials" >&2; return 1 2>/dev/null || exit 1; fi
  set -a; . ./.env; set +a
fi
ACCOUNT="$(aws sts get-caller-identity --query Account --output text)"
: "${ACCOUNT:?cannot read the AWS account: refresh ~/.aws/credentials from the lab page}"
# Account ID in the name keeps bucket names unique, so a new lab account needs no new names.
export BUCKET="${BUCKET:-nyc-taxi-lake-$ACCOUNT}"
export ATHENA_BUCKET="${ATHENA_BUCKET:-nyc-taxi-athena-$ACCOUNT}"
export LAB_ROLE_ARN="${LAB_ROLE_ARN:-arn:aws:iam::$ACCOUNT:role/LabRole}"
