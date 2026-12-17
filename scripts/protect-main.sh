#!/usr/bin/env bash
# One-time: protect main on GitHub (PR required, "test" check required,
# no force pushes, no deletion, no bypass). Run after the repo exists.
set -euo pipefail
REPO="DeCarlostp/databricks-finance-pipeline"

gh api -X POST "repos/$REPO/rulesets" --input - <<'EOF'
{
  "name": "protect-main",
  "target": "branch",
  "enforcement": "active",
  "conditions": { "ref_name": { "include": ["~DEFAULT_BRANCH"], "exclude": [] } },
  "rules": [
    { "type": "pull_request", "parameters": {
        "required_approving_review_count": 0,
        "dismiss_stale_reviews_on_push": false,
        "require_code_owner_review": false,
        "require_last_push_approval": false,
        "required_review_thread_resolution": false } },
    { "type": "required_status_checks", "parameters": {
        "strict_required_status_checks_policy": false,
        "required_status_checks": [ { "context": "test" } ] } },
    { "type": "non_fast_forward" },
    { "type": "deletion" }
  ]
}
EOF
echo "main is protected on $REPO"
