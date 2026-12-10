# Sourced by the scripts here: Terraform outputs of the dev environment.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TF_DIR="$ROOT/infra/terraform/envs/dev"
tf_out() { terraform -chdir="$TF_DIR" output -raw "$1"; }
tf_json() { terraform -chdir="$TF_DIR" output -json "$1"; }
require_runtime() {
  if [ "$(tf_json bootstrap_servers)" = "null" ]; then
    echo "runtime is off: set runtime_enabled = true and apply first (infra/README.md)" >&2
    exit 1
  fi
}
