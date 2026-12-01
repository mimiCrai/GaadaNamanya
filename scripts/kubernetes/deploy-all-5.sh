#!/usr/bin/env bash
set -euo pipefail
umask 077

root=$(cd "$(dirname "$0")/../.." && pwd)
base_config=${BNPB_DEPLOY_CONFIG:-$root/k8s/full-stack.json}
test -f "$base_config" || { echo "Missing deployment config: $base_config" >&2; exit 1; }

five_node_config=$(mktemp)
trap 'rm -f "$five_node_config"' EXIT
python3 - "$base_config" "$five_node_config" <<'PY'
import json
import sys
from pathlib import Path

config = json.loads(Path(sys.argv[1]).read_text())
config["storageNodes"] = {
    "a": ["bnpb-a", "bnpb-b", "bnpb-c"],
    "b": ["bnpb-c", "bnpb-d", "bnpb-e"],
}
config["allowShardNodeOverlap"] = True
Path(sys.argv[2]).write_text(json.dumps(config, indent=2) + "\n")
PY

export KUBECONFIG="${KUBECONFIG:-$HOME/.kube/config}"
BNPB_DEPLOY_CONFIG="$five_node_config" SKIP_IMAGE_BUILD="${SKIP_IMAGE_BUILD:-1}" \
  bash "$root/scripts/kubernetes/deploy-all.sh"
