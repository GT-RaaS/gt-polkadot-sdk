#!/usr/bin/env bash

set -euo pipefail
umask 077

SCRIPT_DIR="$(CDPATH= cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
REPO_ROOT="$(CDPATH= cd -- "$SCRIPT_DIR/../../.." && pwd -P)"
NODE_BINARY="${SOLOCHAIN_NODE_BINARY:-$REPO_ROOT/target/release/solochain-template-node}"
DATA_ROOT="${SOLOCHAIN_DATA_ROOT:-$REPO_ROOT/solochain-data}"

usage() {
	echo "usage: $0 <alice|bob|charlie|dave>" >&2
}

if [[ $# -ne 1 ]]; then
	usage
	exit 2
fi

node="$1"
case "$node" in
	alice) display_name="Alice" ;;
	bob) display_name="Bob" ;;
	charlie) display_name="Charlie" ;;
	dave) display_name="Dave" ;;
	*)
		usage
		exit 2
		;;
esac

if [[ ! -x "$NODE_BINARY" ]]; then
	echo "solochain node binary not found or not executable: $NODE_BINARY" >&2
	echo "build it with: cargo build --release -p solochain-template-node" >&2
	exit 1
fi

mkdir -p "$DATA_ROOT"
DATA_ROOT="$(CDPATH= cd -- "$DATA_ROOT" && pwd -P)"

case "$DATA_ROOT" in
	""|/|"$REPO_ROOT"|"$SCRIPT_DIR")
		echo "refusing to reset unsafe data root: $DATA_ROOT" >&2
		exit 1
		;;
esac

pid_file="$DATA_ROOT/pids/$node.pid"
if [[ -r "$pid_file" ]]; then
	read -r pid < "$pid_file" || true
	if [[ "${pid:-}" =~ ^[0-9]+$ ]] && kill -0 "$pid" 2>/dev/null; then
		echo "$display_name is still running with PID $pid; stop it before resetting" >&2
		exit 1
	fi
	rm -f -- "$pid_file"
fi

base_path="$DATA_ROOT/$node"
node_key="$base_path/node-key"

rm -rf -- "$base_path"
mkdir -p "$base_path"

"$NODE_BINARY" key generate-node-key --file "$node_key"
chmod 600 "$node_key"

"$NODE_BINARY" key insert \
	--chain local \
	--base-path "$base_path" \
	--key-type aura \
	--scheme sr25519 \
	--suri "//$display_name"
"$NODE_BINARY" key insert \
	--chain local \
	--base-path "$base_path" \
	--key-type gran \
	--scheme ed25519 \
	--suri "//$display_name"

peer_id="$("$NODE_BINARY" key inspect-node-key --file "$node_key")"

echo
echo "recreated $display_name: base=$base_path peer-id=$peer_id"
echo "start it with: $SCRIPT_DIR/start-local-testnet.sh $node"
