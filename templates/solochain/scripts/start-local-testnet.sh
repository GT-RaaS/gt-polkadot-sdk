#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR="$(CDPATH= cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
REPO_ROOT="$(CDPATH= cd -- "$SCRIPT_DIR/../../.." && pwd -P)"
NODE_BINARY="${SOLOCHAIN_NODE_BINARY:-$REPO_ROOT/target/release/solochain-template-node}"
DATA_ROOT="${SOLOCHAIN_DATA_ROOT:-$REPO_ROOT/solochain-data}"
CHAIN_ID="local_testnet"
AURA_KEY_TYPE_HEX="61757261"
GRANDPA_KEY_TYPE_HEX="6772616e"

usage() {
	echo "usage: $0 <alice|bob|charlie|dave> [node arguments...]" >&2
}

if [[ $# -lt 1 ]]; then
	usage
	exit 2
fi

node="$1"
shift

case "$node" in
	alice)
		display_name="Alice"
		p2p_port=30333
		rpc_port=9944
		prometheus_port=9615
		;;
	bob)
		display_name="Bob"
		p2p_port=30334
		rpc_port=9945
		prometheus_port=9616
		;;
	charlie)
		display_name="Charlie"
		p2p_port=30335
		rpc_port=9946
		prometheus_port=9617
		;;
	dave)
		display_name="Dave"
		p2p_port=30336
		rpc_port=9947
		prometheus_port=9618
		;;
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

if [[ ! -d "$DATA_ROOT" ]]; then
	echo "local testnet data not found; run $SCRIPT_DIR/reset-local-testnet.sh $node first" >&2
	exit 1
fi
DATA_ROOT="$(CDPATH= cd -- "$DATA_ROOT" && pwd -P)"

base_path="$DATA_ROOT/$node"
keystore_dir="$base_path/chains/$CHAIN_ID/keystore"
if [[ ! -f "$base_path/node-key" || ! -d "$keystore_dir" ]]; then
	echo "$display_name has not been initialized; run $SCRIPT_DIR/reset-local-testnet.sh $node first" >&2
	exit 1
fi

has_key_type() {
	local key_file
	for key_file in "$keystore_dir"/"$1"*; do
		if [[ -f "$key_file" ]]; then
			return 0
		fi
	done
	return 1
}

if ! has_key_type "$AURA_KEY_TYPE_HEX" || ! has_key_type "$GRANDPA_KEY_TYPE_HEX"; then
	echo "$display_name is missing its aura or GRANDPA key; rerun $SCRIPT_DIR/reset-local-testnet.sh $node" >&2
	exit 1
fi

mkdir -p "$DATA_ROOT/pids"

pid_file="$DATA_ROOT/pids/$node.pid"
if [[ -r "$pid_file" ]]; then
	read -r pid < "$pid_file" || true
	if [[ "${pid:-}" =~ ^[0-9]+$ ]] && kill -0 "$pid" 2>/dev/null; then
		echo "$display_name is already running with PID $pid" >&2
		exit 1
	fi
	rm -f -- "$pid_file"
fi

node_args=(
	--chain local
	--base-path "$base_path"
	--node-key-file "$base_path/node-key"
	--name "$display_name"
	--validator
	--listen-addr "/ip4/127.0.0.1/tcp/$p2p_port"
	--rpc-port "$rpc_port"
	--prometheus-port "$prometheus_port"
	--no-mdns
	--no-telemetry
	--disable-log-color
)

if [[ "$node" != alice ]]; then
	alice_node_key="$DATA_ROOT/alice/node-key"
	if [[ ! -f "$alice_node_key" ]]; then
		echo "Alice has not been initialized; run $SCRIPT_DIR/reset-local-testnet.sh alice first" >&2
		exit 1
	fi
	alice_peer_id="$("$NODE_BINARY" key inspect-node-key --file "$alice_node_key")"
	alice_bootnode="/ip4/127.0.0.1/tcp/30333/p2p/$alice_peer_id"
	node_args+=(--bootnodes "$alice_bootnode")
fi

cleanup() {
	trap - EXIT INT TERM
	if [[ -n "${child_pid:-}" ]] && kill -0 "$child_pid" 2>/dev/null; then
		kill "$child_pid" 2>/dev/null || true
		wait "$child_pid" 2>/dev/null || true
	fi
	rm -f -- "$pid_file"
}

trap cleanup EXIT INT TERM

echo "starting $display_name: p2p=$p2p_port rpc=ws://127.0.0.1:$rpc_port"
"$NODE_BINARY" "${node_args[@]}" "$@" &
child_pid=$!
echo "$child_pid" > "$pid_file"

set +e
wait "$child_pid"
exit_code=$?
set -e
child_pid=""
exit "$exit_code"
