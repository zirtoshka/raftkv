#!/bin/sh
set -eu

usage() {
    cat >&2 <<'EOF'
Usage: scripts/cluster.sh {3|5} COMMAND
  init [node-N]                   provision new volumes only
  up | down | status | leader
  pause | unpause | stop | start | kill  node-N
  faults node-N                   show outbound rules
  fault node-N JSON               replace outbound rules
  partition node-1,node-2 node-3 [GROUP ...]
  reset                          clear outbound rules on all nodes
  destroy --yes                  delete this cluster's containers and volumes
EOF
    exit 2
}

[ "$#" -ge 2 ] || usage
size=$1
operation=$2
shift 2
case "$size" in
    3) compose_file=compose.yaml; port=8080 ;;
    5) compose_file=compose.5.yaml; port=9080 ;;
    *) usage ;;
esac
cd "$(dirname "$0")/.."

nodes="node-1 node-2 node-3"
if [ "$size" = 5 ]; then
    nodes="$nodes node-4 node-5"
fi

compose() { docker compose -f "$compose_file" "$@"; }

check_node() {
    case " $nodes " in
        *" $1 "*) ;;
        *) usage ;;
    esac
}

node_url() {
    echo "http://127.0.0.1:$((port + ${1#node-}))/demo/faults"
}

put_rules() {
    curl --noproxy '*' -fsS --max-time 3 -X PUT -H 'Content-Type: application/json' --data "$2" "$(node_url "$1")"
}

case "$operation" in
    init)
        [ "$#" -le 1 ] || usage
        if [ "$#" = 1 ]; then
            check_node "$1"
            nodes=$1
        fi
        compose build gateway
        for node in $nodes; do
            compose run --rm --no-deps --entrypoint /usr/local/bin/raftkv-node "$node" \
                -config /etc/raftkv/cluster.json -id "$node" -data-dir /data/raft -init
        done
        ;;
    up)
        [ "$#" = 0 ] || usage
        compose build gateway
        compose up -d --no-build --wait --wait-timeout 30
        ;;
    down)
        [ "$#" = 0 ] || usage
        compose down
        ;;
    status | leader)
        [ "$#" = 0 ] || usage
        report=$(curl --noproxy '*' -fsS --max-time 3 "http://127.0.0.1:$port/status")
        if [ "$operation" = leader ]; then
            printf '%s\n' "$report" | jq -er '.leaderId | select(length > 0)'
        else
            printf '%s\n' "$report" | jq .
        fi
        ;;
    pause | unpause | stop | start | kill)
        [ "$#" = 1 ] || usage
        check_node "$1"
        compose "$operation" "$1"
        ;;
    faults)
        [ "$#" = 1 ] || usage
        check_node "$1"
        curl --noproxy '*' -fsS --max-time 3 "$(node_url "$1")"
        ;;
    fault)
        [ "$#" = 2 ] || usage
        check_node "$1"
        put_rules "$1" "$2"
        ;;
    partition)
        [ "$#" -ge 2 ] || usage
        groups=$(jq -cn --args '$ARGS.positional | map(split(","))' "$@")
        # Build the expected names independently of user-supplied group arguments.
        expected=$(jq -cn --argjson size "$size" '[range(1; $size+1) | "node-\(.)"]')
        printf '%s\n' "$groups" | jq -e --argjson expected "$expected" 'flatten | sort == $expected' >/dev/null || usage
        for node in $nodes; do
            if ! curl --noproxy '*' -fsS --max-time 3 "$(node_url "$node")" >/dev/null; then
                echo "Cannot reach demo endpoint on $node. No partition rules were submitted." >&2
                exit 1
            fi
        done
        failed=0
        for node in $nodes; do
            rules=$(printf '%s\n' "$groups" | jq -c --arg node "$node" '
                map(select(index($node) == null)) | flatten | map({key: ., value: {blocked: true}}) | from_entries
            ')
            if ! put_rules "$node" "$rules"; then
                echo "Could not apply partition on $node. The partition may be partial." >&2
                failed=1
            fi
        done
        exit "$failed"
        ;;
    reset)
        [ "$#" = 0 ] || usage
        failed=0
        for node in $nodes; do
            if ! curl --noproxy '*' -fsS --max-time 3 -X DELETE "$(node_url "$node")"; then
                echo "Could not reset faults on $node." >&2
                failed=1
            fi
        done
        exit "$failed"
        ;;
    destroy)
        [ "$#" = 1 ] && [ "$1" = --yes ] || usage
        compose down --volumes
        ;;
    *) usage ;;
esac
