#!/usr/bin/env bash
# Runs only in newly named, local verification projects. Keeps all volumes.
set -euo pipefail
cd "$(dirname "$0")/.."

export RAFTKV_IMAGE=raftkv:final-smoke
prefix="raftkv-final-check-$(date -u +%s)-$$"
size=""
cleanup() {
    if [[ -n "$size" ]]; then ./scripts/cluster.sh "$size" down; fi
}
trap cleanup EXIT

cluster() { ./scripts/cluster.sh "$size" "$@"; }
gateway() { curl --noproxy '*' -fsS --max-time 7 "http://127.0.0.1:$base$1"; }
report() { gateway /status; }
peer() { curl --noproxy '*' -fsS --max-time 2 "http://127.0.0.1:$((base + $1))$2"; }
put() {
    curl --noproxy '*' -fsS --max-time 7 -X PUT -H "X-Request-ID: $1" \
        -H 'Content-Type: application/json' --data "{\"value\":\"$3\"}" \
        "http://127.0.0.1:$base/kv/$2" | jq -e --arg id "$1" '.requestId == $id' >/dev/null
}
read_value() {
    curl --noproxy '*' -fsS --max-time 7 -H "X-Request-ID: $1" \
        "http://127.0.0.1:$base/kv/$2" | jq -e --arg id "$1" --arg v "$3" '.requestId == $id and .value == $v' >/dev/null
}
wait_leader() {
    local old=$1 term=$2 state
    for ((attempt=0; attempt<100; attempt++)); do
        if state=$(report 2>/dev/null) && jq -e --arg old "$old" --argjson term "$term" \
            '.leaderId != "" and .leaderId != $old and .leaderTerm >= $term' <<<"$state" >/dev/null; then
            jq -r '.leaderId' <<<"$state"
            return 0
        fi
        sleep .1
    done
    report >&2 || true
    echo "Expected a leader other than '$old' in term >= $term" >&2
    return 1
}
wait_convergence() {
    local key=$1 value=$2 expected actual candidate i state
    for ((attempt=0; attempt<100; attempt++)); do
        if ! state=$(report 2>/dev/null) || ! jq -e --argjson n "$size" '
            . as $r | .leaderId != "" and
            all(.nodes[]; .status.currentTerm == $r.leaderTerm and .status.leaderId == $r.leaderId and
              .status.cluster_size == $n and .status.quorum == (($n/2|floor)+1) and
              .status.lastApplied == .status.commitIndex and .status.commitIndex == .status.lastLogIndex)
        ' <<<"$state" >/dev/null; then sleep .1; continue; fi
        expected=$(peer 1 /debug/log | jq -cS .) || continue
        candidate=true
        for ((i=1; i<=size; i++)); do
            actual=$(peer "$i" /debug/log | jq -cS .) || candidate=false
            if [[ "$actual" != "$expected" ]] || ! peer "$i" /debug/kv | jq -e --arg k "$key" --arg v "$value" '.[$k] == $v' >/dev/null; then
                candidate=false
                break
            fi
        done
        if [[ "$candidate" == true ]]; then return 0; fi
        sleep .1
    done
    echo "Nodes did not converge while asserting $key=$value" >&2
    return 1
}

for n in 3 5; do
    export COMPOSE_PROJECT_NAME="$prefix-$n"
    base=8080
    file=compose.yaml
    export RAFTKV_DEMO=false
    if [[ "$n" == 5 ]]; then base=9080; file=compose.5.yaml; RAFTKV_DEMO=true; fi
    [[ -z $(docker compose -f "$file" ps -aq) ]]
    [[ -z $(docker volume ls -q --filter "label=com.docker.compose.project=$COMPOSE_PROJECT_NAME") ]]
    size=$n
    echo "=== $size nodes / $COMPOSE_PROJECT_NAME ==="
    cluster init
    cluster up
    leader=$(wait_leader "" 1)
    home=$(gateway /)
    [[ "$home" == *'RaftKV'* ]]
    gateway /assets/dashboard.js >/dev/null
    gateway /dashboard/snapshot | jq -e --argjson n "$size" \
        --argjson demo "$RAFTKV_DEMO" '(.nodes|length) == $n and .demoEnabled == $demo and all(.nodes[]; .status != null)' >/dev/null
    put original demo-fact durable
    read_value before demo-fact durable
    put temporary delete-me temporary
    curl --noproxy '*' -fsS --max-time 7 -X DELETE -H 'X-Request-ID: delete-temp' \
        "http://127.0.0.1:$base/kv/delete-me" | jq -e '.requestId == "delete-temp"' >/dev/null
    code=$(curl --noproxy '*' -sS --max-time 7 -w '%{http_code}' -o /dev/null \
        -H 'X-Request-ID: check-deleted' "http://127.0.0.1:$base/kv/delete-me")
    [[ "$code" == 404 ]]
    wait_convergence demo-fact durable
    leader=$(wait_leader "" 1)
    term=$(report | jq -er .leaderTerm)

    if [[ "$n" == 3 ]]; then
        code=$(curl --noproxy '*' -sS --max-time 3 -o /dev/null -w '%{http_code}' "http://127.0.0.1:$((base+1))/demo/faults")
        [[ "$code" == 404 ]]
        cluster stop "$leader"
        replacement=$(wait_leader "$leader" "$((term + 1))")
        read_value after-stop demo-fact durable
        cluster start "$leader"
        wait_convergence demo-fact durable
        echo "PASS: stop/start, $leader -> $replacement, same logs and confirmed KV, demo disabled"
    else
        others=""
        for i in 1 2 3 4 5; do
            if [[ "node-$i" != "$leader" ]]; then
                if [[ -n "$others" ]]; then others="$others,"; fi
                others="$others""node-$i"
            fi
        done
        cluster partition "$leader" "$others"
        replacement=$(wait_leader "$leader" "$((term + 1))")
        gateway /dashboard/snapshot | jq -e --arg old "$leader" --arg new "$replacement" '
            . as $s | .leaderId == $new and
            any(.nodes[]; .nodeId == $old and .status.role == "leader" and .status.currentTerm < $s.leaderTerm)
        ' >/dev/null
        old_ordinal=${leader#node-}
        code=$(curl --noproxy '*' -sS --max-time 5 -o /dev/null -w '%{http_code}' -X PUT \
            -H 'X-Request-ID: minority-write' -H 'Content-Type: application/json' --data '{"value":"uncertain"}' \
            "http://127.0.0.1:$((base+old_ordinal))/kv/minority")
        [[ "$code" == 504 ]]
        peer "$old_ordinal" /debug/log | jq -e 'any(.[]; .command.requestId == "minority-write")' >/dev/null
        peer "$old_ordinal" /debug/kv | jq -e 'has("minority") | not' >/dev/null
        put during-partition majority verified
        read_value during-read demo-fact durable
        cluster reset
        wait_convergence majority verified
        peer "$old_ordinal" /debug/log | jq -e 'all(.[]; .command.requestId != "minority-write")' >/dev/null
        echo "PASS: isolation $leader -> $replacement, old leader 504, conflicting tail removed"

        cluster partition node-1,node-2 node-3,node-4 node-5
        code=$(curl --noproxy '*' -sS --max-time 7 -o /dev/null -w '%{http_code}' \
            -H 'X-Request-ID: no-quorum-probe' "http://127.0.0.1:$base/kv/demo-fact")
        [[ "$code" == 503 || "$code" == 504 ]]
        echo "PASS: no majority, Gateway HTTP $code"
        cluster reset
        wait_convergence majority verified

        term=$(report | jq -er .leaderTerm)
        docker compose -f "$file" kill node-1 node-2 node-3 node-4 node-5
        docker compose -f "$file" start node-1 node-2 node-3 node-4 node-5
        restarted=$(wait_leader "" "$((term + 1))")
        read_value after-full-crash demo-fact durable
        read_value after-majority majority verified
        wait_convergence majority verified
        echo "PASS: all five nodes SIGKILL and restart with the same volumes, leader $restarted"
    fi
    cluster down
    volume_count=$(docker volume ls -q --filter "label=com.docker.compose.project=$COMPOSE_PROJECT_NAME" | wc -l | tr -d ' ')
    [[ "$volume_count" == "$size" ]]
    echo "Retained $volume_count test volumes for $COMPOSE_PROJECT_NAME"
    size=""
done
echo "PASS: both Compose configurations"
