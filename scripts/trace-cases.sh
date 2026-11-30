#!/bin/sh
set -eu

bench=$1
out=$2

capture() {
    name=$1
    shift
    "$bench" trace -out "$out/$name" -warmup 0s "$@"
}

# The four controls use the same schedule, small messages and two heavy RPCs.
for transport in quic grpc-h2; do
    for mode in clean drop; do
        set --
        if [ "$mode" = drop ]; then
            set -- -drop-one
        fi
        capture "one-$transport-$mode" -transport "$transport" -profile base \
            -loads testbed/scenarios/trace-load.yaml -load overlap -duration 2500ms "$@"
    done
done

# Same profile, seed and load for the TCP setup and connection-pool controls.
capture loss-quic -transport quic -profile loss-2 -load small-heavy -duration 7s
capture loss-grpc-aligned -transport grpc-h2 -profile loss-2 -load small-heavy -duration 7s
capture loss-grpc-default -transport grpc-h2 -tcp default -profile loss-2 -load small-heavy -duration 7s
capture loss-grpc-pool -transport grpc-h2-pool -profile loss-2 -load small-heavy -duration 7s

# Recreate the pilot's small-only comparison at the same network point.
for transport in quic grpc-h2; do
    capture "loss-small-$transport" -transport "$transport" -profile loss-2 -load small -duration 7s
done

# QUIC's receive window control varies QUIC transport parameters only.
for transport in quic grpc-h2; do
    capture "window-$transport" -transport "$transport" -profile rtt-150 \
        -loads testbed/scenarios/trace-load.yaml -load large-response -duration 1900ms
done
capture window-quic-large -transport quic -quic-window 8388608 -profile rtt-150 \
    -loads testbed/scenarios/trace-load.yaml -load large-response -duration 1900ms
