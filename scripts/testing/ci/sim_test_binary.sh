#!/usr/bin/env bash
# Called from server/. Keep Cargo's executable selection independent of its hash.
set -euo pipefail
if [[ -n ${NABEDRA_SIM_BIN_DIR:-} ]]; then
    test -x "$NABEDRA_SIM_BIN_DIR/oltp-sim-test"
    printf '%s\n' "$NABEDRA_SIM_BIN_DIR/oltp-sim-test"
else
    cargo test --locked --release -p nabedra-sim-oltp --lib --no-run --message-format=json-render-diagnostics |
        jq -ser '[.[] | select(.reason == "compiler-artifact" and .profile.test and .executable != null) | .executable] | unique | if length == 1 then .[0] else error("expected one simulator executable") end'
fi
