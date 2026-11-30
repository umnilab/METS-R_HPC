#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

bash ./check_sim5g_env.sh

GENERATED_NED_ROOT="${GENERATED_NED_ROOT:-.generated/sim5g-ned}"
GENERATED_INI="${GENERATED_INI:-$GENERATED_NED_ROOT/omnetpp-sim5g-pc5.ini}"
BRIDGE_PORT="${METSR_BRIDGE_PORT:-9099}"
NUM_VEHICLES="${METSR_SIMU5G_NUM_VEHICLES:-64}"

# Accept bare decimal metres only; values are passed as single arguments, not
# evaluated as shell or OMNeT++ expressions. Unset values preserve the INI;
# empty explicit overrides are errors.
ENB_POSITION_ARGS=()
for axis in X Y Z; do
    coordinate_name="METSR_SIMU5G_ENB_${axis}_M"
    if [[ ! -v $coordinate_name ]]; then
        continue
    fi
    coordinate_value="${!coordinate_name}"
    # Bounding a plain decimal also prevents overflow when parsed as a double.
    if [[ ${#coordinate_value} -gt 64 || ! $coordinate_value =~ ^[+-]?([0-9]+([.][0-9]*)?|[.][0-9]+)$ ]]; then
        echo "METSR_SIMU5G_ENB_${axis}_M must be a finite decimal number in metres (at most 64 characters), without units or an exponent." >&2
        exit 2
    fi
    ENB_POSITION_ARGS+=("--*.enb.mobility.initial${axis}=${coordinate_value}m")
done

case "$BRIDGE_PORT" in
    ''|*[!0-9]*)
        echo "METSR_BRIDGE_PORT must be an integer from 1 through 65535." >&2
        exit 2
        ;;
esac
if [ "$BRIDGE_PORT" -lt 1 ] || [ "$BRIDGE_PORT" -gt 65535 ]; then
    echo "METSR_BRIDGE_PORT must be an integer from 1 through 65535." >&2
    exit 2
fi
case "$NUM_VEHICLES" in
    ''|*[!0-9]*)
        echo "METSR_SIMU5G_NUM_VEHICLES must be a positive integer." >&2
        exit 2
        ;;
esac
if [ "$NUM_VEHICLES" -lt 1 ]; then
    echo "METSR_SIMU5G_NUM_VEHICLES must be a positive integer." >&2
    exit 2
fi

bash ./generate_sim5g_files.sh "$GENERATED_NED_ROOT" pc5

LIB_SO="$(find out -name 'libmetsr_veins_bridge_simu5g.so' | head -n 1)"
if [ -z "$LIB_SO" ]; then
    echo "Could not find libmetsr_veins_bridge_simu5g.so. Run bash ./build_sim5g.sh first." >&2
    exit 1
fi
LIB_STEM="$(dirname "$LIB_SO")/$(basename "$LIB_SO" .so)"
LIB_STEM="${LIB_STEM%/libmetsr_veins_bridge_simu5g}/metsr_veins_bridge_simu5g"

NED_PATH="$GENERATED_NED_ROOT:$SIMU5G_HOME/src:$SIMU5G_HOME/simulations:$INET_HOME/src:$INET_HOME/examples"

opp_run \
    -u Cmdenv \
    -n "$NED_PATH" \
    -l "$INET_HOME/src/INET" \
    -l "$SIMU5G_HOME/src/simu5g" \
    -l "$LIB_STEM" \
    -c General \
    "--*.bridge.bridgePort=$BRIDGE_PORT" \
    "--*.numVehicles=$NUM_VEHICLES" \
    "${ENB_POSITION_ARGS[@]}" \
    "$GENERATED_INI"
