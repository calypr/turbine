#!/bin/sh
set -eu

# The TES worker's root filesystem can be read-only. Use its scratch volume
# for image layers and PRoot temporary files.
scratch=${TOIL_WORKDIR:-/turbine/scratch}
export UDOCKER_DIR="$scratch/udocker"
export UDOCKER_TMP="$scratch"
export UDOCKER_BIN=/opt/udocker/bin
export UDOCKER_LIB=/opt/udocker/lib
export UDOCKER_DEFAULT_EXECUTION_MODE=P1

# Let PRoot trace its child under Docker's existing seccomp filter.
export PROOT_NO_SECCOMP=1
exec udocker --allow-root "$@"
