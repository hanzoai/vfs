#!/bin/bash
# vm-reset.sh - Optional VM reset hook for the crash-recovery harness.
#
# This script is called by tools/crashrecovery between crash trials to
# simulate a full VM reset. The harness runs this script instead of SIGKILL
# when -vm-reset is provided.
#
# Usage: vm-reset.sh
#
# By default this script does nothing (single-process harness). A CI or VM
# environment should replace it with a real VM reset: kill the VFS process,
# reset the VM state, and return.
set -euo pipefail

# No-op by default: the single-process harness simulates a crash by
# reopening the volume on a fresh read-only view.
# Replace with: virsh reset <domain>  or  qemu-system ... reset
true
