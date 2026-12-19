#!/usr/bin/env bash
# Runs one pipeline by hand, as the scheduler runs it: `basalt check`, then
# `basalt run`, with the R2 writer's keys in the environment (never on the
# command line).   run.sh NAME [-p key=value ...]
set -euo pipefail
cd "$(dirname "$0")"
name=$1
shift
set -a
. ../vent-sample/r2/writer.env
set +a
~/bin/basalt check "pipelines/$name.sql" "$@"
~/bin/basalt run "pipelines/$name.sql" "$@"
