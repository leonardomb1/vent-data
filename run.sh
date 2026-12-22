#!/usr/bin/env bash
# Runs one pipeline by hand, as the scheduler runs it: `basalt check`, then
# `basalt run`, with the R2 writer's keys in the environment (never on the
# command line).   run.sh NAME [-p key=value ...]
# A pipeline that reads downloaded files, run with no -p, has them fetched first
# by windmill/fetch/NAME.ts, as its job does, and deleted after.
set -euo pipefail
cd "$(dirname "$0")"
name=$1
shift
if [ $# = 0 ] && [ -f "windmill/fetch/$name.ts" ]; then
  clean=()
  trap 'rm -rf -- "${clean[@]}"' EXIT
  code=$(cat "windmill/fetch/$name.ts")
  while [[ $code == "// with "* ]]; do
    lib=${code%%$'\n'*}
    code=$(cat "windmill/fetch/${lib#// with }")$'\n'${code#*$'\n'}
  done
  got=$(~/.bun/bin/bun -e "$code
    const g = await prepare();
    for (const f of g.clean) console.log('clean ' + f);
    for (const [k, v] of Object.entries(g.params)) console.log('param ' + k + '=' + v);")
  while read -r what value; do
    if [ "$what" = clean ]; then clean+=("$value"); else set -- "$@" -p "$value"; fi
  done <<< "$got"
fi
set -a
. r2/writer.env
set +a
~/bin/basalt check "pipelines/$name.sql" "$@"
~/bin/basalt run "pipelines/$name.sql" "$@"
