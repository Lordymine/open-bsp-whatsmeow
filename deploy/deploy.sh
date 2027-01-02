#!/bin/bash
# deploy v<version>: runs that release's image as the bridge of this machine, in place
# of the one that runs, and puts that one back if the new one does not come up. An older
# version goes back to it. The README's Deployment says how it is installed.
#
# What it prints ends in the public log of a GitHub Action: never a line of the bridge's
# own log, which names people's numbers.
set -euo pipefail

tag=${1:-}
repo=ghcr.io/matiasbattocchia/open-bsp-whatsmeow
name=${NAME:-whatsmeow-bridge}
settings=${SETTINGS:-/opt/whatsmeow/bridge.env}
port=${HOST_PORT:-8080}

# Whoever started it may go away in the middle (a cancelled Action): it goes on alone.
trap '' HUP PIPE
say() { echo "$*" || true; }

if [[ ! $tag =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  say "Say which release, such as v0.5.0."
  exit 2
fi

# One deploy at a time.
exec 9<"$settings"
flock -n 9 || { say "Another deploy is under way."; exit 1; }

setting() { grep -m1 "^$1=" "$settings" | cut -d= -f2-; }

running() { [ "$(docker inspect -f '{{.State.Running}}' "$name" 2>/dev/null)" = true ]; }

restarts() { docker inspect -f '{{.RestartCount}}' "$name" 2>/dev/null; }

# Asks the bridge for a path, with its token: the path, then curl's own options.
ask() {
  curl -s -H "Bridge-Contract: 2" -H @- "http://127.0.0.1:$port$1" "${@:2}" \
    <<<"Authorization: Bearer $(setting BRIDGE_TOKEN)"
}

# The bridge is up once its store is open and its sessions are started. Until then it
# answers nothing, or 503 standby (v0.6.0 on). Then it has to stay up. One that ends is
# started again by Docker, over and over: the first time is enough to know.
comes_up() {
  local first
  first=$(restarts) || return 1
  for _ in {1..60}; do
    running && [ "$(restarts)" = "$first" ] || return 1
    case $(ask /capabilities -m 2 -o /dev/null -w '%{http_code}') in
      000 | 503) sleep 1 ;;
      *)
        sleep 5
        running && [ "$(restarts)" = "$first" ]
        return
        ;;
    esac
  done
  return 1
}

# "<connected> <all>" sessions; "0 0" from a version that does not list them (v0.3.0).
sessions() {
  local list
  list=$(ask /sessions -m 10) || true
  echo "$(grep -o '"connected":true' <<<"$list" | wc -l)" \
    "$(grep -o '"connected":' <<<"$list" | wc -l)"
}

# What the container is given: the settings, and the sealer's key when they name a file for
# it, which the bridge reads where the machine has it. Nothing stops for one that is not
# there: a bridge without it opens no session whose keys are sealed.
given=(--env-file "$settings")
key=$(setting SEALER_KEY_FILE) || true
if [ -n "$key" ]; then
  if [ ! -f "$key" ]; then
    say "The file that SEALER_KEY_FILE names is not on the machine: nothing changed."
    exit 1
  fi
  given+=(--mount "type=bind,src=$key,dst=$key,readonly")
fi

# Pulled while the old one still runs: nothing stops for a release that is not there.
if ! docker pull -q "$repo:$tag" >/dev/null; then
  say "$tag has no image: nothing changed."
  exit 1
fi

wanted=$(docker image inspect -f '{{.Id}}' "$repo:$tag")
before=$(docker inspect -f '{{.Image}}' "$name" 2>/dev/null || true)
if [ "$wanted" = "$before" ] && running; then
  say "$tag already runs: nothing changed."
  exit 0
fi

# Never two at once: beside each other they take each other's place in every session. A
# stop takes up to 20 seconds when something is under way.
docker rm -f "$name-previous" "$name-failed" >/dev/null 2>&1 || true
if [ -n "$before" ]; then
  docker stop -t 30 "$name" >/dev/null
  docker rename "$name" "$name-previous"
fi

if docker run -d --name "$name" --restart unless-stopped "${given[@]}" \
  -p "127.0.0.1:$port:$(setting PORT)" --log-opt max-size=50m --log-opt max-file=3 \
  "$repo:$tag" >/dev/null && comes_up; then
  say "$tag runs."
else
  docker stop -t 30 "$name" >/dev/null 2>&1 || true
  docker rename "$name" "$name-failed" 2>/dev/null || true
  say "$tag did not come up. On the machine, 'docker logs $name-failed' says why."
  [ -n "$before" ] || exit 1
  docker rename "$name-previous" "$name"
  docker start "$name" >/dev/null
  if comes_up; then
    say "The version before it runs again."
  else
    say "::error::The version before it did not come up either: the bridge is DOWN."
  fi
  exit 1
fi

# The sessions dial WhatsApp on their own. One that does not come back is told, and is no
# reason to go back: WhatsApp may have ended it.
for _ in {1..30}; do
  read -r connected all < <(sessions)
  [ "$connected" -lt "$all" ] || break
  sleep 1
done
if [ "$connected" -lt "$all" ]; then
  say "::warning::$connected of $all sessions are connected."
else
  say "$connected of $all sessions are connected."
fi

# The images no container holds: the one that runs and the one before it stay.
docker images -q "$repo" | sort -u | xargs -r docker rmi >/dev/null 2>&1 || true
