#!/usr/bin/env bash
# Provisions the stock Dagger engine and CLI that `dagger check` runs on in CI (docs/ci.md).
#
#   eval "$(.dagger/engine.sh)"      start the engine and put the matching CLI on PATH
#   eval "$(.dagger/engine.sh cli)"  put the CLI on PATH without starting an engine
#   .dagger/engine.sh stop           stop the engine and remove its container, keeping its state
#
# This is the script of github.com/tokeira/dagger-rust-sdk (.dagger/engine.sh at 509e7c55),
# with tokeira's names and cache cap. The release is the one the ci module's
# `engineVersion` and the rust module declare. The CLI archive is checked against its
# SHA-256 before it is unpacked, and the engine image is pulled by digest. Only the export
# lines go to standard output, so the result can be evaluated.
#
# The engine keeps its state, build cache included, in the `<container>-state` volume. A CI
# system that keeps a directory between jobs sets TOKEIRA_ENGINE_STATE to that directory's
# absolute path, and the state is kept there instead.
set -euo pipefail

version=1.0.0-beta.27
image=registry.dagger.io/engine:v$version@sha256:ad121f720ed9bfb8e740f99dd783fa8472965a5e262fc64ff3ef2634cea1e6dd
# The CLI removes other releases' `dagger-engine-*` containers, so this name avoids the prefix.
container=tokeira-engine-v$version
state=${TOKEIRA_ENGINE_STATE:-$container-state}
# The engine sizes its cache from the disk it sees, which in a virtual machine or on a CI
# cache volume can be far larger than the space really free. It keeps 20 GB and collects
# above 80 GB: reserved, minimum free, and maximum space in MB. The rust module keeps a
# dependency layer and a target volume for each of four compile lanes, which for this
# workspace come to tens of gigabytes. The CI cache volume is larger than the cap, because
# a cache that outgrows its volume starts empty on the next job.
gc=20000,0,80000
cache=${XDG_CACHE_HOME:-$HOME/.cache}/tokeira/dagger/$version

case $state in
/* | "$container-state") ;;
*)
	echo "engine.sh: TOKEIRA_ENGINE_STATE must be an absolute path" >&2
	exit 2
	;;
esac

case "$(uname -s)/$(uname -m)" in
Darwin/arm64) platform=darwin_arm64 sha256=5efd7f5cec39093dd10d4035aae8ee87f82403606c0a6d958d74a0edee04171a ;;
Linux/x86_64) platform=linux_amd64 sha256=de2a3ca569c3a955d5ce98d2c4879b67a4459c394a7e1684261ba7152bdb6865 ;;
Linux/aarch64) platform=linux_arm64 sha256=1ef003a4522d4f39c862d6dd360bc2916a605f87aad3dce4988c01f4bcd73358 ;;
*)
	echo "engine.sh: no pinned Dagger CLI for $(uname -s)/$(uname -m)" >&2
	exit 1
	;;
esac

install_cli() {
	[ -x "$cache/dagger" ] && return
	local archive=$cache/dagger_v${version}_$platform.tar.gz
	mkdir -p "$cache"
	curl -fsSLo "$archive" "https://dl.dagger.io/dagger/releases/$version/dagger_v${version}_$platform.tar.gz"
	echo "$sha256  $archive" | shasum -a 256 -c - >&2
	tar -xzf "$archive" -C "$cache" dagger
}

start_engine() {
	# The label records how the container was started, so changing a setting replaces it.
	local settings="$image $state $gc"
	if [ "$(docker inspect -f '{{.State.Running}} {{index .Config.Labels "tokeira.engine"}}' "$container" 2>/dev/null)" != "true $settings" ]; then
		stop_engine
		# An expired cache entry among those the image ships fails every start of this release,
		# so an empty directory hides them.
		docker run -d --privileged --name "$container" --label "tokeira.engine=$settings" \
			--tmpfs /usr/local/share/dagger/entries \
			-v "$state:/var/lib/dagger" "$image" --oci-worker-gc-keepstorage "$gc" >/dev/null
	fi
}

stop_engine() {
	# Stopping gracefully lets the engine close its databases before its state is reused: an
	# engine that is killed wipes its cache when it next starts.
	docker stop -t 30 "$container" >/dev/null 2>&1 || true
	docker rm -f "$container" >/dev/null 2>&1 || true
}

case ${1:-start} in
start)
	install_cli
	start_engine
	# shellcheck disable=SC2016 # $PATH expands where the output is evaluated
	printf 'export PATH=%q:"$PATH"\n' "$cache"
	printf 'export DAGGER_ENGINE=%q DAGGER_NO_NAG=1 DO_NOT_TRACK=1\n' "container+docker://$container"
	;;
cli)
	install_cli
	# shellcheck disable=SC2016 # $PATH expands where the output is evaluated
	printf 'export PATH=%q:"$PATH"\n' "$cache"
	printf 'export DO_NOT_TRACK=1\n'
	;;
stop)
	stop_engine
	;;
*)
	echo "usage: engine.sh [start|cli|stop]" >&2
	exit 2
	;;
esac
