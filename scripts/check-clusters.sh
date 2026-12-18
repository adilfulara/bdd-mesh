#!/bin/sh
# Check the mesh baseline on every cluster in a clusters file. With --istiod, also wait up
# to 60s for istiod. With --gateway, also wait up to 60s for istio-ingress. Each setting
# prints PASS or FAIL; the script fails if any check fails.
# A failed kubectl call stops the script at once.
# Usage: scripts/check-clusters.sh <clusters.yaml> [--istiod] [--gateway]
set -eu

file=$1
shift
istiod=0
gateway=0
for arg in "$@"; do
	case $arg in
	--istiod) istiod=1 ;;
	--gateway) gateway=1 ;;
	*)
		printf 'ERROR: unknown flag %s\n' "$arg" >&2
		exit 1
		;;
	esac
done
dir=$(cd "$(dirname "$file")" && pwd)
fail=0

chk() {
	if [ "$2" = "$3" ]; then
		printf 'PASS  %s = %s\n' "$1" "$2"
	else
		printf 'FAIL  %s: want %s, got %s\n' "$1" "$3" "$2"
		fail=1
	fi
}

check_cluster() {
	name=$1 ctx=$2 kubeconfig=$3
	case $kubeconfig in
	'') ;;
	/*) ;;
	'~/'*) kubeconfig=$HOME/${kubeconfig#'~/'} ;;
	*) kubeconfig=$dir/$kubeconfig ;;
	esac
	set -- --context "$ctx"
	[ -z "$kubeconfig" ] || set -- "$@" --kubeconfig "$kubeconfig"
	kc() {
		out=$(kubectl "$@") || {
			printf 'ERROR: kubectl %s failed for cluster %s\n' "$*" "$name" >&2
			exit 1
		}
		printf '%s' "$out"
	}
	printf '== cluster %s (context %s)\n' "$name" "$ctx"
	cm=$(kc "$@" -n istio-system get cm istio -o json)
	ap=$(kc "$@" -n istio-system get authorizationpolicy -o json)
	pa=$(kc "$@" -n istio-system get peerauthentication -o json)
	mesh=$(printf '%s' "$cm" | jq -r '.data.mesh' | yq -o=json '.')
	chk outboundTrafficPolicy.mode \
		"$(printf '%s' "$mesh" | jq -r '.outboundTrafficPolicy.mode // "unset"')" REGISTRY_ONLY
	chk defaultServiceExportTo \
		"$(printf '%s' "$mesh" | jq -c '.defaultServiceExportTo // "unset"')" '["."]'
	chk ISTIO_META_DNS_CAPTURE \
		"$(printf '%s' "$mesh" | jq -r '.defaultConfig.proxyMetadata.ISTIO_META_DNS_CAPTURE // "unset"')" true
	chk deny-all-AuthorizationPolicy \
		"$(printf '%s' "$ap" | jq -r '[.items[] | select((.spec // {}) == {})] | if length > 0 then "present" else "missing" end')" present
	chk STRICT-PeerAuthentication \
		"$(printf '%s' "$pa" | jq -r '[.items[] | select(((.spec.selector.matchLabels // {}) | length) == 0 and ((.spec.portLevelMtls // {}) | length) == 0 and .spec.mtls.mode == "STRICT")] | if length > 0 then "present" else "missing" end')" present
	if [ "$istiod" -eq 1 ]; then
		if kubectl "$@" -n istio-system rollout status deploy/istiod --timeout=60s >/dev/null; then
			printf 'PASS  istiod is ready\n'
		else
			printf 'FAIL  istiod is not ready. Run: make cluster-up istio-install baseline-apply gateway-install\n'
			fail=1
		fi
	fi
	if [ "$gateway" -eq 1 ]; then
		if kubectl "$@" -n istio-ingress rollout status deploy/istio-ingress --timeout=60s >/dev/null; then
			printf 'PASS  istio-ingress is ready\n'
		else
			printf 'FAIL  istio-ingress is not ready. Run: make gateway-install\n'
			fail=1
		fi
	fi
}

rows=$(yq -o=json '.clusters' "$file" | jq -r '.[] | [.name, .context, (.kubeconfig // "")] | @tsv')
tab=$(printf '\t')
while IFS=$tab read -r name ctx kubeconfig; do
	check_cluster "$name" "$ctx" "$kubeconfig"
done <<ROWS
$rows
ROWS
exit $fail
