include versions.env

KIND_CLUSTER := bdd-mesh-1
CTX          := kind-$(KIND_CLUSTER)
KUBECTL      := kubectl --context $(CTX)
HELM         := helm --kube-context $(CTX)

.DEFAULT_GOAL := help

.PHONY: help
help: ## Show this help
	@grep -hE '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2}'

# Each tool must exist and match its pin in versions.env.
.PHONY: tools-check
tools-check: ## Check that kind, kubectl, helm, jq and yq match their pins
	@fail=0; \
	chk() { if ! command -v "$$1" >/dev/null 2>&1; then printf 'MISSING  %s (want %s)\n' "$$1" "$$3"; fail=1; \
		elif [ "$$2" != "$$3" ]; then printf 'WRONG    %s: want %s, got %s\n' "$$1" "$$3" "$$2"; fail=1; \
		else printf 'OK       %s %s\n' "$$1" "$$2"; fi; }; \
	chk kind "$$(kind version 2>/dev/null | awk '{print $$2}')" $(KIND_VERSION); \
	chk kubectl "$$(kubectl version --client -o json 2>/dev/null | jq -r '.clientVersion.gitVersion')" $(KUBECTL_VERSION); \
	chk helm "$$(helm version --template '{{.Version}}' 2>/dev/null)" $(HELM_VERSION); \
	chk jq "$$(jq --version 2>/dev/null | sed 's/^jq-//')" $(JQ_VERSION); \
	chk yq "$$(yq --version 2>/dev/null | awk '{print $$NF}')" $(YQ_VERSION); \
	exit $$fail

.PHONY: cluster-up
cluster-up: tools-check ## Create the kind cluster bdd-mesh-1
	kind create cluster --name $(KIND_CLUSTER) --config kind/cluster-1.yaml --image $(KIND_NODE_IMAGE)

.PHONY: cluster-down
cluster-down: ## Delete the kind cluster bdd-mesh-1
	kind delete cluster --name $(KIND_CLUSTER)

# --repo keeps the user's global Helm repo list unchanged.
.PHONY: istio-install
istio-install: ## Install Istio (base + istiod) with the baseline mesh config
	$(HELM) upgrade --install istio-base base --repo $(ISTIO_HELM_REPO) -n istio-system --create-namespace \
		--version $(ISTIO_VERSION) --wait
	$(HELM) upgrade --install istiod istiod --repo $(ISTIO_HELM_REPO) -n istio-system \
		--version $(ISTIO_VERSION) -f istio/values.yaml --wait

.PHONY: baseline-apply
baseline-apply: ## Apply the deny-all policy and STRICT mTLS in istio-system
	$(KUBECTL) apply -f istio/baseline.yaml

.PHONY: gateway-install
gateway-install: ## Install the Istio ingress gateway and its allow policy in istio-ingress
	$(HELM) upgrade --install istio-ingress gateway --repo $(ISTIO_HELM_REPO) -n istio-ingress --create-namespace \
		--version $(ISTIO_VERSION) -f istio/gateway-values.yaml --wait
	$(KUBECTL) apply -f istio/gateway-baseline.yaml

# The clusters file names each cluster's context and, optionally, its kubeconfig.
# Pass another file to test other clusters: make bdd CLUSTERS=clusters.other.yaml
CLUSTERS ?= clusters.yaml

.PHONY: check
check: tools-check ## Check the five baseline settings on every cluster in $(CLUSTERS)
	@sh scripts/check-clusters.sh $(CLUSTERS)

.PHONY: cluster-ready
cluster-ready: tools-check ## Fail fast unless the baseline passes and istiod and the gateway are ready
	@sh scripts/check-clusters.sh $(CLUSTERS) --istiod --gateway

# ---- Tests ----

GO_FILES = $(shell find . -name '*.go')
# golines calls gofumpt by name, so the pinned gofumpt is installed into .bin/ first.
GOBIN_DIR = $(CURDIR)/.bin
GOFUMPT = $(GOBIN_DIR)/gofumpt
GOIMPORTS = go run golang.org/x/tools/cmd/goimports@$(GOIMPORTS_VERSION) -local github.com/adilfulara/bdd-mesh
GOLINES = PATH="$(GOBIN_DIR):$$PATH" go run github.com/segmentio/golines@$(GOLINES_VERSION) -m $(GO_MAX_LINE) --base-formatter=gofumpt

$(GOFUMPT): versions.env
	GOBIN=$(GOBIN_DIR) go install mvdan.cc/gofumpt@$(GOFUMPT_VERSION)

.PHONY: fmt
fmt: $(GOFUMPT) ## Format Go code with goimports, golines and gofumpt
	$(GOIMPORTS) -w $(GO_FILES)
	$(GOLINES) -w $(GO_FILES)

.PHONY: fmt-check
fmt-check: $(GOFUMPT) ## Fail if any Go file is not formatted
	@out="$$($(GOIMPORTS) -l $(GO_FILES); $(GOFUMPT) -l $(GO_FILES); $(GOLINES) -l $(GO_FILES))"; \
	if [ -n "$$out" ]; then echo "Not formatted (run make fmt):"; echo "$$out" | sort -u; exit 1; fi

.PHONY: test
test: ## Run the unit tests (pkg, internal, cmd and steps) with the race detector
	go test -race -count=1 ./pkg/... ./internal/... ./cmd/... ./test/bdd/steps/...

# The config file sets the suite timeouts, log level, gateway and vars. Pass another file: make bdd CONFIG=my-bdd.yaml
CONFIG ?= bdd.yaml

# Optional label value for mesh.lab/run on namespaces created by make bdd.
RUN_ID ?=

# Run one feature file: make bdd FEATURE=features/no-route.feature (relative to test/bdd/).
FEATURE ?=
BDD_ARGS = $(if $(FEATURE),-args -godog.paths=$(FEATURE))

.PHONY: bdd
bdd: cluster-ready ## Run the godog suite against the cluster (reports in test/bdd/reports/)
	MESH_CLUSTERS=$(abspath $(CLUSTERS)) MESH_CONFIG=$(abspath $(CONFIG)) BDD_RUN_ID=$(RUN_ID) go test ./test/bdd -count=1 -timeout 1h -v $(BDD_ARGS)

# Sweep left-over scenario namespaces (dry run unless DELETE=1; needs RUN_ID or OLDER_THAN).
CLUSTER         ?=
OLDER_THAN      ?=
EXTRA_RESOURCES ?=
DELETE          ?=

SWEEP_ARGS := -clusters $(CLUSTERS)
ifneq ($(CLUSTER),)
SWEEP_ARGS += -cluster $(CLUSTER)
endif
ifneq ($(RUN_ID),)
SWEEP_ARGS += -run $(RUN_ID)
endif
ifneq ($(OLDER_THAN),)
SWEEP_ARGS += -older-than $(OLDER_THAN)
endif
ifneq ($(EXTRA_RESOURCES),)
SWEEP_ARGS += -extra-resources $(EXTRA_RESOURCES)
endif
ifeq ($(DELETE),1)
SWEEP_ARGS += -delete
endif

.PHONY: sweep
sweep: ## List or delete left-over test objects (dry run unless DELETE=1; needs RUN_ID or OLDER_THAN)
	go run ./cmd/sweep $(SWEEP_ARGS)

# ---- Task 2: prove the mesh model by hand ----

ECHO_URL := http://echo.ns-server.svc.cluster.local:8000/get

.PHONY: demo-up
demo-up: ## Deploy echo, curl and curl-other, and wait until all pods are Ready
	$(KUBECTL) apply -f manifests/workloads.yaml
	$(KUBECTL) -n ns-server rollout status deploy/echo --timeout=180s
	$(KUBECTL) -n ns-client rollout status deploy/curl --timeout=180s
	$(KUBECTL) -n ns-client rollout status deploy/curl-other --timeout=180s
	$(KUBECTL) -n ns-server wait --for=condition=Ready pod -l app=echo --timeout=180s
	$(KUBECTL) -n ns-client wait --for=condition=Ready pod --all --timeout=180s

# The WorkloadEntry takes the live echo pod IP and labels. The principal uses meshConfig.trustDomain.
.PHONY: demo-approve
demo-approve: ## Write the ServiceEntry, WorkloadEntry and AuthorizationPolicy for curl -> echo
	@set -e; \
	td=$$($(KUBECTL) -n istio-system get cm istio -o json | jq -r '.data.mesh' | yq '.trustDomain // "cluster.local"'); \
	echo "trust domain: $$td"; \
	sed "s|TRUST_DOMAIN|$$td|" manifests/approval.yaml | $(KUBECTL) apply -f -; \
	$(KUBECTL) -n ns-server get pod -l app=echo -o json | jq '.items[0]' | jq -f manifests/workloadentry.jq | $(KUBECTL) apply -f -

.PHONY: demo-check
demo-check: ## Call echo from curl (want 200) and curl-other (want 403)
	@set -u; \
	call() { pod=$$($(KUBECTL) -n ns-client get pod -l app=$$1 -o json | jq -r '.items[0].metadata.name'); \
		code=$$($(KUBECTL) -n ns-client exec $$pod -c curl -- curl -s -o /dev/null -w '%{http_code}' --max-time 10 $(ECHO_URL)); rc=$$?; \
		printf '%s: HTTP %s, curl exit %s\n' "$$1" "$$code" "$$rc" >&2; printf '%s' "$$code"; }; \
	a=$$(call curl); b=$$(call curl-other); \
	[ "$$a" = 200 ] && [ "$$b" = 403 ] && echo PASS || { echo "FAIL: want curl=200, curl-other=403"; exit 1; }

.PHONY: demo-unexport
demo-unexport: ## Delete only the WorkloadEntry echo (undo the endpoint; run demo-approve to restore)
	$(KUBECTL) -n ns-server delete workloadentry echo

.PHONY: demo-inspect
demo-inspect: ## Print the evidence: bodies, DNS answer, ServiceEntry status, Envoy endpoints
	@echo '== curl-other body'; \
	pod=$$($(KUBECTL) -n ns-client get pod -l app=curl-other -o json | jq -r '.items[0].metadata.name'); \
	$(KUBECTL) -n ns-client exec $$pod -c curl -- curl -s $(ECHO_URL); echo; \
	echo '== curl -v (resolved IP)'; \
	pod=$$($(KUBECTL) -n ns-client get pod -l app=curl -o json | jq -r '.items[0].metadata.name'); \
	$(KUBECTL) -n ns-client exec $$pod -c curl -- curl -sv -o /dev/null $(ECHO_URL) 2>&1 | grep -E '^\* (Host|Trying|Connected|Established)'; \
	echo '== ServiceEntry status'; \
	$(KUBECTL) -n ns-server get serviceentry echo -o json | jq '{addresses: .spec.addresses, status: .status}'; \
	echo '== echo Service ClusterIP'; \
	$(KUBECTL) -n ns-server get svc echo -o json | jq -r '.spec.clusterIP'; \
	echo '== echo pod IP'; \
	$(KUBECTL) -n ns-server get pod -l app=echo -o json | jq -r '.items[0].status.podIP'; \
	echo '== envoy clusters (curl sidecar)'; \
	$(KUBECTL) -n ns-client exec $$pod -c istio-proxy -- pilot-agent request GET clusters | grep 'echo.ns-server.svc.cluster.local' | grep -E '::(cx_active|rq_total|health_flags|hostname|region|zone)|::[0-9.]+:[0-9]+::(cx_active|rq_total|health_flags)' ; \
	echo '== envoy endpoints, addresses only'; \
	$(KUBECTL) -n ns-client exec $$pod -c istio-proxy -- pilot-agent request GET clusters | grep '^outbound|8000||echo.ns-server.svc.cluster.local::[0-9.]*:[0-9]*::cx_active' ; \
	echo '== envoy EDS endpoint detail'; \
	$(KUBECTL) -n ns-client exec $$pod -c istio-proxy -- pilot-agent request GET 'config_dump?include_eds=true' 2>/dev/null | jq '[.configs[] | select(."@type" | endswith("EndpointsConfigDump")) | .dynamic_endpoint_configs[].endpoint_config | select(.cluster_name == "outbound|8000||echo.ns-server.svc.cluster.local")]'; \
	echo '== all echo-host cluster names'; \
	$(KUBECTL) -n ns-client exec $$pod -c istio-proxy -- pilot-agent request GET clusters | grep 'echo.ns-server.svc.cluster.local::observability_name'

.PHONY: demo-down
demo-down: ## Delete the namespaces ns-server and ns-client
	$(KUBECTL) delete namespace ns-server ns-client
