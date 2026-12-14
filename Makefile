SHELL := /bin/bash
# Matches the image referenced by config/manager and the E2E harness.
IMG ?= zookeeper-operator:dev
DEPLOY_CONFIG ?= config/default
UNDEPLOY_CONFIG ?= $(dir $(patsubst %/,%,$(DEPLOY_CONFIG)))undeploy
CLUSTER_RESOURCE := zookeeperclusters.zookeeper.operator.io
DESTROY_TIMEOUT ?= 10m
CERTTOOL ?= cargo run --quiet -p zk-pki --bin certtool --

.PHONY: all
all: build

.PHONY: build
build:
	cargo build --locked -p zk-manager -p zk-pki

.PHONY: fmt
fmt:
	cargo fmt --all

.PHONY: lint
lint:
	cargo fmt --all --check
	cargo clippy --workspace --locked --all-targets -- -D warnings

.PHONY: test
test:
	cargo test --workspace --locked

.PHONY: golden
golden:
	bash hack/golden.sh

.PHONY: test-e2e
test-e2e:
	bash hack/test-e2e.sh

.PHONY: test-helm
test-helm:
	helm lint --namespace zookeeper-operator-system charts/zookeeper-operator-rs
	cargo test --locked -p zk-tests --test chart -- --include-ignored

.PHONY: test-e2e-helm
test-e2e-helm:
	bash hack/test-e2e-helm.sh

.PHONY: docker-build
docker-build:
	docker build -f Dockerfile -t $(IMG) .

.PHONY: chart-sync
chart-sync:
	rm -rf charts/zookeeper-operator-rs/crds
	mkdir -p charts/zookeeper-operator-rs/crds
	shopt -s nullglob; crds=(config/crd/bases/*.yaml); \
		if (( $${#crds[@]} )); then cp "$${crds[@]}" charts/zookeeper-operator-rs/crds/; fi
	cp config/webhook/manifests.yaml charts/zookeeper-operator-rs/generated/webhook.yaml
	cp config/rbac/role.yaml charts/zookeeper-operator-rs/generated/manager-role.yaml

.PHONY: webhook-certs
webhook-certs:
	$(CERTTOOL) renew --force

.PHONY: webhook-ca
webhook-ca:
	$(CERTTOOL) inject-ca

.PHONY: deploy
deploy:
	kubectl create namespace zookeeper-operator-system --dry-run=client -o yaml | kubectl apply -f -
	$(CERTTOOL) bootstrap
	kubectl apply -k "$(DEPLOY_CONFIG)"
	$(CERTTOOL) inject-ca
	kubectl -n zookeeper-operator-system rollout status deployment/zookeeper-operator --timeout=180s
	bash hack/wait-webhook.sh 120

# Removes only the controller plane (RBAC, manager, webhook). The CRD, the
# namespace, ZookeeperCluster instances and their PVCs are preserved. Refuses
# to run while managed instances exist: without the controller their
# finalizers would block deletion. Full teardown is the separate `destroy`.
.PHONY: undeploy
undeploy:
	@crd=$$(kubectl get crd $(CLUSTER_RESOURCE) --ignore-not-found -o name) || exit 1; \
	instances=''; \
	if [ -n "$$crd" ]; then \
		instances=$$(kubectl get $(CLUSTER_RESOURCE) -A -o name) || exit 1; \
	fi; \
	if [ -n "$$instances" ]; then \
		echo "refusing to undeploy: managed ZookeeperCluster instances exist:" >&2; \
		echo "$$instances" >&2; \
		echo "delete the instances first (PVCs follow storage reclaimPolicy)," >&2; \
		echo "or use 'make destroy CONFIRM=yes' to remove everything including the CRD" >&2; \
		exit 1; \
	fi
	kubectl delete -k "$(UNDEPLOY_CONFIG)" --ignore-not-found
	@echo "controller removed; CRD, namespace and PVCs are preserved"

# Wait for finalizers with the manager, RBAC and webhook still available.
# Each deletion phase must complete before the next starts.
.PHONY: destroy
destroy:
	@if [ "$(CONFIRM)" != "yes" ]; then \
		echo "destroy deletes the CRD and every ZookeeperCluster instance; data loss is possible" >&2; \
		echo "re-run with CONFIRM=yes to proceed" >&2; \
		exit 1; \
	fi
	@crd=$$(kubectl get crd $(CLUSTER_RESOURCE) --ignore-not-found -o name) || exit 1; \
	if [ -n "$$crd" ]; then \
		kubectl delete $(CLUSTER_RESOURCE) --all -A --wait --timeout=$(DESTROY_TIMEOUT) || exit 1; \
		remaining=$$(kubectl get $(CLUSTER_RESOURCE) -A -o name) || exit 1; \
		if [ -n "$$remaining" ]; then echo "instances remain: $$remaining" >&2; exit 1; fi; \
	fi
	kubectl delete crd $(CLUSTER_RESOURCE) --ignore-not-found --wait --timeout=$(DESTROY_TIMEOUT)
	kubectl delete -k "$(UNDEPLOY_CONFIG)" --ignore-not-found --wait --timeout=$(DESTROY_TIMEOUT)
	kubectl delete namespace zookeeper-operator-system --ignore-not-found --wait --timeout=$(DESTROY_TIMEOUT)

.PHONY: install-crds
install-crds:
	kubectl apply -f config/crd/bases

.PHONY: sample
sample:
	kubectl apply -f config/samples/zk_v1alpha1_zookeepercluster.yaml

.PHONY: clean
clean:
	cargo clean