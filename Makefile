SHELL := /bin/bash
IMG ?= zookeeper-operator-rs:dev
DEPLOY_CONFIG ?= config/default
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
	cd tests && ZK_TEST_HELM=1 go test ./chart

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

.PHONY: undeploy
undeploy:
	kubectl delete -k "$(DEPLOY_CONFIG)" --ignore-not-found

.PHONY: install-crds
install-crds:
	kubectl apply -f config/crd/bases

.PHONY: sample
sample:
	kubectl apply -f config/samples/zk_v1alpha1_zookeepercluster.yaml

.PHONY: clean
clean:
	cargo clean