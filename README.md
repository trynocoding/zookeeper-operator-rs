# ZooKeeper Operator（Rust）

这是 `zookeeper.operator.io` 的独立 Rust 实现。它与 Go 实现共享同一个 CRD 身份，但代码、测试、Helm Chart 和发布流水线完全独立。

> **同一集群只能安装其中一个实现。** 两个实现都 watch 同一组 `ZookeeperCluster`，使用相同的 Lease 和 Webhook 配置名。不要同时安装，也不要在同一集群上滚动切换两个 Chart；切换前先卸载当前实现。

## 结构

```
crates/                  Rust workspace
  ensemble-config/       动态成员配置解析
  zk-api/                CRD 数据模型
  zk-build/              配置、StatefulSet、Service、PDB 渲染
  zk-controller/         规划、状态、检查点、删除决策
  zk-ensemble/           ZooKeeper 会话与重配置
  zk-kubernetes/         Kubernetes API 适配
  zk-pki/                certtool 与 Webhook PKI
  zk-manager/            manager 运行入口
third_party/             带本地补丁的 zookeeper-client
config/                  CRD、RBAC、Webhook、Kustomize、示例
charts/zookeeper-operator-rs/
tests/                   JSONL golden fixture、E2E、Chart 测试
docs/                    设计、运维指南、迁移证据
```

## 构建

需要 Rust 1.96.0（由 `rust-toolchain.toml` 固定）和 Docker：

```sh
make build          # cargo build -p zk-manager -p zk-pki
make docker-build   # 默认 zookeeper-operator-rs:dev
```

镜像入口与 Go 实现一致：`/manager` 和 `/certtool`，运行 UID/GID 65532。

## 测试

```sh
make test           # cargo test --workspace --locked
make golden         # 冻结 JSONL fixture 与 Rust 输出比对
make test-e2e       # kind 生命周期测试（需要 Docker、kind、kubectl、Go）
make test-helm      # Helm lint + 渲染一致性
make test-e2e-helm   # kind 上的 Helm/PKI 生命周期
```

`tests/` 是自包含的 Go 测试模块，只用于测试 Kubernetes 和 ZooKeeper，不 import 任何 Go 产品代码。产品构建和发布不依赖 Go。

私有仓库的 CI runner 只有 2 vCPU/7 GB，无法承载 `zk_production.yaml` 的 5 个成员（每个 1 CPU、2 GiB JVM 堆），因此该 job 使用 `E2E_LABEL_FILTER=!zk_production` 跳过它。在 4 vCPU/16 GB 或更大的集群上单独运行：

```sh
E2E_LABEL_FILTER=zk_production make test-e2e
```

## 部署

```sh
make deploy         # Kustomize + certtool bootstrap/inject-ca
make sample
kubectl get zk -w
```

或使用 Helm：

```sh
helm install zookeeper-operator charts/zookeeper-operator-rs \
  --namespace zookeeper-operator-system --create-namespace
```

Chart 默认镜像名会在发布时替换为 `ghcr.io/<org>/zookeeper-operator-rs`。安装前请确认目标集群没有另一个实现。

## 发布

推送 `v*` tag 触发 `.github/workflows/release.yaml`：

- 多架构镜像 `ghcr.io/<org>/zookeeper-operator-rs`（amd64/arm64）
- OCI Chart `ghcr.io/<org>/charts/zookeeper-operator-rs`
- GitHub Release、SBOM 与 cosign 签名

版本从 `0.1.0` 起步，使用独立 semver。

## 兼容性

- API 组、Kind、内部资源名、Lease 名、Webhook 路径与 Go 实现保持一致，便于用户选择实现。
- CRD schema 由本仓库的 `config/crd/bases/` 维护；这是版本化契约，修改时需要同步 `zk-api`、示例和 Chart 副本。
- 指标和日志不承诺与 Go 实现逐字节一致。迁移期的对照证据保存在 [docs/parity](docs/parity/README.md)。
- 详细使用说明见 [docs/operator-guide.md](docs/operator-guide.md)。

## 许可

Apache-2.0。`third_party/zookeeper-client` 为 MIT，归属和本地改动见 [NOTICE](NOTICE) 与 [LOCAL-CHANGES.md](third_party/zookeeper-client/LOCAL-CHANGES.md)。