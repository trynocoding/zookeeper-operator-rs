# ZooKeeper Operator

ZooKeeper Operator 用 Rust 编写，在 Kubernetes 上管理 Apache ZooKeeper 3.8.x 和 3.9.x。通过一个 `ZookeeperCluster` 资源声明副本数、镜像、存储和客户端访问方式，Operator 负责创建集群、逐个调整投票成员、滚动更新以及计划停机后的恢复。

项目尚未发布。以下步骤从当前源码构建镜像，在干净的测试集群中部署。生产使用前请阅读[支持范围](docs/operator-guide.md#支持的边界)和[安全策略](SECURITY.md)。

## 快速开始

以下示例使用 Kubernetes 1.34+ 的本地 kind 集群。需要 Rust 1.96.0、Make、Docker、kind 和 kubectl，以及创建 CRD、RBAC 和准入 Webhook 的权限。已有集群的安装方式见 [Helm 安装](docs/operator-guide.md#helm-安装)。

**每个集群只安装一套 Operator。** 如果已有控制器管理 `zookeeper.operator.io` 下的资源，请使用独立测试集群。默认部署将控制器放在 `zookeeper-operator-system`，只管理 `default` 命名空间中的实例。

### 安装控制器

在仓库根目录执行以下命令。创建 kind 集群会切换当前 kubectl 上下文。

```bash
kind create cluster --name zk-demo --image kindest/node:v1.35.0
kubectl config current-context  # 应为 kind-zk-demo
make docker-build
kind load docker-image zookeeper-operator:dev --name zk-demo
make deploy
```

`make deploy` 会等待控制器就绪并探测准入 Webhook。此时还没有 ZooKeeper 实例。

### 创建三个 ZooKeeper 副本

[基础示例](config/samples/zk_v1alpha1_zookeepercluster.yaml)为每个副本申请一个 5 GiB 的数据卷。默认的单节点 kind 集群仅用于功能测试，三个副本共享同一个 Kubernetes 节点。先检查存储类。以下命令假设 kind 提供 `standard`，通过管道替换示例中的 `local-path`。如果名称不同，请改用实际可用的存储类。

```bash
kubectl get storageclass
sed 's/storageClassName: local-path/storageClassName: standard/' \
  config/samples/zk_v1alpha1_zookeepercluster.yaml | kubectl apply -f -
kubectl -n default wait --for=condition=Available zk/zk --timeout=5m
kubectl -n default get zk,pods,pvc
```

首次创建后，检查 `zk-0` 到 `zk-2` 是否全部就绪。集群内客户端可通过 `zk-client.default.svc:2181` 连接。若等待超时，运行 `kubectl -n default describe zk zk` 查看条件和事件，再检查 PVC 是否已绑定。

修改副本数或配置后，旧的 `Available=True` 可能暂时保留。按[等待当前配置生效](config/samples/README.md#等待当前配置生效)核对本次变更，再继续下一步操作。

### 清理测试实例

以下命令只适用于上面的测试环境。先在控制器运行期间删除实例，等待清理完成后再卸载控制器。

```bash
kubectl -n default delete zk zk
make undeploy
```

基础示例保留 PVC，`make undeploy` 也会保留 CRD 和命名空间。删除 kind 集群会丢失其中的本地数据。需要复用数据时请先阅读[数据保留与恢复](docs/operator-guide.md#数据保留与恢复)。

## 使用与维护

- [操作指南](docs/operator-guide.md)介绍 API、状态条件、升级审批、存储和故障恢复。
- [示例指南](config/samples/README.md)提供扩缩容、停机恢复、客户端 TLS 和 JAAS 认证等操作步骤。
- [Webhook 证书管理](docs/design/0004-webhook-certificates.md)说明签发、续期、备份和换根流程。
- [贡献指南](CONTRIBUTING.md)介绍工作区结构、构建、测试和发布流程。

## 许可

项目采用 Apache-2.0 许可。`third_party/zookeeper-client` 采用 MIT 许可，归属和本地修改见 [NOTICE](NOTICE) 与[补丁说明](third_party/zookeeper-client/LOCAL-CHANGES.md)。
