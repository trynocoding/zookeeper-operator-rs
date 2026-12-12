package e2e

import (
	"context"
	"encoding/json"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// The E2E suite reads the custom resource through its wire shape instead of
// importing the Go API package. This keeps the test harness independent from
// the Go implementation while still exercising the real CRD.
var zookeeperClusterGVK = schema.GroupVersionKind{
	Group:   "zookeeper.operator.io",
	Version: "v1alpha1",
	Kind:    "ZookeeperCluster",
}

const (
	operationPhaseWaitingForApproval = "WaitingForApproval"
	operationPhaseFailed             = "Failed"
	operationPhaseCompleted          = "Completed"
)

type clusterStatus struct {
	Replicas         int32             `json:"replicas"`
	ReadyReplicas    int32             `json:"readyReplicas"`
	Members          []memberStatus    `json:"members"`
	Conditions       []metav1.Condition `json:"conditions"`
	Operation        operationStatus   `json:"operation"`
	RecoveryReplicas int32             `json:"recoveryReplicas"`
	RecoveryVersion  string            `json:"recoveryVersion"`
	Endpoints        endpointsStatus   `json:"endpoints"`
}

type memberStatus struct {
	ID     int32 `json:"id"`
	Ready  bool  `json:"ready"`
	Synced bool  `json:"synced"`
}

type operationStatus struct {
	Type     string `json:"type"`
	Phase    string `json:"phase"`
	Message  string `json:"message"`
	PlanHash string `json:"planHash"`
}

type endpointsStatus struct {
	External string `json:"external"`
}

type cluster struct {
	Generation int64
	Status     clusterStatus
}

func clusterObject(name string) *unstructured.Unstructured {
	cr := &unstructured.Unstructured{}
	cr.SetGroupVersionKind(zookeeperClusterGVK)
	cr.SetName(name)
	cr.SetNamespace(namespace)
	return cr
}

func readClusterObject(g Gomega, ctx context.Context, name string) *unstructured.Unstructured {
	GinkgoHelper()
	cr := clusterObject(name)
	g.Expect(kube.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, cr)).To(Succeed(), "get %s", name)
	return cr
}

func readCluster(g Gomega, ctx context.Context, name string) *cluster {
	GinkgoHelper()
	cr := readClusterObject(g, ctx, name)
	raw, err := json.Marshal(cr.Object["status"])
	g.Expect(err).NotTo(HaveOccurred())
	var status clusterStatus
	g.Expect(json.Unmarshal(raw, &status)).To(Succeed())
	return &cluster{Generation: cr.GetGeneration(), Status: status}
}