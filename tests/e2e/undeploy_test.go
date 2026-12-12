package e2e

import (
	"context"
	"os"
	"os/exec"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// makeTarget runs a Makefile target against the suite's disposable cluster.
// KUBECONFIG, DEPLOY_CONFIG and CERTTOOL are inherited from the harness.
func makeTarget(ctx context.Context, target string) (string, error) {
	GinkgoHelper()
	cmd := exec.CommandContext(ctx, "make", "-C", "../..", target)
	cmd.Env = append(os.Environ(), "KUBECONFIG="+kubeconfig)
	cmd.WaitDelay = 10 * time.Second
	return commandOutput(cmd)
}

var _ = Describe("Uninstall data retention", Serial, func() {
	It("preserves the CRD, namespace and PVCs across a controller uninstall", Label("undeploy-retention"), SpecTimeout(12*time.Minute), func(ctx SpecContext) {
		name := create(ctx, readSample("zk_v1alpha1_zookeepercluster.yaml"))
		waitMembers(ctx, name, 3)
		plainRoundTrip(ctx, name)
		before := claimUIDs(ctx, name, 3)

		// The refusal assertion itself can fail after a destructive uninstall.
		DeferCleanup(func(ctx SpecContext) {
			err := kube.Get(ctx, client.ObjectKey{Namespace: "zookeeper-operator-system", Name: "zookeeper-operator"}, &appsv1.Deployment{})
			if apierrors.IsNotFound(err) {
				output, err := makeTarget(ctx, "deploy")
				Expect(err).NotTo(HaveOccurred(), "redeploy after failed spec: %s", output)
			} else {
				Expect(err).NotTo(HaveOccurred())
			}
		}, NodeTimeout(5*time.Minute))
		By("refusing to uninstall while a managed instance exists")
		_, err := makeTarget(ctx, "undeploy")
		Expect(err).To(HaveOccurred(), "undeploy must refuse while instances exist")
		Expect(err.Error()).To(ContainSubstring("refusing to undeploy"))
		Expect(kube.Get(ctx, client.ObjectKey{Namespace: "zookeeper-operator-system", Name: "zookeeper-operator"}, &appsv1.Deployment{})).To(Succeed())

		By("deleting the instance; Retain keeps the PVCs")
		deleteCluster(ctx, name)
		Expect(claimUIDs(ctx, name, 3)).To(Equal(before))

		By("uninstalling only the controller plane")
		_, err = makeTarget(ctx, "undeploy")
		Expect(err).NotTo(HaveOccurred())

		crd := &unstructured.Unstructured{}
		crd.SetGroupVersionKind(schema.GroupVersionKind{Group: "apiextensions.k8s.io", Version: "v1", Kind: "CustomResourceDefinition"})
		Expect(kube.Get(ctx, client.ObjectKey{Name: "zookeeperclusters.zookeeper.operator.io"}, crd)).To(Succeed(), "the CRD must survive undeploy")
		Expect(kube.Get(ctx, client.ObjectKey{Name: "zookeeper-operator-system"}, &corev1.Namespace{})).To(Succeed(), "the namespace must survive undeploy")
		err = kube.Get(ctx, client.ObjectKey{Namespace: "zookeeper-operator-system", Name: "zookeeper-operator"}, &appsv1.Deployment{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the manager Deployment must be gone")
		webhook := &unstructured.Unstructured{}
		webhook.SetGroupVersionKind(schema.GroupVersionKind{Group: "admissionregistration.k8s.io", Version: "v1", Kind: "ValidatingWebhookConfiguration"})
		err = kube.Get(ctx, client.ObjectKey{Name: "zookeeper-operator-validating-webhook-configuration"}, webhook)
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the webhook configuration must be gone")
		Expect(claimUIDs(ctx, name, 3)).To(Equal(before), "PVC UIDs must not change across undeploy")

		By("reinstalling and converging a fresh cluster")
		_, err = makeTarget(ctx, "deploy")
		Expect(err).NotTo(HaveOccurred())
		cr := readSample("zk_v1alpha1_zookeepercluster.yaml")
		Expect(unstructured.SetNestedField(cr.Object, "zk-reinstall", "metadata", "name")).To(Succeed())
		reinstalled := create(ctx, cr)
		waitMembers(ctx, reinstalled, 3)
		plainRoundTrip(ctx, reinstalled)
	})
})
