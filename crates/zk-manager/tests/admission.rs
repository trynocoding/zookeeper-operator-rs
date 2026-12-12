//! Native admission-webhook tests.
//!
//! `evaluate` is the pure AdmissionReview handler; these pin the cross-field
//! and immutability rules that the CRD's structural schema cannot express.

use serde_json::{Value, json};
use zk_manager::admission::evaluate;

fn cluster(spec: Value) -> Value {
    json!({
        "apiVersion": "zookeeper.operator.io/v1alpha1",
        "kind": "ZookeeperCluster",
        "metadata": {"name": "zk", "namespace": "default"},
        "spec": spec,
    })
}

fn valid_spec() -> Value {
    json!({
        "replicas": 3,
        "image": {"repository": "zookeeper", "tag": "3.9.7"},
        "config": {"adminServer": {"port": 8080}},
        "storage": {"data": {"size": "1Gi", "reclaimPolicy": "Retain"}}
    })
}

fn review(operation: &str, object: Value, old: Option<Value>) -> Vec<u8> {
    let mut request = json!({"uid": "test-uid", "operation": operation, "object": object});
    if let Some(old) = old {
        request["oldObject"] = old;
    }
    serde_json::to_vec(&json!({
        "apiVersion": "admission.k8s.io/v1",
        "kind": "AdmissionReview",
        "request": request,
    }))
    .unwrap()
}

fn decide(body: &[u8]) -> Value {
    evaluate("application/json", body)
}

fn allowed(response: &Value) -> bool {
    response["response"]["allowed"].as_bool().unwrap_or(false)
}

fn message(response: &Value) -> String {
    response["response"]["status"]["message"]
        .as_str()
        .unwrap_or_default()
        .to_owned()
}

#[test]
fn accepts_a_valid_create() {
    let body = review("CREATE", cluster(valid_spec()), None);
    assert!(allowed(&decide(&body)), "{}", message(&decide(&body)));
}

#[test]
fn rejects_a_name_over_54_bytes() {
    let mut c = cluster(valid_spec());
    c["metadata"]["name"] = json!("a".repeat(55));
    let response = decide(&review("CREATE", c, None));
    assert!(!allowed(&response));
    assert!(message(&response).contains("54"), "{}", message(&response));
}

#[test]
fn rejects_a_non_dns1035_name() {
    let mut c = cluster(valid_spec());
    c["metadata"]["name"] = json!("Invalid_Name");
    assert!(!allowed(&decide(&review("CREATE", c, None))));
}

#[test]
fn rejects_paused_and_stopped_together() {
    let mut spec = valid_spec();
    spec["operation"] = json!({"paused": true, "stopped": true});
    let response = decide(&review("CREATE", cluster(spec), None));
    assert!(!allowed(&response));
    assert!(message(&response).contains("paused and stopped"));
}

#[test]
fn rejects_stopped_with_ephemeral_storage() {
    let mut spec = valid_spec();
    spec["operation"] = json!({"stopped": true});
    spec["storage"]["data"]["ephemeral"] = json!(true);
    let response = decide(&review("CREATE", cluster(spec), None));
    assert!(!allowed(&response));
    assert!(message(&response).contains("persistent"));
}

#[test]
fn rejects_adminserver_port_conflict() {
    let mut spec = valid_spec();
    spec["config"]["adminServer"]["port"] = json!(2181);
    let response = decide(&review("CREATE", cluster(spec), None));
    assert!(!allowed(&response));
    assert!(message(&response).contains("conflicts"));
}

#[test]
fn rejects_admin_and_metrics_sharing_a_port() {
    let mut spec = valid_spec();
    spec["config"]["adminServer"]["port"] = json!(8080);
    spec["config"]["metrics"] = json!({"enabled": true, "port": 8080});
    let response = decide(&review("CREATE", cluster(spec), None));
    assert!(!allowed(&response));
    assert!(message(&response).contains("different ports"));
}

#[test]
fn rejects_reserved_config_extra_key() {
    let mut spec = valid_spec();
    spec["config"]["extra"] = json!({"dataDir": "/tmp"});
    let response = decide(&review("CREATE", cluster(spec), None));
    assert!(!allowed(&response));
    assert!(message(&response).contains("config.extra"));
}

#[test]
fn rejects_unimplemented_servicemonitor() {
    let mut spec = valid_spec();
    spec["observability"] = json!({"metrics": {"serviceMonitor": true}});
    let response = decide(&review("CREATE", cluster(spec), None));
    assert!(!allowed(&response));
    assert!(message(&response).contains("ServiceMonitor"));
}

#[test]
fn rejects_client_tls_without_adminserver() {
    let mut spec = valid_spec();
    spec["clientTLS"] = json!({"secretName": "zk-tls"});
    spec["config"]["adminServer"]["enabled"] = json!(false);
    let response = decide(&review("CREATE", cluster(spec), None));
    assert!(!allowed(&response));
    assert!(message(&response).contains("AdminServer"));
}

#[test]
fn rejects_storage_size_change_on_update() {
    let old = cluster(valid_spec());
    let mut new_spec = valid_spec();
    new_spec["storage"]["data"]["size"] = json!("2Gi");
    let response = decide(&review("UPDATE", cluster(new_spec), Some(old)));
    assert!(!allowed(&response));
}

#[test]
fn rejects_adding_client_tls_on_update() {
    let old = cluster(valid_spec());
    let mut new_spec = valid_spec();
    new_spec["clientTLS"] = json!({"secretName": "zk-tls"});
    let response = decide(&review("UPDATE", cluster(new_spec), Some(old)));
    assert!(!allowed(&response));
    assert!(message(&response).contains("immutable"));
}

#[test]
fn allows_metadata_only_update() {
    // A finalizer/annotation change must not re-validate the spec.
    let old = cluster(valid_spec());
    let mut new = cluster(valid_spec());
    new["metadata"]["finalizers"] = json!(["zookeeper.operator.io/finalizer"]);
    let response = decide(&review("UPDATE", new, Some(old)));
    assert!(allowed(&response), "{}", message(&response));
}

#[test]
fn rejects_a_non_json_content_type() {
    let response = evaluate("text/plain", b"{}");
    assert!(!allowed(&response));
}

#[test]
fn allows_delete_of_a_valid_object() {
    let response = decide(&review("DELETE", Value::Null, Some(cluster(valid_spec()))));
    assert!(allowed(&response), "{}", message(&response));
}
