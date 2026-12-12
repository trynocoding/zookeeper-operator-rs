//! API-operation tests against an in-process mock API server.
//!
//! A tower service is injected into `kube::Client`, so these exercise the real
//! request/response path (optimistic-lock retries, eviction status mapping,
//! UID preconditions) without a cluster.

use std::{
    collections::VecDeque,
    convert::Infallible,
    sync::{Arc, Mutex},
};

use bytes::Bytes;
use http::{Response, StatusCode};
use http_body_util::{BodyExt, Full};
use k8s_openapi::api::core::v1::Pod;
use serde_json::{Value, json};
use tower::service_fn;
use zk_api::ZookeeperCluster;
use zk_controller::FINALIZER;
use zk_kubernetes::{EvictionOutcome, Kubernetes};

#[derive(Clone)]
struct Canned {
    status: u16,
    body: Value,
}

#[derive(Default)]
struct MockState {
    requests: Vec<(String, String, Option<Value>)>,
    responses: VecDeque<Canned>,
}

/// A Kubernetes client whose every request pops the next canned response and
/// is recorded for assertions.
fn mock_kube(responses: Vec<Canned>) -> (Kubernetes, Arc<Mutex<MockState>>) {
    let state = Arc::new(Mutex::new(MockState {
        requests: Vec::new(),
        responses: responses.into(),
    }));
    let svc = service_fn({
        let state = state.clone();
        move |req: http::Request<kube::client::Body>| {
            let state = state.clone();
            async move {
                let (parts, body) = req.into_parts();
                let bytes = body.collect().await.expect("body collects").to_bytes();
                if parts.method == http::Method::PATCH {
                    assert_eq!(
                        parts.headers["content-type"],
                        "application/merge-patch+json"
                    );
                }
                let parsed = serde_json::from_slice::<Value>(&bytes).ok();
                let canned = {
                    let mut st = state.lock().unwrap();
                    st.requests.push((
                        parts.method.to_string(),
                        parts.uri.path().to_string(),
                        parsed,
                    ));
                    st.responses.pop_front().unwrap_or(Canned {
                        status: 200,
                        body: json!({}),
                    })
                };
                let response = Response::builder()
                    .status(StatusCode::from_u16(canned.status).unwrap())
                    .header("content-type", "application/json")
                    .body(Full::new(Bytes::from(
                        serde_json::to_vec(&canned.body).unwrap(),
                    )))
                    .unwrap();
                Ok::<_, Infallible>(response)
            }
        }
    });
    let client = kube::Client::new(svc, "default");
    (Kubernetes::from_client(client), state)
}

fn live_cluster(finalizers: Vec<&str>, rv: &str) -> Value {
    json!({
        "apiVersion": "zookeeper.operator.io/v1alpha1",
        "kind": "ZookeeperCluster",
        "metadata": {
            "name": "zk", "namespace": "default", "uid": "cluster-uid",
            "resourceVersion": rv, "finalizers": finalizers
        },
        "spec": {"replicas": 3},
        "status": {}
    })
}

fn conflict() -> Canned {
    Canned {
        status: 409,
        body: json!({
            "kind": "Status", "apiVersion": "v1", "status": "Failure",
            "message": "the object has been modified; please apply your changes to the latest version",
            "reason": "Conflict", "code": 409
        }),
    }
}

fn ok(body: Value) -> Canned {
    Canned { status: 200, body }
}

fn cluster_fixture() -> ZookeeperCluster {
    serde_json::from_value(live_cluster(vec![], "99")).unwrap()
}

#[tokio::test]
async fn ensure_finalizer_retries_conflict_and_preserves_foreign_finalizers() {
    let (kube, state) = mock_kube(vec![
        ok(live_cluster(vec![], "100")),
        conflict(),
        ok(live_cluster(vec!["other/finalizer"], "101")),
        ok(live_cluster(vec!["other/finalizer", FINALIZER], "102")),
    ]);
    let added = kube.ensure_finalizer(&cluster_fixture()).await.unwrap();
    assert!(added);

    let st = state.lock().unwrap();
    let methods: Vec<_> = st.requests.iter().map(|(m, _, _)| m.as_str()).collect();
    assert_eq!(
        methods,
        ["GET", "PATCH", "GET", "PATCH"],
        "must re-read after a 409"
    );

    assert_eq!(
        st.requests[1].2,
        Some(json!({"metadata":{"resourceVersion":"100","finalizers":[FINALIZER]}}))
    );
    assert_eq!(
        st.requests[3].2,
        Some(
            json!({"metadata":{"resourceVersion":"101","finalizers":["other/finalizer",FINALIZER]}})
        )
    );
}

#[tokio::test]
async fn finalizer_returns_last_conflict_but_never_retries_invalid_input() {
    for (status, attempts) in [(409, 5), (422, 1)] {
        let mut responses = vec![];
        for _ in 0..attempts {
            responses.push(ok(live_cluster(vec![], "100")));
            let reason = if status == 409 { "Conflict" } else { "Invalid" };
            responses.push(Canned {
                status,
                body: json!({
                    "status": "Failure", "code": status,
                    "reason": reason, "message": "rejected",
                }),
            });
        }
        let (kube, state) = mock_kube(responses);
        let error = kube.ensure_finalizer(&cluster_fixture()).await.unwrap_err();
        assert_eq!(error.category(), "kubernetes");
        assert!(
            matches!(error, zk_kubernetes::Error::Api(kube::Error::Api(e)) if e.code == status)
        );
        assert_eq!(state.lock().unwrap().requests.len(), attempts * 2);
    }
}

#[tokio::test]
async fn ensure_finalizer_is_a_noop_when_already_present() {
    let (kube, state) = mock_kube(vec![ok(live_cluster(vec![FINALIZER], "100"))]);
    let added = kube.ensure_finalizer(&cluster_fixture()).await.unwrap();
    assert!(!added);
    let st = state.lock().unwrap();
    assert_eq!(st.requests.len(), 1, "no patch when the finalizer exists");
    assert_eq!(st.requests[0].0, "GET");
}

#[tokio::test]
async fn remove_finalizer_keeps_foreign_finalizers() {
    let (kube, state) = mock_kube(vec![
        ok(live_cluster(vec![FINALIZER], "99")),
        conflict(),
        ok(live_cluster(vec!["other/finalizer", FINALIZER], "100")),
        ok(live_cluster(vec!["other/finalizer"], "101")),
    ]);
    kube.remove_finalizer(&cluster_fixture()).await.unwrap();
    let st = state.lock().unwrap();
    assert_eq!(st.requests.len(), 4);
    assert_eq!(
        st.requests[3].2,
        Some(json!({"metadata":{"resourceVersion":"100","finalizers":["other/finalizer"]}}))
    );
}

#[tokio::test]
async fn remove_finalizer_drops_the_field_when_last() {
    let (kube, state) = mock_kube(vec![
        ok(live_cluster(vec![FINALIZER], "100")),
        ok(live_cluster(vec![], "101")),
    ]);
    kube.remove_finalizer(&cluster_fixture()).await.unwrap();
    let st = state.lock().unwrap();
    let body = st.requests[1].2.as_ref().unwrap();
    assert_eq!(
        body,
        &json!({"metadata":{"resourceVersion":"100","finalizers":null}})
    );
}

#[test]
fn local_patch_errors_are_not_policy_failures() {
    let serialization = serde_json::from_str::<Value>("{").unwrap_err();
    let status = zk_controller::StatusPatchError::MissingResourceVersion;
    assert_eq!(
        zk_kubernetes::Error::from(serialization).category(),
        "serialization"
    );
    assert_eq!(zk_kubernetes::Error::from(status).category(), "status");
}

fn pod_fixture() -> Pod {
    serde_json::from_value(json!({
        "metadata": {"name": "zk-0", "namespace": "default", "uid": "pod-uid"},
        "spec": {"containers": [{"name": "zookeeper", "image": "zookeeper:3.9.7"}]}
    }))
    .unwrap()
}

#[tokio::test]
async fn eviction_maps_budget_blocked_and_missing() {
    // 429 -> the disruption budget blocked the eviction.
    let (kube, _) = mock_kube(vec![Canned {
        status: 429,
        body: json!({"kind":"Status","apiVersion":"v1","status":"Failure","reason":"TooManyRequests","code":429}),
    }]);
    assert_eq!(
        kube.restart_pod(&pod_fixture(), false).await.unwrap(),
        EvictionOutcome::BudgetBlocked
    );

    // 404 -> the pod is already gone.
    let (kube, _) = mock_kube(vec![Canned {
        status: 404,
        body: json!({"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}),
    }]);
    assert_eq!(
        kube.restart_pod(&pod_fixture(), false).await.unwrap(),
        EvictionOutcome::PodMissing
    );

    // 200 -> evicted.
    let (kube, _) = mock_kube(vec![ok(json!({}))]);
    assert_eq!(
        kube.restart_pod(&pod_fixture(), false).await.unwrap(),
        EvictionOutcome::Evicted
    );
}

#[tokio::test]
async fn bypass_pdb_deletes_with_uid_precondition() {
    let (kube, state) = mock_kube(vec![ok(json!({}))]);
    assert_eq!(
        kube.restart_pod(&pod_fixture(), true).await.unwrap(),
        EvictionOutcome::Evicted
    );
    let st = state.lock().unwrap();
    assert_eq!(st.requests[0].0, "DELETE");
    let body = st.requests[0]
        .2
        .as_ref()
        .expect("delete carries DeleteOptions");
    assert_eq!(body["preconditions"]["uid"], "pod-uid");
}
