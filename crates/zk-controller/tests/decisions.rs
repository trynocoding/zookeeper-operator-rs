//! Native decision tests for the reconcile planner.
//!
//! These exercise the business invariants directly, without a cluster: the
//! quorum arithmetic, the single-safe-action membership plan, the disruption
//! floor, operation-state transitions, and the PVC ownership guards. The
//! frozen JSONL goldens pin the wire output; these tests pin the *reasons*.

use ensemble_config::Config;
use k8s_openapi::api::{apps::v1::StatefulSet, core::v1::PersistentVolumeClaim, core::v1::Pod};
use proptest::prelude::*;
use serde_json::json;
use zk_api::{OperationStatus, ZookeeperCluster};
use zk_build::{ensemble_member, render_dynamic_seed};
use zk_controller::*;

const DOMAIN: &str = "cluster.local";

/// A cluster with the shared identity used across the fixtures.
fn cluster(replicas: i32, status: serde_json::Value) -> ZookeeperCluster {
    serde_json::from_value(json!({
        "metadata": {
            "name": "zk", "namespace": "default", "uid": "cluster-uid",
            "resourceVersion": "99", "generation": 5
        },
        "spec": {
            "replicas": replicas,
            "image": {"repository": "zookeeper", "tag": "3.9.7"},
            "config": {"adminServer": {"port": 8080}},
            "storage": {"data": {"size": "1Gi", "reclaimPolicy": "Retain"}}
        },
        "status": status,
    }))
    .expect("cluster fixture deserializes")
}

fn pod(name: &str) -> Pod {
    serde_json::from_value(json!({
        "metadata": {
            "name": name, "namespace": "default",
            "annotations": {
                "zookeeper.operator.io/revision": "r1",
                "zookeeper.operator.io/config-hash": "h1"
            }
        },
        "spec": {"containers": [{"name": "zookeeper", "image": "zookeeper:3.9.7"}]},
        "status": {"phase": "Running", "conditions": [{"type": "Ready", "status": "True"}]}
    }))
    .expect("pod fixture deserializes")
}

fn stateful_set(replicas: i32) -> StatefulSet {
    serde_json::from_value(json!({
        "metadata": {
            "name": "zk", "namespace": "default", "uid": "set-uid",
            "ownerReferences": [{
                "apiVersion": "zookeeper.operator.io/v1alpha1", "kind": "ZookeeperCluster",
                "name": "zk", "uid": "cluster-uid", "controller": true
            }]
        },
        "spec": {
            "replicas": replicas, "selector": {}, "serviceName": "zk-headless",
            "template": {"metadata": {"annotations": {
                "zookeeper.operator.io/revision": "r1",
                "zookeeper.operator.io/config-hash": "h1"
            }}}
        }
    }))
    .expect("statefulset fixture deserializes")
}

/// An observation whose committed config has `config_n` voters while the
/// StatefulSet runs `sts_n` pods. Every pod is Ready and synchronized with the
/// leader (zk-0), so the voters among them are all serving.
fn serving_obs(cluster: &ZookeeperCluster, config_n: i32, sts_n: i32) -> Observation {
    let members: Vec<_> = (1..=config_n)
        .map(|id| ensemble_member(cluster, DOMAIN, id))
        .collect();
    let config = Config {
        raw: render_dynamic_seed(&members),
        version: 0x1000_0000,
        members,
    };
    let pods: Vec<_> = (0..sts_n).map(|i| pod(&format!("zk-{i}"))).collect();
    let runtime: Vec<_> = (1..=sts_n)
        .map(|id| RuntimeMember {
            id,
            pod_name: format!("zk-{}", id - 1),
            pod_ip: String::new(),
            role: if id == 1 { "leader" } else { "follower" }.into(),
            reachable: true,
            synced: true,
            voting: None,
            leader_id: 1,
            epoch: 5,
        })
        .collect();
    Observation {
        stateful_set: Some(stateful_set(sts_n)),
        pods,
        config: Some(config),
        members: runtime,
        unowned_pods: 0,
        client_tls_ca_hash: String::new(),
        external_client: String::new(),
    }
}

// ---------------------------------------------------------------------------
// Quorum arithmetic
// ---------------------------------------------------------------------------

#[test]
fn quorum_small_values() {
    assert_eq!(quorum(0), 0);
    assert_eq!(quorum(1), 1);
    assert_eq!(quorum(2), 2);
    assert_eq!(quorum(3), 2);
    assert_eq!(quorum(4), 3);
    assert_eq!(quorum(5), 3);
}

proptest! {
    /// A quorum is a strict majority, never exceeds the ensemble, and never
    /// shrinks when the ensemble grows.
    #[test]
    fn quorum_is_strict_majority(n in 0i32..=255) {
        let q = quorum(n);
        prop_assert!(q >= 0);
        prop_assert!(q <= n.max(0));
        if n > 0 {
            prop_assert!(q > n / 2, "quorum {q} must exceed half of {n}");
            prop_assert!(q <= n);
        } else {
            prop_assert_eq!(q, 0);
        }
        if n < 255 {
            prop_assert!(quorum(n + 1) >= q, "quorum must be monotonic");
        }
    }

    /// Two quorums of the same ensemble always overlap: this is the property
    /// that keeps a removed configuration from being re-committed by a minority.
    #[test]
    fn quorums_overlap(n in 1i32..=255) {
        let q = quorum(n);
        prop_assert!(2 * q > n);
    }
}

// ---------------------------------------------------------------------------
// Membership planning
// ---------------------------------------------------------------------------

#[test]
fn bootstrap_when_no_statefulset() {
    let c = cluster(3, json!({}));
    let obs = Observation::default();
    let plan = plan_membership(&c, &obs, DOMAIN);
    assert_eq!(plan.action, Action::Bootstrap);
    assert_eq!(plan.replicas, 3);
}

#[test]
fn stopped_with_no_statefulset_is_none() {
    let mut c = cluster(3, json!({}));
    c.spec.operation.stopped = true;
    let plan = plan_membership(&c, &Observation::default(), DOMAIN);
    assert_eq!(plan.action, Action::None);
    assert_eq!(plan.replicas, 0);
}

#[test]
fn recovery_replicas_drive_resize_when_no_statefulset() {
    let c = cluster(
        5,
        json!({"recoveryReplicas": 3, "recoveryVersion": "10000000"}),
    );
    let plan = plan_membership(&c, &Observation::default(), DOMAIN);
    assert_eq!(plan.action, Action::Resize);
    assert_eq!(plan.replicas, 3);
}

#[test]
fn stable_cluster_plans_none() {
    let c = cluster(3, json!({}));
    let obs = serving_obs(&c, 3, 3);
    let plan = plan_membership(&c, &obs, DOMAIN);
    assert_eq!(plan.action, Action::None);
    assert_eq!(plan.replicas, 3);
}

#[test]
fn scale_up_records_a_join_checkpoint() {
    let c = cluster(5, json!({}));
    let obs = serving_obs(&c, 3, 3);
    let plan = plan_membership(&c, &obs, DOMAIN);
    assert_eq!(plan.action, Action::SaveJoin);
    assert_eq!(plan.replicas, 3);
    let checkpoint = plan.checkpoint(&c, &obs).expect("SaveJoin is a checkpoint");
    assert_eq!(checkpoint.pending_join, 4);
}

#[test]
fn scale_down_removes_the_highest_voter() {
    let c = cluster(2, json!({}));
    let obs = serving_obs(&c, 3, 3);
    let plan = plan_membership(&c, &obs, DOMAIN);
    assert_eq!(
        plan.action,
        Action::ChangeMembership(MembershipChange::Remove(3))
    );
}

#[test]
fn shrink_follows_a_committed_removal() {
    // The config already dropped member 3, but the StatefulSet still runs it.
    let c = cluster(2, json!({}));
    let obs = serving_obs(&c, 2, 3);
    let plan = plan_membership(&c, &obs, DOMAIN);
    assert_eq!(plan.action, Action::Shrink);
    assert_eq!(plan.replicas, 2);
}

#[test]
fn untrusted_config_waits() {
    let c = cluster(3, json!({}));
    let mut obs = serving_obs(&c, 3, 3);
    obs.config = None;
    let plan = plan_membership(&c, &obs, DOMAIN);
    assert!(matches!(plan.action, Action::Wait(_)));
}

#[test]
fn mismatched_membership_waits() {
    let c = cluster(3, json!({}));
    let mut obs = serving_obs(&c, 3, 3);
    // Corrupt one committed identity so it no longer matches the StatefulSet.
    obs.config.as_mut().unwrap().members[1].host = b"wrong.example".to_vec();
    let plan = plan_membership(&c, &obs, DOMAIN);
    assert!(matches!(plan.action, Action::Wait(_)));
}

proptest! {
    /// The planner is a pure function of its inputs: the same observation must
    /// always yield the same decision. This is what makes checkpoint recovery
    /// safe after a leader change.
    #[test]
    fn plan_is_deterministic(spec in 1i32..=7, config_n in 1i32..=7, sts_n in 1i32..=7) {
        let c = cluster(spec, json!({}));
        let obs = serving_obs(&c, config_n, sts_n);
        let a = plan_membership(&c, &obs, DOMAIN);
        let b = plan_membership(&c, &obs, DOMAIN);
        prop_assert_eq!(a, b);
    }

    /// A membership change is never planned while an upgrade is active unless
    /// it adds quorum headroom; deferral must converge to a non-mutation.
    #[test]
    fn deferral_never_mutates_replicas(spec in 1i32..=7, config_n in 1i32..=7, sts_n in 1i32..=7) {
        let mut c = cluster(spec, json!({}));
        c.status.operation = OperationStatus {
            type_: "Upgrade".into(), phase: "Rolling".into(), ..Default::default()
        };
        let obs = serving_obs(&c, config_n, sts_n);
        let mut plan = plan_membership(&c, &obs, DOMAIN);
        let deferred = defer_membership(&c, &obs, &mut plan);
        if deferred {
            prop_assert_eq!(plan.action, Action::None);
            prop_assert_eq!(plan.replicas, obs.stateful_replicas());
        }
    }
}

// ---------------------------------------------------------------------------
// Disruption floor
// ---------------------------------------------------------------------------

proptest! {
    /// With a running StatefulSet the floor never drops below the quorum of the
    /// committed voters: the PDB must always protect a majority.
    #[test]
    fn floor_protects_quorum(spec in 1i32..=7, config_n in 1i32..=7, sts_n in 1i32..=7) {
        let c = cluster(spec, json!({}));
        let obs = serving_obs(&c, config_n, sts_n);
        let floor = disruption_floor(&c, &obs, spec);
        prop_assert!(floor >= quorum(obs.voting_size()),
            "floor {floor} below quorum {}", quorum(obs.voting_size()));
    }

    /// Without a StatefulSet the floor falls back to the spec quorum.
    #[test]
    fn floor_without_statefulset_is_spec_quorum(spec in 0i32..=255) {
        let c = cluster(spec, json!({}));
        let obs = Observation::default();
        prop_assert_eq!(disruption_floor(&c, &obs, spec), quorum(spec));
    }
}

// ---------------------------------------------------------------------------
// Operation state transitions
// ---------------------------------------------------------------------------

fn time(secs: i64) -> k8s_openapi::apimachinery::pkg::apis::meta::v1::Time {
    k8s_openapi::apimachinery::pkg::apis::meta::v1::Time(
        k8s_openapi::jiff::Timestamp::from_second(secs).unwrap(),
    )
}

#[test]
fn normalize_fills_unset_kind_and_phase() {
    let op = normalize_operation(OperationStatus::default());
    assert_eq!(op.type_, "None");
    assert_eq!(op.phase, "None");
}

#[test]
fn settle_is_idempotent_and_keeps_timestamp() {
    let op = OperationStatus {
        type_: "ScaleUp".into(),
        phase: "Scaling".into(),
        message: "working".into(),
        ..Default::default()
    };
    let first = settle_operation(op, &time(100));
    assert_eq!(first.phase, "Completed");
    let completed_at = first.completed_at.clone();
    // Settling again at a later clock must not refresh the completion time.
    let second = settle_operation(first, &time(200));
    assert_eq!(second.completed_at, completed_at);
    assert_eq!(second.phase, "Completed");
}

#[test]
fn completed_does_not_refresh_on_same_message() {
    let op = OperationStatus {
        phase: "Completed".into(),
        message: "done".into(),
        completed_at: Some(time(100)),
        ..Default::default()
    };
    let again = completed_operation(op, "done".into(), &time(200));
    assert_eq!(again.completed_at, Some(time(100)));
}

#[test]
fn settle_recovers_a_failure_with_context() {
    let op = OperationStatus {
        phase: "Failed".into(),
        message: "boom".into(),
        ..Default::default()
    };
    let settled = settle_operation(op, &time(100));
    assert_eq!(settled.phase, "Completed");
    assert_eq!(settled.message, "recovered from previous failure: boom");
}

#[test]
fn start_resets_progress_on_a_new_kind() {
    let op = OperationStatus {
        type_: "ScaleUp".into(),
        phase: "Scaling".into(),
        progress: "1/3".into(),
        plan_hash: "abc".into(),
        started_at: Some(time(100)),
        ..Default::default()
    };
    let started = start_operation(op, "Upgrade", "Rolling", "rolling".into(), &time(200));
    assert_eq!(started.type_, "Upgrade");
    assert_eq!(started.started_at, Some(time(200)));
    assert!(started.progress.is_empty());
    assert!(started.plan_hash.is_empty());
}

#[test]
fn known_operation_tokens_use_typed_variants() {
    use OperationKind as K;
    use OperationPhase as P;
    for (wire, kind) in [
        ("", K::Unset),
        ("None", K::None),
        ("ScaleUp", K::ScaleUp),
        ("ScaleDown", K::ScaleDown),
        ("Upgrade", K::Upgrade),
    ] {
        assert_eq!(K::parse(wire), kind);
        assert_eq!(kind.as_str(), wire);
    }
    for (wire, phase, active) in [
        ("", P::Unset, false),
        ("None", P::None, false),
        ("Planning", P::Planning, true),
        ("Reconfiguring", P::Reconfiguring, true),
        ("Scaling", P::Scaling, true),
        ("Rolling", P::Rolling, true),
        ("WaitingForApproval", P::WaitingForApproval, true),
        ("Completed", P::Completed, false),
        ("Failed", P::Failed, false),
    ] {
        assert_eq!(P::parse(wire), phase);
        assert_eq!(phase.as_str(), wire);
        assert_eq!(
            operation_active(&OperationStatus {
                phase: wire.into(),
                ..Default::default()
            }),
            active
        );
    }
}

proptest! {
    /// The typed view round-trips every wire value, including ones this build
    /// does not recognize, so a status written by another version is preserved.
    #[test]
    fn operation_kind_round_trips(s in "[A-Za-z]{0,12}") {
        let kind = OperationKind::parse(&s);
        prop_assert_eq!(kind.as_str(), s.as_str());
        prop_assert_eq!(OperationKind::parse(kind.as_str()), kind);
    }

    #[test]
    fn operation_phase_round_trips(s in "[A-Za-z]{0,12}") {
        let phase = OperationPhase::parse(&s);
        prop_assert_eq!(phase.as_str(), s.as_str());
        prop_assert_eq!(OperationPhase::parse(phase.as_str()), phase);
    }

    /// An active operation is exactly one that is not unset/none/terminal.
    #[test]
    fn activity_matches_the_wire_contract(s in "[A-Za-z]{0,12}") {
        let op = OperationStatus { phase: s.clone(), ..Default::default() };
        let active = operation_active(&op);
        let expected = !matches!(s.as_str(), "" | "None" | "Completed" | "Failed");
        prop_assert_eq!(active, expected);
    }
}

// ---------------------------------------------------------------------------
// Finalization and PVC ownership safety
// ---------------------------------------------------------------------------

/// The reclaim policy lives on the CR, not the PVC; the claim only carries the
/// identity labels that decide ownership.
fn claim(name: &str, uid_label: Option<&str>) -> PersistentVolumeClaim {
    let mut labels = serde_json::Map::new();
    labels.insert("app.kubernetes.io/instance".into(), json!("zk"));
    if let Some(uid) = uid_label {
        labels.insert("zookeeper.operator.io/cluster-uid".into(), json!(uid));
    }
    serde_json::from_value(json!({
        "metadata": {"name": name, "namespace": "default", "labels": labels},
        "spec": {"accessModes": ["ReadWriteOnce"]},
        "status": {"phase": "Bound"}
    }))
    .expect("claim fixture deserializes")
}

fn deleting_cluster(replicas: i32, reclaim: &str) -> ZookeeperCluster {
    let mut c = cluster(replicas, json!({}));
    c.metadata.deletion_timestamp = Some(time(100));
    c.metadata.finalizers = Some(vec![FINALIZER.into()]);
    c.spec.storage.data.reclaim_policy = reclaim.into();
    c
}

#[test]
fn pvc_belongs_requires_matching_uid_label() {
    let c = cluster(3, json!({}));
    assert!(pvc_belongs_to(&c, &claim("data-zk-0", Some("cluster-uid"))));
    assert!(!pvc_belongs_to(&c, &claim("data-zk-0", Some("other-uid"))));
    assert!(!pvc_belongs_to(&c, &claim("data-zk-0", None)));
}

#[test]
fn unverified_pvcs_are_retained_not_deleted() {
    let c = deleting_cluster(3, "Delete");
    // A claim without the UID label must never be deleted, even under Delete.
    let claims = vec![claim("data-zk-0", None)];
    let step = plan_finalization(&c, None, &claims);
    assert!(matches!(
        step,
        FinalizationStep::CleanupDiscovery { unverified: 1, .. }
    ));
}

#[test]
fn retain_keeps_owned_pvcs() {
    let c = deleting_cluster(3, "Retain");
    let claims = vec![claim("data-zk-0", Some("cluster-uid"))];
    let step = plan_finalization(&c, None, &claims);
    assert!(matches!(
        step,
        FinalizationStep::CleanupDiscovery {
            retained: 1,
            unverified: 0
        }
    ));
}

#[test]
fn delete_removes_owned_pvcs_one_at_a_time() {
    let c = deleting_cluster(3, "Delete");
    let claims = vec![
        claim("data-zk-0", Some("cluster-uid")),
        claim("data-zk-1", Some("cluster-uid")),
    ];
    match plan_finalization(&c, None, &claims) {
        FinalizationStep::DeleteClaim(claim) => {
            assert_eq!(claim.metadata.name.as_deref(), Some("data-zk-0"));
        }
        _ => panic!("expected a single DeleteClaim step"),
    }
}

#[test]
fn owned_statefulset_is_deleted_before_claims() {
    let c = deleting_cluster(3, "Delete");
    let set = stateful_set(3);
    let claims = vec![claim("data-zk-0", Some("cluster-uid"))];
    let step = plan_finalization(&c, Some(&set), &claims);
    assert!(matches!(step, FinalizationStep::DeleteStatefulSet(_)));
}

proptest! {
    /// The cardinal storage invariant: a claim is only ever deleted when its
    /// ownership is verified *and* the reclaim policy is Delete. No generated
    /// combination of labels/policies may produce an unsafe deletion.
    #[test]
    fn finalization_never_deletes_unowned_or_retained(
        owned in proptest::bool::ANY,
        delete_policy in proptest::bool::ANY,
        n in 0usize..4,
    ) {
        let policy = if delete_policy { "Delete" } else { "Retain" };
        let c = deleting_cluster(3, policy);
        let uid = if owned { Some("cluster-uid") } else { None };
        let claims: Vec<_> = (0..n).map(|i| claim(&format!("data-zk-{i}"), uid)).collect();
        if let FinalizationStep::DeleteClaim(claim) = plan_finalization(&c, None, &claims) {
            prop_assert!(pvc_belongs_to(&c, claim), "deleted an unverified claim");
            prop_assert!(should_delete_pvc(&c, claim.metadata.name.as_deref().unwrap_or("")),
                "deleted a claim under Retain");
        }
    }
}

// ---------------------------------------------------------------------------
// Storage guards
// ---------------------------------------------------------------------------

#[test]
fn bootstrap_rejects_out_of_range_recovery() {
    let c = cluster(3, json!({"recoveryReplicas": 256}));
    assert!(BootstrapClaims::new(&c).is_err());
    let c = cluster(3, json!({"recoveryReplicas": -1}));
    assert!(BootstrapClaims::new(&c).is_err());
}

#[test]
fn scale_up_rejects_unowned_claim() {
    let c = cluster(3, json!({}));
    let foreign = claim("data-zk-3", Some("other-uid"));
    assert!(check_scale_up_claim(&c, "data-zk-3", &foreign).is_err());
    let owned = claim("data-zk-3", Some("cluster-uid"));
    assert!(check_scale_up_claim(&c, "data-zk-3", &owned).is_ok());
}

#[test]
fn scale_up_rejects_claim_being_deleted() {
    let c = cluster(3, json!({}));
    let mut deleting = claim("data-zk-3", Some("cluster-uid"));
    deleting.metadata.deletion_timestamp = Some(time(100));
    assert!(check_scale_up_claim(&c, "data-zk-3", &deleting).is_err());
}

// ---------------------------------------------------------------------------
// Rollout victim selection
// ---------------------------------------------------------------------------

#[test]
fn rollout_needs_a_trusted_config() {
    let c = cluster(3, json!({}));
    let mut obs = serving_obs(&c, 3, 3);
    obs.config = None;
    let desired = stateful_set(3);
    assert!(choose_rollout_victim(&c, &obs, Some(&desired)).is_err());
}

#[test]
fn single_node_waits_without_downtime_opt_in() {
    let c = cluster(1, json!({}));
    let obs = serving_obs(&c, 1, 1);
    let mut desired = stateful_set(1);
    // A new revision the single pod has not reached.
    desired
        .spec
        .as_mut()
        .unwrap()
        .template
        .metadata
        .as_mut()
        .unwrap()
        .annotations
        .as_mut()
        .unwrap()
        .insert("zookeeper.operator.io/revision".into(), "r2".into());
    let err = choose_rollout_victim(&c, &obs, Some(&desired)).unwrap_err();
    assert!(
        err.contains("allow-downtime-restart") || err.contains("quorum"),
        "{err}"
    );
}

#[test]
fn config_version_formats_signed_hex() {
    assert_eq!(config_version(0x1000_0000), "10000000");
    assert_eq!(config_version(-1), "-1");
    assert_eq!(config_version(255), "ff");
}
