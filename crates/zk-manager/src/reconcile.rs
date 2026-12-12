use std::time::Duration;

use k8s_openapi::{
    Resource,
    api::core::v1::{Event, EventSource, ObjectReference},
    apimachinery::pkg::apis::meta::v1::{ObjectMeta, Time},
    jiff::Timestamp,
};
use kube::api::PostParams;
use zk_api::{OperationStatus, ZookeeperCluster};
use zk_build::{BuildInput, REVISION_ANNOTATION, Resources, build_resources};
use zk_controller::{
    APPROVE_UPGRADE_ANNOTATION, Action, MembershipChange, Observation, OperationKind,
    OperationPhase, Plan, ReconcileEntry, approval_required, choose_rollout_victim,
    completed_operation, compute_status, defer_membership, disruption_floor, failed_operation,
    join_seed, operation_active, paused_status, plan_membership, plan_rollout, pod_name,
    reconcile_entry, revision_has_serving_voter, rollout_progress, seed, settle_operation,
    start_operation, template_annotation, wait_operation,
};
use zk_ensemble::Client;
use zk_kubernetes::{EvictionOutcome, FinalizeOutcome, Kubernetes, OperatorCredential};

use crate::observe::observe;

const FAST: Duration = Duration::from_secs(2);
const NORMAL: Duration = Duration::from_secs(10);
const PROGRESS: Duration = Duration::from_secs(5);

/// Classified reconciliation failures. Every variant renders exactly the
/// message the frozen status contract expects; the classification and the
/// preserved source chain are for logs and retry policy, not for the CR.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Kube(#[from] zk_kubernetes::Error),
    /// The spec or a referenced object cannot produce a valid configuration.
    #[error("{0}")]
    InvalidConfiguration(String),
    /// A required external object or the ensemble itself is not ready.
    #[error("{0}")]
    DependencyUnavailable(String),
    /// A ZooKeeper reconfiguration failed; the source keeps the detail.
    #[error("{context}: {source}")]
    Reconfig {
        context: String,
        #[source]
        source: zk_ensemble::Error,
    },
    /// A pod eviction or direct deletion failed; the source keeps the detail.
    #[error("{context}: {source}")]
    PodRestart {
        context: String,
        #[source]
        source: zk_kubernetes::Error,
    },
    /// An internal invariant was violated.
    #[error("{0}")]
    Policy(String),
}

impl Error {
    /// Stable classification for logs and retry policy.
    pub fn category(&self) -> &'static str {
        match self {
            Self::Kube(error) => error.category(),
            Self::InvalidConfiguration(_) => "invalid_configuration",
            Self::DependencyUnavailable(_) => "dependency_unavailable",
            Self::Reconfig { .. } => "ensemble",
            Self::PodRestart { source, .. } => source.category(),
            Self::Policy(_) => "policy",
        }
    }
}

/// The full error chain for logs; the CR status keeps only the top message.
pub(crate) fn error_chain(error: &dyn std::error::Error) -> String {
    let mut chain = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        // Some wrappers already include their source in the frozen status text.
        let message = cause.to_string();
        if !chain.ends_with(&message) {
            chain.push_str(": ");
            chain.push_str(&message);
        }
        source = cause.source();
    }
    chain
}

pub(crate) fn api_message(error: &kube::Error) -> String {
    match error {
        kube::Error::Api(status) => status.message.clone(),
        _ => error.to_string(),
    }
}

type Schedule = Result<Option<Duration>, Error>;

/// A reconcile stage either finishes with a schedule (status already written
/// or a checkpoint persisted) or continues with its output. Stages that fail
/// write the Failed status themselves and return `Done(Err(..))`; a raw `?`
/// propagation is reserved for the checkpoint write, which must not mask the
/// observed state with a Failed status.
enum Stage<T> {
    Done(Schedule),
    Next(T),
}

/// Observe stage output: the live Kubernetes/ZooKeeper state and the session.
struct Observed {
    obs: Observation,
    session: Option<Client>,
    credential: OperatorCredential,
}

/// Plan stage output: the single safe membership action and whether an active
/// upgrade deferred it.
struct Planned {
    plan: Plan,
    membership_deferred: bool,
}

/// Prepare stage output: the desired resource bundle and the publish/gate
/// decisions that depend on the running revision and the disruption budget.
struct Prepared {
    resources: Resources,
    publish_static: bool,
    gate_deferred: bool,
}

#[derive(Clone)]
pub struct Reconciler {
    pub kube: Kubernetes,
    pub domain: String,
}

impl Reconciler {
    pub async fn reconcile(&self, cluster: &ZookeeperCluster) -> Schedule {
        match reconcile_entry(cluster) {
            ReconcileEntry::Finalize => self.finalize(cluster).await,
            ReconcileEntry::EnsureFinalizer => {
                self.kube.ensure_finalizer(cluster).await?;
                Ok(Some(Duration::ZERO))
            }
            ReconcileEntry::Pause => {
                let status = paused_status(cluster, &now());
                self.kube.persist_status(cluster, &status, false).await?;
                Ok(None)
            }
            ReconcileEntry::Reconcile => self.reconcile_active(cluster).await,
        }
    }

    async fn finalize(&self, cluster: &ZookeeperCluster) -> Schedule {
        match self.kube.finalize_resources(cluster).await? {
            FinalizeOutcome::Wait => return Ok(Some(FAST)),
            FinalizeOutcome::Done => {}
            FinalizeOutcome::Cleaned {
                retained,
                unverified,
            } => {
                if unverified > 0 {
                    self.event(
                        cluster,
                        true,
                        "UnverifiedPVCsRetained",
                        format!("retained {unverified} PVCs without a verified cluster UID"),
                    )
                    .await;
                }
                if retained > 0 {
                    self.event(
                        cluster,
                        false,
                        "PVCsRetained",
                        format!("retained {retained} PVCs according to storage reclaimPolicy"),
                    )
                    .await;
                }
                self.kube.finish_finalization(cluster).await?;
            }
        }
        Ok(None)
    }

    /// Orchestrates the active reconcile as ordered stages. The sequence is
    /// part of the safety contract: observe, plan, prepare the bundle, validate
    /// the gates, then execute exactly one side-effecting membership action.
    async fn reconcile_active(&self, cluster: &ZookeeperCluster) -> Schedule {
        let Observed {
            mut obs,
            session,
            credential,
        } = match self.observe_stage(cluster).await {
            Ok(observed) => observed,
            Err(error) => return self.fail(cluster, &Observation::default(), error).await,
        };
        let Planned {
            mut plan,
            membership_deferred,
        } = match self.plan_stage(cluster, &obs).await? {
            Stage::Done(schedule) => return schedule,
            Stage::Next(planned) => planned,
        };
        let prepared = match self
            .prepare_stage(cluster, &obs, &mut plan, membership_deferred, &credential)
            .await
        {
            Stage::Done(schedule) => return schedule,
            Stage::Next(prepared) => prepared,
        };
        if let Some(schedule) = self
            .validate_stage(cluster, &obs, &plan, &prepared.resources, session.as_ref())
            .await
        {
            return schedule;
        }
        self.execute_stage(
            cluster,
            &mut obs,
            plan,
            prepared,
            session.as_ref(),
            membership_deferred,
        )
        .await
    }

    /// Observe: read the credential and the live Kubernetes/ZooKeeper state.
    /// Failure here means nothing trustworthy was observed, so the caller
    /// records the failure against a default observation.
    async fn observe_stage(&self, cluster: &ZookeeperCluster) -> Result<Observed, Error> {
        let credential = self.kube.ensure_credential(cluster).await?;
        let (obs, session) = observe(&self.kube, cluster, &credential, &self.domain).await?;
        Ok(Observed {
            obs,
            session,
            credential,
        })
    }

    /// Plan: choose the single safe membership action, guard bootstrap PVC
    /// ownership, and persist a checkpoint if the plan is a status-only step.
    /// A checkpoint write failure propagates raw (no Failed status override).
    async fn plan_stage(
        &self,
        cluster: &ZookeeperCluster,
        obs: &Observation,
    ) -> Result<Stage<Planned>, Error> {
        let current = obs.stateful_replicas();
        let stopped = cluster.spec.operation.stopped;
        let mut plan = plan_membership(cluster, obs, &self.domain);
        if !stopped
            && (obs.stateful_set.is_none() || current == 0 || cluster.status.recovery_replicas != 0)
            && let Err(error) = self.kube.bootstrap_claims(cluster).await
        {
            return Ok(Stage::Done(self.fail(cluster, obs, error.into()).await));
        }
        let membership_deferred = defer_membership(cluster, obs, &mut plan);
        if obs.stateful_set.is_none() && stopped {
            let op = completed_operation(
                cluster.status.operation.clone(),
                "cluster is stopped".into(),
                &now(),
            );
            return Ok(Stage::Done(self.status(cluster, obs, None, op, None).await));
        }
        if let Some(checkpoint) = plan.checkpoint(cluster, obs) {
            self.kube.persist_status(cluster, &checkpoint, true).await?;
            return Ok(Stage::Done(Ok(Some(FAST))));
        }
        Ok(Stage::Next(Planned {
            plan,
            membership_deferred,
        }))
    }

    /// Prepare: build the desired resource bundle, pin the running revision
    /// when a transition lacks a serving voter, and apply the disruption gate.
    /// Every failure writes the Failed status against the real observation.
    async fn prepare_stage(
        &self,
        cluster: &ZookeeperCluster,
        obs: &Observation,
        plan: &mut Plan,
        membership_deferred: bool,
        credential: &OperatorCredential,
    ) -> Stage<Prepared> {
        let current = obs.stateful_replicas();
        let stopped = cluster.spec.operation.stopped;
        let seed = seed(cluster, obs, &self.domain);
        let floor_desired = if membership_deferred {
            current
        } else {
            cluster.spec.replicas
        };
        let floor = disruption_floor(cluster, obs, floor_desired);
        let jaas = match self.kube.ensure_server_jaas(cluster, credential).await {
            Ok(name) => name.unwrap_or_default(),
            Err(error) => {
                let mut message = error.to_string();
                if current > 0
                    && let Err(budget) = self.kube.tighten_disruption_budget(cluster, floor).await
                {
                    message.push('\n');
                    message.push_str(&budget.to_string());
                }
                return Stage::Done(
                    self.fail(cluster, obs, Error::DependencyUnavailable(message))
                        .await,
                );
            }
        };
        let digest = credential.digest();
        let mut resources = match build_resources(&BuildInput {
            cluster,
            seed: &seed,
            cluster_domain: &self.domain,
            super_user_digest: &String::from_utf8_lossy(&digest),
            jaas_secret_name: &jaas,
            jaas_admin_hash: &credential.hash(),
            client_tls_ca_hash: &obs.client_tls_ca_hash,
            external_client: &obs.external_client,
            replicas: plan.replicas,
            disruption_floor: floor,
        }) {
            Ok(resources) => resources,
            Err(error) => {
                self.event(cluster, true, "InvalidConfiguration", error.to_string())
                    .await;
                return Stage::Done(
                    self.fail(
                        cluster,
                        obs,
                        Error::InvalidConfiguration(format!("building resources: {error}")),
                    )
                    .await,
                );
            }
        };
        if let Some(join) = join_seed(cluster, obs, &self.domain) {
            resources
                .dynamic
                .data
                .get_or_insert_with(Default::default)
                .extend([
                    (
                        "zoo.cfg.dynamic.join".into(),
                        String::from_utf8_lossy(&join.data).into_owned(),
                    ),
                    ("join-id".into(), join.id.to_string()),
                    ("join-version".into(), join.version),
                ]);
        }
        let revision = template_annotation(&resources.stateful_set, REVISION_ANNOTATION);
        let publish_static = match &obs.stateful_set {
            Some(running)
                if stopped
                    || (plan.action != Action::None
                        && !revision_has_serving_voter(obs, revision)) =>
            {
                match self
                    .kube
                    .keep_running_revision(cluster, running, &mut resources, plan.replicas == 0)
                    .await
                {
                    Ok(publish) => publish,
                    Err(error) => {
                        return Stage::Done(self.fail(cluster, obs, error.into()).await);
                    }
                }
            }
            _ => true,
        };
        let mut gate_deferred = false;
        if plan.needs_disruption_gate(cluster, obs) {
            let blocked = match self.kube.disruptions_blocked(cluster, &resources.pdb).await {
                Ok(blocked) => blocked,
                Err(error) => return Stage::Done(self.fail(cluster, obs, error.into()).await),
            };
            gate_deferred = plan.defer_until_disruptions_blocked(cluster, obs, blocked);
            if gate_deferred && let Some(spec) = resources.stateful_set.spec.as_mut() {
                spec.replicas = Some(plan.replicas);
            }
        }
        Stage::Next(Prepared {
            resources,
            publish_static,
            gate_deferred,
        })
    }

    /// Validate: confirm a shrink's removed configuration, hold a manual
    /// upgrade for approval, and guard scale-up PVC ownership. Returns an
    /// early schedule when a gate stops the round, or None to proceed.
    async fn validate_stage(
        &self,
        cluster: &ZookeeperCluster,
        obs: &Observation,
        plan: &Plan,
        resources: &Resources,
        session: Option<&Client>,
    ) -> Option<Schedule> {
        let current = obs.stateful_replicas();
        let stopped = cluster.spec.operation.stopped;
        let prior = cluster.status.operation.clone();
        if plan.action == Action::Shrink {
            let Some((session, config)) = session.zip(obs.config.as_ref()) else {
                return Some(
                    self.fail(
                        cluster,
                        obs,
                        Error::DependencyUnavailable(
                            "cannot confirm the removed configuration: ensemble is unreachable"
                                .into(),
                        ),
                    )
                    .await,
                );
            };
            if let Err(error) = session.confirm_config(config.version).await {
                if error.needs_reobservation() {
                    let op = start_operation(
                        prior,
                        "ScaleDown",
                        "Reconfiguring",
                        "waiting for the removed configuration to be confirmed".into(),
                        &now(),
                    );
                    return Some(
                        self.status(cluster, obs, Some(resources), op, Some(FAST))
                            .await,
                    );
                }
                return Some(
                    self.fail(
                        cluster,
                        obs,
                        Error::Reconfig {
                            context: "waiting for removed member configuration to commit".into(),
                            source: error,
                        },
                    )
                    .await,
                );
            }
        }
        if let Some(hash) = approval_required(
            cluster,
            obs,
            &resources.stateful_set,
            &resources.config_hash,
        ) {
            let mut op = start_operation(
                prior,
                "Upgrade",
                "WaitingForApproval",
                format!(
                    "manual upgrade waiting for annotation {APPROVE_UPGRADE_ANNOTATION}={hash}"
                ),
                &now(),
            );
            op.plan_hash = hash;
            return Some(
                self.status(cluster, obs, Some(resources), op, Some(NORMAL))
                    .await,
            );
        }
        if let Some(running) = &obs.stateful_set
            && cluster.status.recovery_replicas == 0
            && !stopped
            && plan.replicas > current
            && let Err(error) = self
                .kube
                .scale_up_claims(cluster, running, current, plan.replicas)
                .await
        {
            return Some(self.fail(cluster, obs, error.into()).await);
        }
        None
    }

    /// Execute: publish the idempotent bundle, decide the rollout, and run at
    /// most one side-effecting membership action before writing the status.
    async fn execute_stage(
        &self,
        cluster: &ZookeeperCluster,
        obs: &mut Observation,
        mut plan: Plan,
        prepared: Prepared,
        session: Option<&Client>,
        membership_deferred: bool,
    ) -> Schedule {
        let Prepared {
            ref resources,
            publish_static,
            gate_deferred,
        } = prepared;
        let prior = cluster.status.operation.clone();
        if let Err(error) = self.kube.publish(cluster, resources, publish_static).await {
            return self.fail(cluster, obs, error.into()).await;
        }
        plan_rollout(
            cluster,
            obs,
            &mut plan,
            &resources.stateful_set,
            &self.domain,
            gate_deferred,
        );

        let (op, after) = match plan.action {
            Action::Wait(message) => (wait_operation(prior, message, &now()), Some(NORMAL)),
            Action::Resize | Action::Shrink => {
                let kind = if plan.action == Action::Resize {
                    "ScaleUp"
                } else {
                    "ScaleDown"
                };
                let op = start_operation(
                    prior,
                    kind,
                    "Scaling",
                    format!(
                        "waiting for StatefulSet to reach {} replicas",
                        plan.replicas
                    ),
                    &now(),
                );
                (op, Some(FAST))
            }
            Action::Bootstrap => (
                start_operation(
                    prior,
                    "None",
                    "Scaling",
                    "waiting for the ensemble to bootstrap".into(),
                    &now(),
                ),
                Some(PROGRESS),
            ),
            Action::ChangeMembership(change) => {
                return self
                    .change_membership(cluster, obs, resources, session, change)
                    .await;
            }
            Action::Rollout => return self.roll(cluster, obs, resources).await,
            _ => {
                self.settle(cluster, obs, resources, membership_deferred)
                    .await
            }
        };
        self.status(cluster, obs, Some(resources), op, after).await
    }

    async fn change_membership(
        &self,
        cluster: &ZookeeperCluster,
        obs: &mut Observation,
        resources: &Resources,
        session: Option<&Client>,
        change: MembershipChange,
    ) -> Schedule {
        let (id, member, verb, kind, message) = match &change {
            MembershipChange::Add(member) => (
                member.id,
                Some(member),
                "add",
                "ScaleUp",
                format!(
                    "adding member {} ({})",
                    member.id,
                    String::from_utf8_lossy(&member.host)
                ),
            ),
            MembershipChange::Remove(id) => (
                *id,
                None,
                "remove",
                "ScaleDown",
                format!("removing member {id}"),
            ),
        };
        let Some((session, config)) = session.zip(obs.config.as_ref()) else {
            return self
                .fail(
                    cluster,
                    obs,
                    Error::DependencyUnavailable(format!(
                        "cannot {verb} member: ensemble is unreachable"
                    )),
                )
                .await;
        };
        let mut op = start_operation(
            cluster.status.operation.clone(),
            kind,
            "Reconfiguring",
            message,
            &now(),
        );
        let result = if let Some(member) = member {
            session.add_member(member, config.version).await
        } else {
            session.remove_member(id, config.version).await
        };
        let activity = if member.is_some() {
            "adding"
        } else {
            "removing"
        };
        match result {
            Ok(()) => {
                let (reason, past, awaiting) = if member.is_some() {
                    ("MemberAdded", "added", "waiting for committed membership")
                } else {
                    ("MemberRemoved", "removed", "scaling StatefulSet")
                };
                self.event(
                    cluster,
                    false,
                    reason,
                    format!("{past} ZooKeeper member {id}"),
                )
                .await;
                if let Ok(config) = session.config().await {
                    obs.config = Some(config);
                }
                op.message = format!("member {id} {past}; {awaiting}");
            }
            Err(error) if error.needs_reobservation() => {
                op.message = format!("configuration changed while {activity} member; re-observing");
            }
            Err(error) => {
                self.event(
                    cluster,
                    true,
                    "ReconfigFailed",
                    format!("{verb} member {id}: {error}"),
                )
                .await;
                return self
                    .fail_status(
                        cluster,
                        obs,
                        Some(resources),
                        op,
                        Error::Reconfig {
                            context: format!("{activity} member {id}"),
                            source: error,
                        },
                    )
                    .await;
            }
        }
        self.status(cluster, obs, Some(resources), op, Some(FAST))
            .await
    }

    async fn roll(
        &self,
        cluster: &ZookeeperCluster,
        obs: &Observation,
        resources: &Resources,
    ) -> Schedule {
        let prior = cluster.status.operation.clone();
        let victim = match choose_rollout_victim(cluster, obs, Some(&resources.stateful_set)) {
            Ok(Some(victim)) => victim,
            Ok(None) => {
                let op = completed_operation(
                    prior,
                    "all pods are at the desired revision".into(),
                    &now(),
                );
                return self
                    .status(cluster, obs, Some(resources), op, Some(NORMAL))
                    .await;
            }
            Err(reason) => {
                let op = start_operation(prior, "Upgrade", "Rolling", reason, &now());
                return self
                    .status(cluster, obs, Some(resources), op, Some(NORMAL))
                    .await;
            }
        };
        let (total, updated) = rollout_progress(obs, &resources.stateful_set);
        let pod = pod_name(victim.pod);
        let mut op = start_operation(
            prior,
            "Upgrade",
            "Rolling",
            format!("restarting pod {pod}"),
            &now(),
        );
        op.progress = format!("{updated}/{total}");
        let after = match self.kube.restart_pod(victim.pod, victim.bypass_pdb).await {
            Ok(EvictionOutcome::BudgetBlocked) => {
                op.message =
                    format!("waiting for the disruption budget to allow eviction of {pod}");
                NORMAL
            }
            Ok(EvictionOutcome::PodMissing) => FAST,
            Ok(EvictionOutcome::Evicted) => {
                if victim.bypass_pdb {
                    self.event(
                        cluster,
                        true,
                        "PodDirectRestart",
                        format!("deleted ZooKeeper pod {pod} directly (PDB bypass)"),
                    )
                    .await;
                }
                self.event(
                    cluster,
                    false,
                    "PodRestarted",
                    format!("restarted ZooKeeper pod {pod}"),
                )
                .await;
                PROGRESS
            }
            Err(error) => {
                let verb = if victim.bypass_pdb {
                    "deleting"
                } else {
                    "evicting"
                };
                return self
                    .fail_status(
                        cluster,
                        obs,
                        Some(resources),
                        op,
                        Error::PodRestart {
                            context: format!("{verb} pod {pod}"),
                            source: error,
                        },
                    )
                    .await;
            }
        };
        self.status(cluster, obs, Some(resources), op, Some(after))
            .await
    }

    async fn settle(
        &self,
        cluster: &ZookeeperCluster,
        obs: &Observation,
        resources: &Resources,
        membership_deferred: bool,
    ) -> (OperationStatus, Option<Duration>) {
        let mut op = cluster.status.operation.clone();
        let active = operation_active(&op);
        if cluster.spec.operation.stopped {
            if obs.stateful_replicas() != 0 || !obs.pods.is_empty() {
                let op =
                    start_operation(op, "None", "Scaling", "scaling down to zero".into(), &now());
                return (op, Some(PROGRESS));
            }
            op = settle_operation(op, &now());
            if active {
                op.message = "cluster is stopped".into();
            }
            return (op, None);
        }
        if obs.config.is_none() && obs.stateful_set.is_some() {
            let op = start_operation(
                op,
                "None",
                "Scaling",
                "waiting for a trustworthy ensemble configuration".into(),
                &now(),
            );
            return (op, Some(NORMAL));
        }
        if active {
            if OperationKind::parse(&op.type_) == OperationKind::Upgrade {
                let (total, _) = rollout_progress(obs, &resources.stateful_set);
                if total > 0 {
                    op.progress = format!("{total}/{total}");
                }
            }
            op.message = if membership_deferred {
                "membership change pending; operation settled"
            } else {
                "cluster is stable"
            }
            .into();
        }
        op = settle_operation(op, &now());
        if active && OperationPhase::parse(&op.phase) == OperationPhase::Completed {
            self.event(cluster, false, "OperationCompleted", op.message.clone())
                .await;
        }
        (op, (!obs.available()).then_some(NORMAL))
    }

    async fn status(
        &self,
        cluster: &ZookeeperCluster,
        obs: &Observation,
        resources: Option<&Resources>,
        op: OperationStatus,
        after: Option<Duration>,
    ) -> Schedule {
        let desired = compute_status(
            cluster,
            obs,
            resources.map(Into::into),
            op,
            &self.domain,
            &now(),
        );
        if cluster.status != desired {
            self.kube.persist_status(cluster, &desired, true).await?;
        }
        Ok(after)
    }

    async fn fail(&self, cluster: &ZookeeperCluster, obs: &Observation, error: Error) -> Schedule {
        self.fail_status(cluster, obs, None, cluster.status.operation.clone(), error)
            .await
    }

    async fn fail_status(
        &self,
        cluster: &ZookeeperCluster,
        obs: &Observation,
        resources: Option<&Resources>,
        op: OperationStatus,
        error: Error,
    ) -> Schedule {
        let op = failed_operation(op, error.to_string(), &now());
        self.status(cluster, obs, resources, op, None).await?;
        Err(error)
    }

    async fn event(
        &self,
        cluster: &ZookeeperCluster,
        warning: bool,
        reason: &str,
        message: String,
    ) {
        let name = cluster.metadata.name.as_deref().unwrap_or_default();
        let ns = cluster.metadata.namespace.as_deref().unwrap_or_default();
        let time = now();
        let event = Event {
            metadata: ObjectMeta {
                generate_name: Some(format!("{name}.")),
                namespace: Some(ns.into()),
                ..Default::default()
            },
            involved_object: ObjectReference {
                api_version: Some(ZookeeperCluster::API_VERSION.into()),
                kind: Some(ZookeeperCluster::KIND.into()),
                name: Some(name.into()),
                namespace: Some(ns.into()),
                uid: cluster.metadata.uid.clone(),
                resource_version: cluster.metadata.resource_version.clone(),
                ..Default::default()
            },
            type_: Some(if warning { "Warning" } else { "Normal" }.into()),
            reason: Some(reason.into()),
            message: Some(message),
            first_timestamp: Some(time.clone()),
            last_timestamp: Some(time),
            count: Some(1),
            source: Some(EventSource {
                component: Some("zookeeper-operator".into()),
                host: None,
            }),
            ..Default::default()
        };
        if let Err(error) = self
            .kube
            .namespaced::<Event>(ns)
            .create(&PostParams::default(), &event)
            .await
        {
            tracing::warn!(%error, %reason, "recording Kubernetes Event failed");
        }
    }
}

#[test]
fn restart_logs_preserve_status_without_repeating_the_source() {
    let error = Error::PodRestart {
        context: "evicting pod".into(),
        source: zk_kubernetes::Error::Policy("missing UID".into()),
    };
    assert_eq!(error.category(), "policy");
    assert_eq!(error.to_string(), "evicting pod: missing UID");
    assert_eq!(error_chain(&error), error.to_string());
}

fn now() -> Time {
    Time(Timestamp::now())
}
