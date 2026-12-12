use std::{
    collections::{HashMap, HashSet},
    future, io,
    panic::AssertUnwindSafe,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use futures::{FutureExt, StreamExt, stream};
use k8s_openapi::{
    api::{
        apps::v1::StatefulSet,
        core::v1::{ConfigMap, PersistentVolumeClaim, Pod, Secret, Service},
        policy::v1::PodDisruptionBudget,
    },
    apimachinery::pkg::apis::meta::v1::ObjectMeta,
};
use kube::{
    Api, Resource, ResourceExt,
    core::NamespaceResourceScope,
    runtime::{
        Controller,
        controller::{Action, Config, Error as ControllerError},
        reflector::ObjectRef,
        watcher,
    },
};
use tokio::time::{sleep, timeout};
use tokio_util::sync::CancellationToken;
use zk_api::ZookeeperCluster;
use zk_build::{JAAS_USERS_SECRET_TYPE, REVISION_ANNOTATION};
use zk_controller::{annotation, is_pod_ready};
use zk_kubernetes::{
    Kubernetes, LEADER_ELECTION_ID, LeaseCandidate, LeaseOutcome, RENEW_DEADLINE, RETRY_PERIOD,
};

use crate::{
    metrics::{Active, CONTROLLER, Metrics},
    reconcile::{Error, Reconciler},
};

pub const LEADER_NAMESPACE_FILE: &str = "/var/run/secrets/kubernetes.io/serviceaccount/namespace";
const WATCH_RESYNC: Duration = Duration::from_secs(10 * 60 * 60);

pub async fn run(
    kube: Kubernetes,
    namespace: String,
    domain: String,
    leader_namespace: Option<String>,
    stop: CancellationToken,
    metrics: Arc<Metrics>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let reconciler = Reconciler { kube, domain };
    let Some(leader_namespace) = leader_namespace else {
        return queue(reconciler, &namespace, stop, metrics).await;
    };
    let leader = metrics.leader.with_label_values(&[LEADER_ELECTION_ID]);
    leader.set(0);
    let mut random = [0; 16];
    getrandom::fill(&mut random).map_err(io::Error::other)?;
    random[6] = (random[6] & 0x0f) | 0x40;
    random[8] = (random[8] & 0x3f) | 0x80;
    let uuid = hex::encode(random);
    let hostname = hostname::get()?.to_string_lossy().into_owned();
    let identity = format!(
        "{hostname}_{}-{}-{}-{}-{}",
        &uuid[..8],
        &uuid[8..12],
        &uuid[12..16],
        &uuid[16..20],
        &uuid[20..]
    );
    let mut candidate = LeaseCandidate::new(&reconciler.kube, leader_namespace, identity);
    loop {
        let acquired = tokio::select! {
            biased;
            () = stop.cancelled() => return Ok(()),
            acquired = attempt(&mut candidate) => acquired,
        };
        if acquired {
            break;
        }
        tokio::select! {
            () = stop.cancelled() => return Ok(()),
            () = sleep(RETRY_PERIOD) => {}
        }
    }
    tracing::info!("successfully acquired lease");
    let _leader = Active::new(leader);
    tokio::select! {
        biased;
        () = maintain_lease(&mut candidate) => Err(io::Error::other("leader election lost").into()),
        result = queue(reconciler, &namespace, stop, metrics) => result,
    }
}

async fn attempt(candidate: &mut LeaseCandidate) -> bool {
    // Allow additional attempts within the 10 second renewal deadline.
    let deadline = candidate
        .renew_remaining()
        .unwrap_or(RENEW_DEADLINE)
        .min(RENEW_DEADLINE / 2);
    match timeout(deadline, candidate.try_acquire_or_renew()).await {
        Ok(Ok(LeaseOutcome::Acquired | LeaseOutcome::Renewed)) => true,
        Ok(Ok(LeaseOutcome::HeldByOther)) | Err(_) => false,
        Ok(Err(error)) => {
            tracing::warn!(%error, "updating leader election Lease failed");
            false
        }
    }
}

async fn maintain_lease(candidate: &mut LeaseCandidate) {
    loop {
        let remaining = candidate.renew_remaining().unwrap_or_default();
        if remaining.is_zero() {
            return;
        }
        sleep(RETRY_PERIOD.min(remaining)).await;
        if candidate
            .renew_remaining()
            .is_none_or(|remaining| remaining.is_zero())
        {
            return;
        }
        attempt(candidate).await;
    }
}

#[derive(Clone)]
struct Queue {
    reconciler: Reconciler,
    stop: CancellationToken,
    errors: Arc<Mutex<HashMap<String, (u32, Instant)>>>,
    metrics: Arc<Metrics>,
}

fn api<K>(kube: &Kubernetes, namespace: &str) -> Api<K>
where
    K: Resource<DynamicType = (), Scope = NamespaceResourceScope>,
{
    if namespace.is_empty() {
        Api::all(kube.client().clone())
    } else {
        kube.namespaced(namespace)
    }
}

async fn queue(
    reconciler: Reconciler,
    namespace: &str,
    stop: CancellationToken,
    metrics: Arc<Metrics>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let watched = watcher::Config::default();
    let kube = &reconciler.kube;
    let clusters = api::<ZookeeperCluster>(kube, namespace);
    let controller = Controller::new(clusters, watched.clone());
    let store = controller.store();
    let accounts_store = store.clone();
    let tls_store = store.clone();
    let claims_store = store;
    let pods = changed_events(
        watcher::watcher(api(kube, namespace), watched.clone()),
        |pod: &Pod| {
            (
                pod.status.as_ref().and_then(|status| status.phase.clone()),
                is_pod_ready(pod),
                annotation(&pod.metadata, REVISION_ANNOTATION).to_owned(),
            )
        },
    );
    let resync = stream::unfold((), |()| async {
        sleep(WATCH_RESYNC).await;
        Some(((), ()))
    });
    metrics.start_controller();
    let context = Queue {
        reconciler: reconciler.clone(),
        stop: stop.clone(),
        errors: Arc::default(),
        metrics,
    };
    let responses = controller
        .owns(api::<StatefulSet>(kube, namespace), watched.clone())
        .owns(api::<ConfigMap>(kube, namespace), watched.clone())
        .owns(api::<Service>(kube, namespace), watched.clone())
        .owns(api::<Secret>(kube, namespace), watched.clone())
        .owns(api::<PodDisruptionBudget>(kube, namespace), watched.clone())
        .watches_stream(pods, |pod: Pod| {
            let name = pod
                .labels()
                .get("app.kubernetes.io/instance")
                .filter(|name| !name.is_empty());
            pod.namespace()
                .zip(name)
                .map(|(namespace, name)| ObjectRef::new(name).within(&namespace))
        })
        .watches(
            api::<Secret>(kube, namespace),
            watched.clone(),
            move |secret| {
                let name = secret.name_any();
                let mut refs: Vec<ObjectRef<ZookeeperCluster>> = Vec::new();
                if secret.type_.as_deref() == Some(JAAS_USERS_SECRET_TYPE) {
                    refs.extend(
                        accounts_store
                            .state_filter(|cluster| {
                                cluster.metadata.namespace == secret.metadata.namespace
                                    && cluster
                                        .spec
                                        .client_auth
                                        .as_ref()
                                        .is_some_and(|auth| auth.users_secret_name == name)
                            })
                            .into_iter()
                            .map(|cluster| ObjectRef::from_obj(cluster.as_ref())),
                    );
                }
                // External client TLS Secrets carry no ownerReference; without
                // this mapping their deletion is only noticed on a CR change or
                // the ten-hour resync.
                refs.extend(
                    tls_store
                        .state_filter(|cluster| {
                            cluster.metadata.namespace == secret.metadata.namespace
                                && cluster
                                    .spec
                                    .client_tls
                                    .as_ref()
                                    .is_some_and(|tls| tls.secret_name == name)
                        })
                        .into_iter()
                        .map(|cluster| ObjectRef::from_obj(cluster.as_ref())),
                );
                refs.into_iter()
                    .collect::<HashSet<_>>()
                    .into_iter()
                    .collect::<Vec<_>>()
            },
        )
        .watches_stream(
            changed_events(watcher::watcher(api(kube, namespace), watched), claim_state),
            move |claim| {
                // Retained and recovery PVCs carry the instance label but no
                // ownerReference to the CR; their events must reach the cluster.
                let Some(instance) = claim
                    .labels()
                    .get("app.kubernetes.io/instance")
                    .filter(|instance| !instance.is_empty())
                else {
                    return Vec::new();
                };
                claims_store
                    .state_filter(|cluster| {
                        cluster.metadata.namespace == claim.metadata.namespace
                            && cluster.metadata.name.as_deref() == Some(instance)
                    })
                    .into_iter()
                    .map(|cluster| ObjectRef::from_obj(cluster.as_ref()))
                    .collect()
            },
        )
        .reconcile_all_on(resync)
        .with_config(Config::default().concurrency(1))
        .graceful_shutdown_on(stop.cancelled_owned())
        .run(reconcile, retry, Arc::new(context));
    responses
        .for_each(|response| {
            if let Err(error) = response {
                // The CR status carries only the top message; the full chain
                // and the classification belong in the log.
                match &error {
                    ControllerError::ReconcilerFailed(cause, object) => {
                        tracing::warn!(
                            %object,
                            category = cause.category(),
                            chain = %crate::reconcile::error_chain(cause),
                            "controller reconciliation failed"
                        );
                    }
                    _ => tracing::warn!(%error, "controller reconciliation failed"),
                }
            }
            future::ready(())
        })
        .await;
    Ok(())
}

async fn reconcile(cluster: Arc<ZookeeperCluster>, ctx: Arc<Queue>) -> Result<Action, Error> {
    let metrics = &ctx.metrics;
    let _active = Active::new(metrics.workers.with_label_values(&[CONTROLLER]));
    let _timer = metrics
        .reconcile_time
        .with_label_values(&[CONTROLLER])
        .start_timer();
    let result = tokio::select! {
        biased;
        () = ctx.stop.cancelled() => return Ok(Action::await_change()),
        result = AssertUnwindSafe(ctx.reconciler.reconcile(&cluster)).catch_unwind() => result,
    };
    let result = match result {
        Ok(result) => result,
        Err(cause) => {
            metrics
                .reconcile_panics
                .with_label_values(&[CONTROLLER])
                .inc();
            let reason = cause
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| cause.downcast_ref::<&str>().copied())
                .unwrap_or("unknown panic");
            Err(Error::Policy(format!("panic: {reason} [recovered]")))
        }
    };
    let label = match &result {
        Err(_) => {
            metrics
                .reconcile_errors
                .with_label_values(&[CONTROLLER])
                .inc();
            "error"
        }
        Ok(None) => "success",
        Ok(Some(delay)) if delay.is_zero() => "requeue",
        Ok(Some(_)) => "requeue_after",
    };
    metrics
        .reconcile_total
        .with_label_values(&[CONTROLLER, label])
        .inc();
    match result {
        Ok(after) => {
            ctx.errors
                .lock()
                .expect("reconciliation retry table")
                .remove(cluster.metadata.uid.as_deref().unwrap_or_default());
            Ok(after.map_or_else(Action::await_change, Action::requeue))
        }
        Err(error) => Err(error),
    }
}

fn retry(cluster: Arc<ZookeeperCluster>, _: &Error, ctx: Arc<Queue>) -> Action {
    let mut errors = ctx.errors.lock().expect("reconciliation retry table");
    let now = Instant::now();
    errors.retain(|_, (_, last)| now.duration_since(*last) < Duration::from_secs(3600));
    let (count, last) = errors
        .entry(cluster.metadata.uid.clone().unwrap_or_default())
        .or_insert((0, now));
    let duration = Duration::from_millis((5_u64 << (*count).min(18)).min(1_000_000));
    *count += 1;
    *last = now;
    Action::requeue(duration)
}

// PVC ownership, recovery and finalization read identity, labels and deletion,
// not status.capacity or conditions. A same-name replacement must still wake us.
fn claim_state(claim: &PersistentVolumeClaim) -> impl PartialEq + use<> {
    (
        claim.metadata.uid.clone(),
        claim.metadata.labels.clone(),
        claim.metadata.deletion_timestamp.is_some(),
    )
}

fn changed_events<K: Resource + Send, S: PartialEq + Send>(
    events: impl futures::Stream<Item = Result<watcher::Event<K>, watcher::Error>> + Send,
    state_of: impl Fn(&K) -> S + Send,
) -> impl futures::Stream<Item = Result<K, watcher::Error>> + Send {
    events
        .scan(
            HashMap::<(String, String), S>::new(),
            move |stored, event| {
                let output = match event {
                    Ok(watcher::Event::Init) => {
                        stored.clear();
                        None
                    }
                    Ok(watcher::Event::InitDone) => None,
                    Ok(watcher::Event::Delete(obj)) => {
                        stored.remove(&object_key(obj.meta()));
                        Some(Ok(obj))
                    }
                    Ok(watcher::Event::Apply(obj) | watcher::Event::InitApply(obj)) => {
                        let state = state_of(&obj);
                        let key = object_key(obj.meta());
                        if stored.get(&key) == Some(&state) {
                            None
                        } else {
                            stored.insert(key, state);
                            Some(Ok(obj))
                        }
                    }
                    Err(error) => Some(Err(error)),
                };
                future::ready(Some(output))
            },
        )
        .filter_map(future::ready)
}

#[tokio::test]
async fn claim_events_ignore_status_only_updates_but_keep_lifecycle_changes() {
    use watcher::Event::*;
    let mut claim = PersistentVolumeClaim::default();
    let mut events = vec![Init, InitApply(claim.clone()), InitDone];
    claim.status = Some(Default::default());
    claim.metadata.resource_version = Some("2".into());
    events.push(Apply(claim.clone()));
    claim.labels_mut().insert("owner".into(), "new".into());
    events.push(Apply(claim.clone()));
    claim.metadata.uid = Some("replacement".into());
    events.push(Apply(claim.clone()));
    claim.metadata.deletion_timestamp =
        Some(serde_json::from_str(r#""2026-01-01T00:00:00Z""#).unwrap());
    events.extend([
        Apply(claim.clone()),
        Delete(claim.clone()),
        Apply(claim.clone()),
        Init,
        InitApply(claim),
    ]);
    let output = changed_events(stream::iter(events.into_iter().map(Ok)), claim_state)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(output.len(), 7);
    assert!(output[1].as_ref().unwrap().labels().contains_key("owner"));
}

fn object_key(metadata: &ObjectMeta) -> (String, String) {
    (
        metadata.namespace.clone().unwrap_or_default(),
        metadata.name.clone().unwrap_or_default(),
    )
}
