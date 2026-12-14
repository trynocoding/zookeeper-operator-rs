//! Black-box tests against a disposable kind cluster, never the current context.
mod access;
mod auth;
mod lifecycle;
mod recovery;
mod samples;
mod support;
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    env, fs,
    time::{Duration, Instant},
};
use support::*;

const BASIC: &str = "zk_v1alpha1_zookeepercluster";
const CASES: &[&str] = &[
    BASIC,
    "zk_private_registry",
    "zk_service_nodeport",
    "zk_service_loadbalancer",
    "zk_client_tls",
    "zk_client_auth",
    "client-auth-tls",
    "shrink-recovery",
    "zk_single_node_dev",
    "zk_manual_upgrade",
    "zk_paused",
    "zk_stopped",
    "zk_storage_delete",
    "zk_production",
    "zk_production_small",
    "zk_admin_disabled",
    "zk_observability",
    "zk_discovery_metrics_disabled",
    "zk_config_tuning",
    "zk_zone_scheduling",
    "undeploy-retention",
];

fn selected(case: &str, filter: &str) -> bool {
    let has = |label: &str| match label {
        "samples" => case.starts_with("zk_"),
        "smoke" => matches!(
            case,
            BASIC
                | "zk_private_registry"
                | "zk_service_loadbalancer"
                | "zk_client_tls"
                | "zk_client_auth"
        ),
        "client-auth" => matches!(case, "zk_client_auth" | "client-auth-tls"),
        _ => label == case,
    };
    filter.trim().is_empty()
        || filter.split("||").any(|term| {
            term.split("&&").all(|label| {
                let label = label.trim();
                match label.strip_prefix('!') {
                    Some(rest) => !has(rest.trim()),
                    None => has(label),
                }
            })
        })
}

fn sample(case: &str) -> Result<Value> {
    let raw = fs::read_to_string(format!("../config/samples/{case}.yaml"))?;
    let mut cr: Value = serde_saphyr::from_str(&raw)?;
    ensure!(cr["metadata"]["namespace"] == "default");
    if let Ok(tag) = env::var("ZK_TAG")
        && tag != "3.9.7"
    {
        cr["spec"]["image"]["tag"] = json!(tag);
    }
    Ok(cr)
}

#[test]
fn every_sample_has_one_scenario() -> Result<()> {
    let mut files = vec![];
    for entry in fs::read_dir("../config/samples")? {
        let path = entry?.path();
        if path.extension().is_some_and(|ext| ext == "yaml") {
            files.push(path.file_stem().unwrap().to_str().unwrap().to_owned());
        }
    }
    let mut cases: Vec<_> = CASES
        .iter()
        .copied()
        .filter(|case| selected(case, "samples"))
        .collect();
    files.sort();
    cases.sort();
    assert_eq!(files, cases);
    for case in cases {
        sample(case)?;
    }
    Ok(())
}

#[test]
fn label_filters() {
    let count = |filter| CASES.iter().filter(|case| selected(case, filter)).count();
    assert_eq!(count("client-auth || zk_v1alpha1_zookeepercluster"), 3);
    assert_eq!(count("smoke && !client-auth"), 4);
    assert_eq!(count("nonexistent"), 0);
}

#[test]
#[ignore = "requires disposable kind cluster; run make test-e2e"]
fn suite() -> Result<()> {
    let mut active = None;
    let start = Instant::now();
    let result = with_budget(Duration::from_secs(30 * 60), || run_suite(&mut active));
    if result.is_err() {
        let phase = active.as_ref().map_or("setup", |(case, _)| *case);
        eprintln!("FAILED {phase} (suite elapsed {:.1?})", start.elapsed());
        if let Some((_, name)) = active {
            diagnose(&name);
        }
    }
    result
}

fn run_suite(active: &mut Option<(&'static str, String)>) -> Result<()> {
    every_sample_has_one_scenario()?;
    let filter = env::var("E2E_LABEL_FILTER").unwrap_or_default();
    let mut cases: Vec<_> = CASES
        .iter()
        .copied()
        .filter(|c| selected(c, &filter))
        .collect();
    ensure!(!cases.is_empty(), "no cases for {filter:?}");
    // Stable ordering for reproducing order-dependent failures across machines.
    if let Ok(seed) = env::var("ZK_E2E_SEED")
        && !seed.is_empty()
    {
        let seed = seed.parse::<u64>()?;
        eprintln!("ZK_E2E_SEED={seed}");
        cases.sort_by_cached_key(|case| Sha256::digest(format!("{seed}:{case}")));
    }
    let config = env::var("ZK_E2E_KUBECONFIG")?;
    ensure!(!config.is_empty() && config == env::var("KUBECONFIG")?);
    let image = format!("zookeeper:{}", env::var("ZK_TAG")?);
    eventually(60, || {
        submit(&sample(BASIC)?, true)?;
        Ok(())
    })?;
    submit(
        &json!({
            "apiVersion": "v1", "kind": "Pod", "metadata": {"name": CLIENT},
            "spec": {
                "restartPolicy": "Never",
                "containers": [{"name": "probe", "image": image, "command": ["sleep", "3600"]}]
            }
        }),
        false,
    )?;
    command(
        100,
        &[
            "wait",
            "pod/e2e-client",
            "--for=condition=Ready",
            "--timeout=90s",
        ],
        None,
    )?;
    let file = fs::File::open(env::var("ZK_E2E_PROBE")?)?;
    command(
        60,
        &[
            "exec",
            "-i",
            CLIENT,
            "--",
            "sh",
            "-c",
            "cat >/tmp/client && chmod +x /tmp/client",
        ],
        Some(file.into()),
    )?;
    for (i, case) in cases.iter().enumerate() {
        remaining()?;
        eprintln!("[{}/{}] {case}", i + 1, cases.len());
        let start = Instant::now();
        let mut cr = sample(match *case {
            "client-auth-tls" => "zk_client_auth",
            "shrink-recovery" | "undeploy-retention" => BASIC,
            _ => case,
        })?;
        if *case == "client-auth-tls" {
            cr["metadata"]["name"] = json!("zk-jaas-tls");
        }
        let name = text(&cr["metadata"]["name"])?.to_owned();
        *active = Some((*case, name.clone()));
        let result = match *case {
            "zk_client_auth" | "client-auth-tls" => {
                auth::run(&name, cr, *case == "client-auth-tls")
            }
            "zk_client_tls" => access::tls(&name, cr),
            "zk_private_registry" | "zk_service_nodeport" | "zk_service_loadbalancer" => {
                access::service(case, &name, cr)
            }
            "shrink-recovery" => recovery::shrink(&name, cr),
            "undeploy-retention" => recovery::undeploy(&name, cr),
            "zk_single_node_dev" | "zk_manual_upgrade" | "zk_paused" | "zk_stopped"
            | "zk_storage_delete" => lifecycle::run(case, &name, cr),
            _ => samples::run(case, &name, cr),
        };
        // On failure leave the evidence for the harness's diagnostic and teardown trap.
        result.with_context(|| format!("scenario {case}"))?;
        cleanup(&name)?;
        remaining()?;
        *active = None;
        eprintln!("PASS {case} ({:.1?})", start.elapsed());
    }
    Ok(())
}
