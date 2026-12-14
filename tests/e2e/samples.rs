use super::{BASIC, support::*};
use anyhow::{Context, Result, ensure};
use serde_json::Value;
use std::collections::BTreeMap;

pub fn run(case: &str, name: &str, cr: Value) -> Result<()> {
    if case == "zk_zone_scheduling" {
        return zones(name, &cr);
    }
    let n = if case == "zk_production" { 5 } else { 3 };
    create(&cr, n)?;
    if case == "zk_observability" {
        return observability(name);
    }
    plain(name)?;
    match case {
        BASIC => {
            ensure!(discovery(name)?["ZOOKEEPER"] == endpoint(name));
            let before = claims(name, 3)?;
            delete(name)?;
            ensure!(claims(name, 3)? == before);
        }
        "zk_production" => production(name, n, "20Gi", "10Gi", "2048m", 3)?,
        "zk_production_small" => production(name, n, "2Gi", "1Gi", "512m", 2)?,
        "zk_admin_disabled" | "zk_discovery_metrics_disabled" => {
            let pod = get("pod", &format!("{name}-0"))?;
            let ip = text(&pod["status"]["podIP"])?;
            if case == "zk_admin_disabled" {
                ensure!(
                    array(&pod["spec"]["containers"][0]["readinessProbe"]["exec"]["command"])?
                        .iter()
                        .any(|v| v.as_str().is_some_and(|s| s.contains("srvr")))
                );
                probe(&format!("{ip}:8080"), "tcp-closed", &[])?;
                ensure!(config(name)?.contains("4lw.commands.whitelist=ruok,srvr,mntr,stat"));
            } else {
                let stored = get("zk", name)?;
                ensure!(
                    stored["spec"]["discovery"]["enabled"] == false
                        && stored["spec"]["config"]["metrics"]["enabled"] == false
                );
                absent("cm", &format!("{name}-discovery"))?;
                ensure!(!config(name)?.contains("metricsProvider.className="));
                probe(&format!("{ip}:7000"), "tcp-closed", &[])?;
            }
        }
        "zk_config_tuning" => {
            let cfg = config(name)?;
            for setting in [
                "tickTime=1000",
                "initLimit=20",
                "syncLimit=10",
                "maxClientCnxns=0",
                "globalOutstandingLimit=5000",
                "snapCount=50000",
                "preAllocSize=131072",
                "autopurge.snapRetainCount=5",
                "autopurge.purgeInterval=12",
                "minSessionTimeout=4000",
                "maxSessionTimeout=40000",
                "fsync.warningthresholdms=1000",
            ] {
                ensure!(cfg.lines().any(|l| l == setting), "missing {setting}");
            }
        }
        _ => anyhow::bail!("unknown sample: {case}"),
    }
    Ok(())
}

fn production(name: &str, n: usize, data: &str, log: &str, heap: &str, min: usize) -> Result<()> {
    let mut counts = BTreeMap::new();
    let claims = bound(name, 2 * n)?;
    for pvc in &claims {
        let volume = text(&pvc["metadata"]["name"])?
            .split_once('-')
            .context("PVC name")?
            .0;
        let size = match volume {
            "data" => data,
            "datalog" => log,
            _ => anyhow::bail!("unexpected volume {volume}"),
        };
        ensure!(pvc["spec"]["resources"]["requests"]["storage"] == size);
        *counts.entry(volume).or_insert(0) += 1;
    }
    ensure!(counts == BTreeMap::from([("data", n), ("datalog", n)]));
    ensure!(config(name)?.contains("dataLogDir=/datalog\n"));
    pdb(name, min)?;
    let sts = get("sts", name)?;
    let tpl = &sts["spec"]["template"];
    ensure!(
        tpl["metadata"]["labels"]["team"] == "data-platform"
            && tpl["metadata"]["annotations"]["example.com/owner"] == "data-platform"
    );
    let flags = format!("-Xms{heap} -Xmx{heap}");
    ensure!(
        array(&tpl["spec"]["containers"][0]["env"])?
            .iter()
            .any(|v| v["name"] == "SERVER_JVMFLAGS"
                && v["value"].as_str().is_some_and(|s| s.contains(&flags)))
    );
    Ok(())
}

fn observability(name: &str) -> Result<()> {
    for (suffix, path, token, port) in [
        ("admin", "/commands/ruok", "\"error\"", 18081),
        ("metrics", "/metrics", "# TYPE", 7001),
    ] {
        let service = format!("{name}-{suffix}");
        let svc = get("svc", &service)?;
        if suffix == "admin" {
            ensure!(svc["metadata"]["annotations"]["example.com/owner"] == "data-platform");
        }
        ensure!(
            array(&svc["spec"]["ports"])?
                .iter()
                .any(|p| p["port"] == port)
        );
        let url = format!("http://{service}{DNS}:{port}{path}");
        eventually(60, || {
            ensure!(probe(&url, "http", &[])?.contains(token));
            Ok(())
        })?;
    }
    let pod = format!("{name}-0");
    let obj = get("pod", &pod)?;
    let annotations = &obj["metadata"]["annotations"];
    for (key, value) in [("scrape", "true"), ("port", "7001"), ("path", "/metrics")] {
        ensure!(annotations[format!("prometheus.io/{key}")] == value);
    }
    let logs = command(30, &["logs", &pod, "-c", "zookeeper", "--tail=100"], None)?;
    ensure!(
        logs.lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .any(|v| v["level"] == "INFO" && text(&v["ts"]).is_ok() && text(&v["msg"]).is_ok()),
        "missing JSON INFO record"
    );
    Ok(())
}

fn zones(name: &str, cr: &Value) -> Result<()> {
    let nodes: Value = serde_json::from_str(&k(&["get", "nodes", "-ojson"])?)?;
    let mut zones = BTreeMap::new();
    for node in array(&nodes["items"])? {
        let m = &node["metadata"];
        zones.insert(
            text(&m["name"])?,
            text(&m["labels"]["topology.kubernetes.io/zone"])?,
        );
    }
    let worker = zones
        .keys()
        .find(|s| s.ends_with("-worker"))
        .context("missing worker")?;
    k(&["taint", "node", worker, "dedicated=zookeeper:NoSchedule"])?;
    create(cr, 3)?;
    let mut occupied = vec![];
    for pod in list("pods", name)? {
        let s = &pod["spec"];
        occupied.push(*zones.get(text(&s["nodeName"])?).context("missing zone")?);
        ensure!(
            s["terminationGracePeriodSeconds"] == 120
                && s["nodeSelector"]["kubernetes.io/os"] == "linux"
        );
        ensure!(
            array(
                &s["affinity"]["podAntiAffinity"]["preferredDuringSchedulingIgnoredDuringExecution"]
            )?
            .iter()
            .any(|p| p["podAffinityTerm"]["topologyKey"] == "kubernetes.io/hostname")
        );
    }
    occupied.sort();
    ensure!(occupied == ["e2e-zone-1", "e2e-zone-2", "e2e-zone-3"]);
    k(&["taint", "node", worker, "dedicated:NoSchedule-"])?;
    Ok(())
}
