use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{
    cell::Cell,
    collections::BTreeMap,
    env,
    io::Write,
    process::{Child, Command, Output, Stdio},
    thread,
    time::{Duration, Instant},
};

pub const CLIENT: &str = "e2e-client";
pub const DNS: &str = ".default.svc.cluster.local";
pub const SYSTEM: &str = "zookeeper-operator-system";
const INSTANCE: &str = "app.kubernetes.io/instance";
pub type Uids = BTreeMap<String, String>;

pub fn text(v: &Value) -> Result<&str> {
    v.as_str()
        .filter(|s| !s.is_empty())
        .context("expected non-empty string")
}
pub fn array(v: &Value) -> Result<&[Value]> {
    Ok(v.as_array().context("expected array")?)
}
// The suite runs synchronously on one test thread. Diagnostics run outside
// this budget, with their own per-command limits and the shell backstop.
thread_local! {
    static DEADLINE: Cell<Option<Instant>> = const { Cell::new(None) };
}

pub fn with_budget<T>(budget: Duration, run: impl FnOnce() -> Result<T>) -> Result<T> {
    let previous = DEADLINE.replace(Some(Instant::now() + budget));
    let result = run();
    let expired = remaining().is_err();
    DEADLINE.set(previous);
    if expired {
        let message = format!("E2E suite timed out after {budget:?}");
        return Err(match result {
            Err(err) => err.context(message),
            Ok(_) => anyhow::anyhow!(message),
        });
    }
    result
}

pub fn remaining() -> Result<Duration> {
    let Some(end) = DEADLINE.get() else {
        return Ok(Duration::MAX);
    };
    let left = end.saturating_duration_since(Instant::now());
    ensure!(!left.is_zero(), "E2E suite deadline reached");
    Ok(left)
}

fn poll_delay() -> Result<()> {
    thread::sleep(remaining()?.min(Duration::from_secs(2)));
    Ok(())
}

pub fn eventually<T>(seconds: u64, mut check: impl FnMut() -> Result<T>) -> Result<T> {
    let since = Instant::now();
    loop {
        remaining()?;
        match check() {
            Ok(value) => return Ok(value),
            Err(e) if since.elapsed().as_secs() >= seconds => {
                return Err(e.context(format!("timed out after {seconds}s")));
            }
            Err(_) => poll_delay()?,
        }
    }
}
pub fn consistently(seconds: u64, check: impl Fn() -> Result<()>) -> Result<()> {
    let start = Instant::now();
    loop {
        remaining()?;
        check()?;
        if start.elapsed().as_secs() >= seconds {
            return Ok(());
        }
        poll_delay()?;
    }
}
pub fn timed_command(seconds: u64, program: &str) -> Result<Command> {
    let limit = remaining()?.min(Duration::from_secs(seconds));
    // GNU timeout treats zero as unlimited. Round up to a positive millisecond.
    let millis = limit.as_nanos().div_ceil(1_000_000);
    let mut cmd = Command::new("timeout");
    cmd.args([
        "-k",
        "5",
        &format!("{}.{:03}", millis / 1000, millis % 1000),
        program,
    ]);
    Ok(cmd)
}

fn kubectl(seconds: u64) -> Result<Command> {
    let mut cmd = timed_command(seconds, "kubectl")?;
    cmd.args([
        "--kubeconfig",
        &env::var("ZK_E2E_KUBECONFIG").expect("disposable kubeconfig"),
        "-n",
        "default",
    ]);
    Ok(cmd)
}
pub fn output(out: Output) -> Result<String> {
    let stdout = String::from_utf8_lossy(&out.stdout);
    ensure!(
        out.status.success(),
        "{}: {}{}",
        out.status,
        stdout,
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(stdout.trim().to_owned())
}
pub fn command(seconds: u64, args: &[&str], stdin: Option<Stdio>) -> Result<String> {
    let out = kubectl(seconds)?
        .args(args)
        .stdin(stdin.unwrap_or_else(Stdio::null))
        .output()?;
    output(out).with_context(|| format!("kubectl {}", args.join(" ")))
}
pub fn k(args: &[&str]) -> Result<String> {
    command(15, args, None)
}
pub fn input(args: &[&str], value: &str) -> Result<String> {
    let mut child = kubectl(30)?
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    child.stdin.take().unwrap().write_all(value.as_bytes())?;
    output(child.wait_with_output()?)
}
pub fn submit(value: &Value, dry: bool) -> Result<()> {
    input(
        &[
            "create",
            "-f",
            "-",
            if dry {
                "--dry-run=server"
            } else {
                "--dry-run=none"
            },
        ],
        &value.to_string(),
    )?;
    Ok(())
}
pub fn create(cr: &Value, n: usize) -> Result<()> {
    submit(cr, false)?;
    members(text(&cr["metadata"]["name"])?, n)
}
pub fn get(kind: &str, name: &str) -> Result<Value> {
    Ok(serde_json::from_str(&k(&["get", kind, name, "-ojson"])?)?)
}
pub fn absent(kind: &str, name: &str) -> Result<()> {
    ensure!(
        k(&["get", kind, name, "--ignore-not-found", "-oname"])?.is_empty(),
        "{kind}/{name} still exists"
    );
    Ok(())
}
pub fn list(kind: &str, name: &str) -> Result<Vec<Value>> {
    let doc: Value = serde_json::from_str(&k(&[
        "get",
        kind,
        "-l",
        &format!("{INSTANCE}={name}"),
        "-ojson",
    ])?)?;
    Ok(array(&doc["items"])?.to_vec())
}
pub fn patch(name: &str, merge: Value) -> Result<()> {
    k(&[
        "patch",
        "zk",
        name,
        "--type=merge",
        "-p",
        &merge.to_string(),
    ])?;
    Ok(())
}
pub fn scale(name: &str, n: usize) -> Result<()> {
    k(&["scale", &format!("zk/{name}"), &format!("--replicas={n}")])?;
    Ok(())
}
pub fn expand_shrink(name: &str) -> Result<()> {
    for n in [5, 3] {
        scale(name, n)?;
        members(name, n)?;
    }
    Ok(())
}
pub fn condition<'a>(cr: &'a Value, kind: &str, status: bool) -> Result<&'a Value> {
    let condition = array(&cr["status"]["conditions"])?
        .iter()
        .find(|c| c["type"] == kind)
        .with_context(|| format!("missing {kind}"))?;
    ensure!(
        condition["observedGeneration"] == cr["metadata"]["generation"]
            && condition["status"] == if status { "True" } else { "False" },
        "{condition}"
    );
    Ok(condition)
}
pub fn members(name: &str, n: usize) -> Result<()> {
    eventually(240, || {
        let cr = get("zk", name)?;
        let s = &cr["status"];
        let m = array(&s["members"])?;
        ensure!(
            s["replicas"] == n
                && s["readyReplicas"] == n
                && m.len() == n
                && m.iter().all(|v| v["ready"] == true && v["synced"] == true),
            "{name}: expected {n} synced members: {s}"
        );
        for (key, value) in [
            ("Available", true),
            ("ConfigurationReady", true),
            ("Progressing", false),
        ] {
            condition(&cr, key, value)?;
        }
        Ok(())
    })
}
pub fn delete(name: &str) -> Result<()> {
    command(
        130,
        &[
            "delete",
            "zk",
            name,
            "--cascade=foreground",
            "--ignore-not-found",
            "--wait",
            "--timeout=120s",
        ],
        None,
    )?;
    Ok(())
}
pub fn cleanup(name: &str) -> Result<()> {
    delete(name)?;
    command(
        70,
        &[
            "delete",
            "pvc",
            "-l",
            &format!("{INSTANCE}={name}"),
            "--ignore-not-found",
            "--wait",
            "--timeout=60s",
        ],
        None,
    )?;
    Ok(())
}
pub fn diagnose(name: &str) {
    let label = format!("{INSTANCE}={name}");
    for args in [
        vec!["describe", "zk", name],
        vec!["get", "pods,sts,pdb,pvc,svc", "-l", &label, "-owide"],
        vec!["describe", "pods", "-l", &label],
        vec![
            "logs",
            "-l",
            &label,
            "-c",
            "zookeeper",
            "--prefix",
            "--tail=30",
        ],
    ] {
        match k(&args) {
            Ok(s) => eprintln!("{s}"),
            Err(e) => eprintln!("{e:#}"),
        }
    }
}
fn uids(items: &[Value]) -> Result<Uids> {
    items
        .iter()
        .map(|obj| {
            let m = &obj["metadata"];
            Ok((text(&m["name"])?.into(), text(&m["uid"])?.into()))
        })
        .collect()
}
pub fn pods(name: &str) -> Result<Uids> {
    uids(&list("pods", name)?)
}
pub fn bound(name: &str, n: usize) -> Result<Vec<Value>> {
    let claims = list("pvc", name)?;
    ensure!(claims.len() == n, "expected {n} PVCs, got {}", claims.len());
    for c in &claims {
        ensure!(c["status"]["phase"] == "Bound" && c["spec"]["storageClassName"] == "local-path");
    }
    Ok(claims)
}
pub fn claims(name: &str, n: usize) -> Result<Uids> {
    uids(&bound(name, n)?)
}
pub fn roll(name: &str, old: &Uids) -> Result<()> {
    ensure!(!old.is_empty());
    eventually(240, || {
        let new = pods(name)?;
        ensure!(
            new.len() == old.len() && old.iter().all(|(k, v)| new.get(k).is_some_and(|u| u != v)),
            "waiting for pod replacement: {new:?}"
        );
        Ok(())
    })?;
    members(name, old.len())
}
pub fn discovery(name: &str) -> Result<Value> {
    Ok(get("cm", &format!("{name}-discovery"))?["data"].take())
}
pub fn config(name: &str) -> Result<String> {
    k(&[
        "exec",
        &format!("{name}-0"),
        "-c",
        "zookeeper",
        "--",
        "cat",
        "/data/conf/zoo.cfg",
    ])
}
pub fn pdb(name: &str, min: usize) -> Result<()> {
    eventually(60, || {
        let p = get("pdb", name)?;
        ensure!(
            p["spec"]["minAvailable"] == min
                && p["status"]["observedGeneration"] == p["metadata"]["generation"]
                && p["status"]["desiredHealthy"] == min,
            "{p}"
        );
        Ok(())
    })
}
pub fn endpoint(name: &str) -> String {
    format!("{name}-client{DNS}:2181")
}
pub fn probe(endpoint: &str, mode: &str, opts: &[&str]) -> Result<String> {
    k(&[
        &[
            "exec",
            CLIENT,
            "--",
            "/tmp/client",
            "-endpoint",
            endpoint,
            "-mode",
            mode,
        ][..],
        opts,
    ]
    .concat())
}
pub fn plain(name: &str) -> Result<()> {
    round_trip(&endpoint(name))
}
pub fn round_trip(endpoint: &str) -> Result<()> {
    eventually(60, || probe(endpoint, "session", &[]))?;
    probe(endpoint, "init", &[])?;
    ensure!(probe(endpoint, "check", &[])? == "0");
    Ok(())
}
pub fn persisted(name: &str) -> Result<()> {
    eventually(60, || {
        ensure!(probe(&endpoint(name), "check", &[])? == "0");
        Ok(())
    })
}
pub fn writer(endpoint: &str, opts: &[&str]) -> Result<Child> {
    k(&["exec", CLIENT, "--", "rm", "-f", "/tmp/stop-writer"])?;
    Ok(kubectl(300)?
        .args([
            "exec",
            CLIENT,
            "--",
            "/tmp/client",
            "-endpoint",
            endpoint,
            "-mode",
            "continuity",
        ])
        .args(opts)
        .stdout(Stdio::piped())
        .spawn()?)
}
pub fn stop(mut child: Child) -> Result<String> {
    k(&["exec", CLIENT, "--", "touch", "/tmp/stop-writer"])?;
    eventually(25, || {
        ensure!(child.try_wait()?.is_some(), "writer still running");
        Ok(())
    })?;
    output(child.wait_with_output()?)
}
pub fn secret(name: &str, kind: &str, data: Value) -> Result<()> {
    submit(
        &json!({"apiVersion":"v1","kind":"Secret","type":kind,"immutable":true,"metadata":{"name":name},"stringData":data}),
        false,
    )
}

#[test]
fn deadline_stops_retries_and_restores_diagnostics() -> Result<()> {
    let mut attempts = 0;
    let result: Result<()> = with_budget(Duration::from_millis(50), || {
        eventually(60, || {
            attempts += 1;
            anyhow::bail!("retry")
        })
    });
    assert!(result.unwrap_err().to_string().contains("suite timed out"));
    assert!(attempts <= 1);
    assert_eq!(remaining()?, Duration::MAX);
    Ok(())
}

#[test]
fn deadline_limits_running_commands() -> Result<()> {
    let result = with_budget(Duration::from_millis(100), || {
        let status = timed_command(10, "sleep")?.arg("3").status()?;
        assert_eq!(status.code(), Some(124));
        Ok(())
    });
    assert!(result.unwrap_err().to_string().contains("suite timed out"));
    assert!(with_budget(Duration::ZERO, || consistently(10, || panic!())).is_err());
    Ok(())
}
