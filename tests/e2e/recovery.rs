use super::support::*;
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::env;

const DENIAL: &str = "zk-shrink-fault: StatefulSet replica update withheld";
const FAULT: &str = r#"apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingAdmissionPolicy
metadata:
  name: zk-shrink-fault
spec:
  failurePolicy: Fail
  matchConstraints:
    resourceRules:
      - apiGroups: ["apps"]
        apiVersions: ["v1"]
        operations: ["UPDATE"]
        resources: ["statefulsets"]
  validations:
    - expression: "object.metadata.name != 'zk' || object.metadata.namespace != 'default' || object.spec.replicas == oldObject.spec.replicas"
      message: "zk-shrink-fault: StatefulSet replica update withheld"
---
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingAdmissionPolicyBinding
metadata:
  name: zk-shrink-fault
spec:
  policyName: zk-shrink-fault
  validationActions: [Deny]
"#;

// Read the committed configuration independently of the controller's parser.
fn parse(raw: &str) -> Result<(i64, Vec<i32>)> {
    let mut version = None;
    let mut ids = Vec::new();
    for line in raw.lines() {
        let Some((key, value)) = line.trim().split_once('=') else {
            continue;
        };
        if key == "version" {
            ensure!(version.is_none());
            version = Some(i64::try_from(u64::from_str_radix(value, 16)?)?);
        }
        if let Some(server) = key.strip_prefix("server.") {
            let id = server.parse::<i32>()?;
            ensure!(id > 0);
            ids.push(id);
        }
    }
    ensure!(!ids.is_empty());
    ids.sort();
    Ok((version.context("missing config version")?, ids))
}
#[test]
fn committed_config() {
    assert_eq!(
        parse("server.2=b\nversion=ff\nserver.1=a").unwrap(),
        (255, vec![1, 2])
    );
    for bad in [
        "version=1",
        "server.1=a",
        "server.1=a\nversion=1\nversion=2",
        "server.0=a\nversion=2",
    ] {
        assert!(parse(bad).is_err());
    }
}
fn leader() -> Result<String> {
    k(&[
        "-n",
        SYSTEM,
        "get",
        "lease/zookeeper-operator.zookeeper.operator.io",
        "-ojsonpath={.spec.holderIdentity}",
    ])
}
fn leader_pod(id: &str) -> Result<String> {
    Ok(format!(
        "pod/{}",
        id.split_once('_').context("leader identity")?.0
    ))
}

pub fn shrink(name: &str, cr: Value) -> Result<()> {
    create(&cr, 3)?;
    let before = claims(name, 3)?;
    let addr = endpoint(name);
    let observer = format!("{name}-0.{name}-headless{DNS}:2181");
    let config = || parse(&probe(&observer, "config", &[])?);
    probe(&addr, "init", &[])?;
    let (version, ids) = config()?;
    ensure!(ids.len() == 3);
    input(&["apply", "-f", "-"], FAULT)?;
    eventually(60, || {
        let patch = k(&[
            "patch",
            "sts",
            name,
            "--dry-run=server",
            "--type=merge",
            "-p",
            r#"{"spec":{"replicas":2}}"#,
        ]);
        ensure!(
            patch.is_err_and(|e| format!("{e:#}").contains(DENIAL)),
            "fault not active"
        );
        Ok(())
    })?;
    let child = writer(&addr, &[])?;
    scale(name, 2)?;
    let committed = eventually(90, || {
        let (current, ids) = config()?;
        ensure!(current != version && ids == [1, 2]);
        ensure!(get("sts", name)?["spec"]["replicas"] == 3);
        let cr = get("zk", name)?;
        let op = &cr["status"]["operation"];
        ensure!(op["phase"] == "Failed" && text(&op["message"])?.contains(DENIAL));
        Ok(current)
    })?;
    let old = leader()?;
    eprintln!("committed [1,2] at {committed:x}; replacing {old} before shrink");
    k(&[
        "-n",
        SYSTEM,
        "delete",
        &leader_pod(&old)?,
        "--force",
        "--grace-period=0",
        "--wait=false",
    ])?;
    eventually(100, || {
        let new = leader()?;
        ensure!(new != old);
        ensure!(k(&["-n", SYSTEM, "logs", &leader_pod(&new)?, "--tail=100"])?.contains(DENIAL));
        Ok(())
    })?;
    ensure!(config()?.0 == committed && get("sts", name)?["spec"]["replicas"] == 3);
    k(&[
        "delete",
        "validatingadmissionpolicybinding/zk-shrink-fault",
        "validatingadmissionpolicy/zk-shrink-fault",
        "--ignore-not-found",
    ])?;
    members(name, 2)?;
    ensure!(config()?.0 == committed && claims(name, 3)? == before);
    let expected = stop(child)?;
    ensure!(probe(&addr, "check", &[])? == expected);
    Ok(())
}

fn make(target: &str) -> Result<String> {
    output(
        timed_command(300, "make")?
            .args(["-C", "..", target])
            .env("KUBECONFIG", env::var("ZK_E2E_KUBECONFIG")?)
            .output()?,
    )
}
pub fn undeploy(name: &str, mut cr: Value) -> Result<()> {
    create(&cr, 3)?;
    plain(name)?;
    let before = claims(name, 3)?;
    ensure!(make("undeploy").is_err_and(|e| e.to_string().contains("refusing to undeploy")));
    let deployment = || {
        k(&[
            "-n",
            SYSTEM,
            "get",
            "deployment/zookeeper-operator",
            "--ignore-not-found",
            "-oname",
        ])
    };
    ensure!(!deployment()?.is_empty());
    delete(name)?;
    ensure!(claims(name, 3)? == before);
    make("undeploy")?;
    get("crd", "zookeeperclusters.zookeeper.operator.io")?;
    get("namespace", SYSTEM)?;
    ensure!(deployment()?.is_empty());
    absent(
        "validatingwebhookconfiguration",
        "zookeeper-operator-validating-webhook-configuration",
    )?;
    ensure!(claims(name, 3)? == before);
    make("deploy")?;
    cr["metadata"]["name"] = json!("zk-reinstall");
    create(&cr, 3)?;
    plain("zk-reinstall")?;
    cleanup("zk-reinstall")
}
