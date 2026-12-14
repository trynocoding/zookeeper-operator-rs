use super::support::*;
use anyhow::{Result, ensure};
use serde_json::{Value, json};

pub fn run(case: &str, name: &str, cr: Value) -> Result<()> {
    submit(&cr, false)?;
    match case {
        "zk_single_node_dev" => single(name),
        "zk_manual_upgrade" => manual(name),
        "zk_paused" => paused(name),
        "zk_stopped" => stopped(name),
        "zk_storage_delete" => {
            members(name, 3)?;
            let before = claims(name, 6)?;
            scale(name, 1)?;
            members(name, 1)?;
            ensure!(claims(name, 6)? == before);
            delete(name)?;
            ensure!(list("pvc", name)?.is_empty());
            Ok(())
        }
        _ => unreachable!(),
    }
}
fn init_limit(name: &str, n: usize) -> Result<()> {
    patch(name, json!({"spec":{"config":{"initLimit":n}}}))
}
fn single(name: &str) -> Result<()> {
    members(name, 1)?;
    plain(name)?;
    pdb(name, 1)?;
    let pod = get("pod", &format!("{name}-0"))?;
    ensure!(
        array(&pod["spec"]["volumes"])?
            .iter()
            .any(|v| v["name"] == "data" && v["emptyDir"].is_object())
    );
    ensure!(list("pvc", name)?.is_empty());
    let old = pods(name)?;
    init_limit(name, 12)?;
    eventually(60, || {
        let cr = get("zk", name)?;
        condition(&cr, "Progressing", true)?;
        ensure!(text(&cr["status"]["operation"]["message"])?.contains("quorum headroom"));
        Ok(())
    })?;
    ensure!(pods(name)? == old);
    patch(
        name,
        json!({"metadata":{"annotations":{"zookeeper.operator.io/allow-downtime-restart":"true"}}}),
    )?;
    roll(name, &old)?;
    ensure!(config(name)?.contains("initLimit=12\n"));
    Ok(())
}
fn manual(name: &str) -> Result<()> {
    members(name, 3)?;
    plain(name)?;
    let old = pods(name)?;
    let plan = || {
        let cr = get("zk", name)?;
        condition(&cr, "Progressing", true)?;
        let op = &cr["status"]["operation"];
        ensure!(op["phase"] == "WaitingForApproval");
        Ok(text(&op["planHash"])?.to_owned())
    };
    init_limit(name, 12)?;
    let stale = eventually(60, plan)?;
    init_limit(name, 13)?;
    let current = eventually(60, plan)?;
    ensure!(stale != current);
    let approve = |hash: &str| {
        patch(
            name,
            json!({"metadata":{"annotations":{"zookeeper.operator.io/approve-upgrade":hash}}}),
        )
    };
    approve(&stale)?;
    consistently(8, || {
        ensure!(plan()? == current && pods(name)? == old);
        Ok(())
    })?;
    approve(&current)?;
    roll(name, &old)?;
    ensure!(config(name)?.contains("initLimit=13\n"));
    persisted(name)
}
fn paused(name: &str) -> Result<()> {
    let wait = || {
        eventually(60, || {
            ensure!(
                condition(&get("zk", name)?, "Progressing", true)?["reason"]
                    == "ReconciliationPaused"
            );
            Ok(())
        })
    };
    let resume = || patch(name, json!({"spec":{"operation":{"paused":false}}}));
    let revision = || -> Result<String> {
        Ok(text(&get("sts",name)?["spec"]["template"]["metadata"]["annotations"]["zookeeper.operator.io/revision"])?.into())
    };
    wait()?;
    absent("sts", name)?;
    resume()?;
    members(name, 3)?;
    plain(name)?;
    let old = pods(name)?;
    let before = revision()?;
    patch(
        name,
        json!({"spec":{"operation":{"paused":true},"config":{"initLimit":12}}}),
    )?;
    wait()?;
    consistently(6, || {
        ensure!(pods(name)? == old && revision()? == before);
        Ok(())
    })?;
    resume()?;
    roll(name, &old)?;
    ensure!(config(name)?.contains("initLimit=12\n"));
    persisted(name)
}
fn stopped(name: &str) -> Result<()> {
    let wait = || {
        eventually(240, || {
            let cr = get("zk", name)?;
            ensure!(condition(&cr, "Available", false)?["reason"] == "Stopped");
            ensure!(
                cr["status"]["readyReplicas"].as_u64().unwrap_or_default() == 0
                    && pods(name)?.is_empty()
            );
            Ok(())
        })
    };
    let resume = || {
        patch(name, json!({"spec":{"operation":{"stopped":false}}}))?;
        members(name, 3)
    };
    let uid = |kind: &str, suffix: &str| -> Result<String> {
        Ok(text(&get(kind, &format!("{name}-{suffix}"))?["metadata"]["uid"])?.into())
    };
    wait()?;
    absent("sts", name)?;
    resume()?;
    plain(name)?;
    let before = claims(name, 3)?;
    let cm = uid("cm", "discovery")?;
    let secret = uid("secret", "superuser")?;
    patch(name, json!({"spec":{"operation":{"stopped":true}}}))?;
    wait()?;
    let cr = get("zk", name)?;
    ensure!(cr["status"]["recoveryReplicas"] == 3);
    text(&cr["status"]["recoveryVersion"])?;
    ensure!(get("sts", name)?["spec"]["replicas"] == 0 && claims(name, 3)? == before);
    ensure!(uid("cm", "discovery")? == cm && uid("secret", "superuser")? == secret);
    resume()?;
    ensure!(
        get("zk", name)?["status"]["recoveryReplicas"]
            .as_u64()
            .unwrap_or_default()
            == 0
    );
    ensure!(claims(name, 3)? == before);
    persisted(name)
}
