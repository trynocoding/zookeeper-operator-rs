use super::{access::Issuer, support::*};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::time::Instant;

const PASSWORD: &str = r#"dummy "quote" \ backslash test password"#;
const ROTATED: &str = r#"rotated "quote" \ backslash test password"#;
const PATH: &str = "/e2e-jaas-data";
const VALUE: &str = "jaas-test-value";
const GOOD: &str = "-Dzookeeper.fips-mode=false -Djava.security.auth.login.config=/tmp/jaas-good";
const ANON: &str = "-Dzookeeper.sasl.client=false";
const REJECT: &str = "Session closed because client failed to authenticate";
const TLS: &str = "-Dzookeeper.client.secure=true -Dzookeeper.clientCnxnSocket=org.apache.zookeeper.ClientCnxnSocketNetty -Dzookeeper.ssl.trustStore.location=/tmp/e2e-ca.crt -Dzookeeper.ssl.trustStore.type=PEM";
const TLS_SECRET: &str = "zk-jaas-tls-server";

fn install(file: &str, password: &str) -> Result<()> {
    let login = format!(
        r#"Client {{ org.apache.zookeeper.server.auth.DigestLoginModule required username="test_app" password={password:?}; }};"#
    );
    input(
        &[
            "exec",
            "-i",
            CLIENT,
            "--",
            "sh",
            "-c",
            r#"umask 077; cat > "/tmp/$1""#,
            "jaas",
            file,
        ],
        &login,
    )?;
    Ok(())
}
fn reconciliations() -> Result<u64> {
    let metrics = k(&[
        "get",
        "--raw",
        "/api/v1/namespaces/zookeeper-operator-system/services/zookeeper-operator-metrics:metrics/proxy/metrics",
    ])?;
    let mut total = 0;
    for line in metrics
        .lines()
        .filter(|s| s.starts_with("controller_runtime_reconcile_total{"))
    {
        total += line
            .split_whitespace()
            .nth(1)
            .context("missing counter")?
            .parse::<f64>()? as u64;
    }
    Ok(total)
}
fn idle() -> Result<()> {
    // Delayed requeues could mask a broken Secret watch. Require 30 quiet seconds.
    let mut last = reconciliations()?;
    let mut quiet = Instant::now();
    eventually(120, || {
        let current = reconciliations()?;
        if current != last {
            last = current;
            quiet = Instant::now();
        }
        ensure!(quiet.elapsed().as_secs() >= 30, "reconciler still active");
        Ok(())
    })
}

pub fn run(name: &str, mut cr: Value, tls: bool) -> Result<()> {
    let server = format!("{name}-client{DNS}");
    let mut users = text(&cr["spec"]["clientAuth"]["usersSecretName"])?.to_owned();
    if tls {
        users.push_str("-tls");
        cr["spec"]["clientAuth"]["usersSecretName"] = json!(users);
        cr["spec"]["clientTLS"]["secretName"] = json!(TLS_SECRET);
        Issuer::new(&server)?.issue(&server, TLS_SECRET, "2")?;
    }
    let accounts = |password: &str| {
        secret(
            &users,
            "zookeeper.operator.io/jaas-users",
            json!({"test_app":password}),
        )
    };
    accounts(PASSWORD)?;
    create(&cr, 3)?;
    install("jaas-good", PASSWORD)?;
    install("jaas-bad", "wrong-test-password")?;
    let addr = format!("{server}:{}", if tls { 2282 } else { 2181 });
    let cli = |flags: &str, args: &[&str]| {
        let flags = if tls {
            format!("{flags} {TLS}")
        } else {
            flags.into()
        };
        let mut cmd = vec![
            "exec",
            CLIENT,
            "--",
            "sh",
            "-c",
            r#"export CLIENT_JVMFLAGS="$1"; shift; exec zkCli.sh "$@" 2>&1"#,
            "jaas",
            &flags,
            "-server",
            &addr,
        ];
        cmd.extend_from_slice(args);
        command(60, &cmd, None)
    };
    let reject = |flags: &str, message: &str| -> Result<()> {
        let out = cli(flags, &["get", PATH]).unwrap_or_else(|e| format!("{e:#}"));
        ensure!(
            out.contains(message) && !out.contains(VALUE),
            "expected {message}: {out}"
        );
        Ok(())
    };
    ensure!(cli(GOOD, &["create", PATH, VALUE])?.contains(&format!("Created {PATH}")));
    if !tls {
        reject(
            "-Dzookeeper.fips-mode=false -Djava.security.auth.login.config=/tmp/jaas-bad",
            "AuthFailed",
        )?;
    }
    reject(ANON, REJECT)?;
    expand_shrink(name)?;
    if !tls {
        let old = pods(name)?;
        patch(name, json!({"spec":{"config":{"syncLimit":4}}}))?;
        roll(name, &old)?;
    }
    ensure!(cli(GOOD, &["get", PATH])?.contains(VALUE));
    if !tls {
        reject(ANON, REJECT)?;
        idle()?;
        let old = pods(name)?;
        let before = reconciliations()?;
        k(&["delete", "secret", &users])?;
        absent("secret", &users)?;
        accounts(ROTATED)?;
        eventually(10, || {
            ensure!(reconciliations()? > before);
            Ok(())
        })?;
        roll(name, &old)?;
        install("jaas-rotated", ROTATED)?;
        ensure!(
            cli(
                "-Dzookeeper.fips-mode=false -Djava.security.auth.login.config=/tmp/jaas-rotated",
                &["get", PATH]
            )?
            .contains(VALUE)
        );
        reject(GOOD, "AuthFailed")?;
    }
    delete(name)?;
    k(&["delete", "secret", &users])?;
    if tls {
        k(&["delete", "secret", TLS_SECRET])?;
    }
    Ok(())
}
