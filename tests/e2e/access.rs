use super::support::*;
use anyhow::{Result, ensure};
use serde_json::{Value, json};
use std::{collections::BTreeSet, env, fs};

pub fn service(case: &str, name: &str, mut cr: Value) -> Result<()> {
    if case == "zk_private_registry" {
        let repo = env::var("ZK_E2E_REGISTRY")?;
        ensure!(!repo.is_empty());
        cr["spec"]["image"]["repository"] = json!(repo);
        create(&cr, 3)?;
        plain(name)?;
        let image = format!("{repo}:{}", env::var("ZK_TAG")?);
        let mut nodes = BTreeSet::new();
        for pod in list("pods", name)? {
            let spec = &pod["spec"];
            nodes.insert(text(&spec["nodeName"])?.to_owned());
            ensure!(spec["imagePullSecrets"] == json!([{"name":"zk-regcred"}]));
            for (field, id) in [
                ("initContainers", "init-config"),
                ("containers", "zookeeper"),
            ] {
                ensure!(array(&spec[field])?.iter().any(|c| c["name"] == id
                    && c["image"] == image
                    && c["imagePullPolicy"] == "Always"));
            }
        }
        ensure!(nodes.len() == 3);
        return Ok(());
    }
    create(&cr, 3)?;
    let svc = get("svc", &format!("{name}-client"))?;
    let spec = &svc["spec"];
    let ports = array(&spec["ports"])?;
    ensure!(ports.len() == 1 && ports[0]["port"] == 2181);
    ensure!(discovery(name)?.get("ZOOKEEPER_EXTERNAL").is_none());
    if case == "zk_service_nodeport" {
        ensure!(spec["type"] == "NodePort" && ports[0]["name"] == "client");
        let port = ports[0]["nodePort"].as_u64().unwrap_or_default();
        ensure!(port > 0);
        let pod = get("pod", CLIENT)?;
        let ip = text(&pod["status"]["hostIP"])?;
        round_trip(&format!("{ip}:{port}"))?;
        ensure!(
            get("zk", name)?["status"]["endpoints"]["external"]
                .as_str()
                .unwrap_or_default()
                .is_empty()
        );
        ensure!(discovery(name)?["ZOOKEEPER"] == endpoint(name));
    } else {
        plain(name)?;
        ensure!(spec["type"] == "LoadBalancer");
        ensure!(
            svc["metadata"]["annotations"]["external-dns.alpha.kubernetes.io/hostname"]
                == "zk-lb.example.com"
        );
        ensure!(get("svc", &format!("{name}-admin"))?["spec"]["type"] == "ClusterIP");
        external(name, 2181)?;
    }
    Ok(())
}

fn external(name: &str, port: u16) -> Result<()> {
    let service = format!("{name}-client");
    for ingress in [
        json!([{"hostname":"external.example.test"},{"ip":"192.0.2.10"}]),
        Value::Null,
    ] {
        let patch = json!({"status":{"loadBalancer":{"ingress":ingress}}});
        eventually(20, || {
            k(&[
                "patch",
                "svc",
                &service,
                "--subresource=status",
                "--type=merge",
                "-p",
                &patch.to_string(),
            ])
        })?;
        eventually(60, || {
            let cr = get("zk", name)?;
            let actual = cr["status"]["endpoints"]["external"]
                .as_str()
                .unwrap_or_default();
            let data = discovery(name)?;
            if ingress.is_null() {
                ensure!(actual.is_empty() && data.get("ZOOKEEPER_EXTERNAL").is_none());
                ensure!(data["ZOOKEEPER"] == format!("{service}{DNS}:{port}"));
            } else {
                let expected = format!("192.0.2.10:{port},external.example.test:{port}");
                ensure!(actual == expected && data["ZOOKEEPER_EXTERNAL"] == expected);
            }
            Ok(())
        })?;
    }
    Ok(())
}

// Keep the test CA and RSA fixtures independent of certtool.
pub struct Issuer(tempfile::TempDir);
impl Issuer {
    fn openssl(&self, args: &[&str]) -> Result<String> {
        output(
            timed_command(60, "openssl")?
                .current_dir(self.0.path())
                .args(args)
                .output()?,
        )
    }
    pub fn new(server: &str) -> Result<Self> {
        let ca = Self(tempfile::tempdir()?);
        ca.openssl(&[
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            "ca.key",
            "-out",
            "ca.crt",
            "-subj",
            "/CN=zk-e2e-ca",
            "-days",
            "2",
            "-addext",
            "basicConstraints=critical,CA:TRUE",
            "-addext",
            "keyUsage=critical,keyCertSign",
        ])?;
        fs::write(
            ca.0.path().join("ext"),
            format!(
                "subjectAltName=DNS:{server}\nextendedKeyUsage=serverAuth\nkeyUsage=digitalSignature,keyEncipherment\n"
            ),
        )?;
        input(
            &[
                "exec",
                "-i",
                CLIENT,
                "--",
                "sh",
                "-c",
                "cat >/tmp/e2e-ca.crt",
            ],
            &ca.read("ca.crt")?,
        )?;
        Ok(ca)
    }
    fn read(&self, file: &str) -> Result<String> {
        Ok(fs::read_to_string(self.0.path().join(file))?)
    }
    pub fn install(&self, name: &str) -> Result<()> {
        secret(
            name,
            "kubernetes.io/tls",
            json!({"ca.crt":self.read("ca.crt")?,"tls.crt":self.read("tls.crt")?,"tls.key":self.read("tls.key")?}),
        )
    }
    pub fn issue(&self, server: &str, name: &str, serial: &str) -> Result<String> {
        self.openssl(&[
            "req",
            "-new",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            "tls.key",
            "-out",
            "tls.csr",
            "-subj",
            &format!("/CN={server}"),
        ])?;
        self.openssl(&[
            "x509",
            "-req",
            "-in",
            "tls.csr",
            "-CA",
            "ca.crt",
            "-CAkey",
            "ca.key",
            "-set_serial",
            serial,
            "-days",
            "1",
            "-extfile",
            "ext",
            "-out",
            "tls.crt",
        ])?;
        self.install(name)?;
        let fingerprint = self.openssl(&[
            "x509",
            "-in",
            "tls.crt",
            "-noout",
            "-fingerprint",
            "-sha256",
        ])?;
        Ok(fingerprint
            .split_once('=')
            .unwrap()
            .1
            .replace(':', "")
            .to_lowercase())
    }
}

pub fn tls(name: &str, cr: Value) -> Result<()> {
    let server = format!("{name}-client{DNS}");
    let addr = format!("{server}:2282");
    let secret = text(&cr["spec"]["clientTLS"]["secretName"])?;
    let issuer = Issuer::new(&server)?;
    let old_cert = issuer.issue(&server, secret, "2")?;
    create(&cr, 3)?;
    let data = discovery(name)?;
    ensure!(data["ZOOKEEPER_TLS"] == "true" && data["ZOOKEEPER"] == addr);
    let opts = ["-ca", "/tmp/e2e-ca.crt", "-name", server.as_str()];
    let secure = |mode: &str| probe(&addr, mode, &opts);
    eventually(60, || secure("session"))?;
    secure("init")?;
    probe(
        &addr,
        "reject",
        &["-ca", "/tmp/e2e-ca.crt", "-name", "wrong.example.test"],
    )?;
    probe(&addr, "reject", &[])?;
    let pod = get("pod", &format!("{name}-0"))?;
    let ip = text(&pod["status"]["podIP"])?;
    probe(&format!("{ip}:2181"), "reject", &[])?;
    ensure!(secure("peer")? == old_cert);
    patch(
        name,
        json!({"spec":{"services":{"client":{"type":"LoadBalancer"}}}}),
    )?;
    eventually(60, || {
        ensure!(get("svc", &format!("{name}-client"))?["spec"]["type"] == "LoadBalancer");
        Ok(())
    })?;
    external(name, 2282)?;
    expand_shrink(name)?;
    eventually(60, || {
        ensure!(secure("check")? == "0");
        Ok(())
    })?;
    let renewed = format!("{secret}-renewed");
    let new_cert = issuer.issue(&server, &renewed, "3")?;
    let old = pods(name)?;
    let child = writer(&addr, &opts)?;
    eventually(60, || {
        ensure!(secure("check")?.parse::<u64>()? > 0);
        Ok(())
    })?;
    patch(name, json!({"spec":{"clientTLS":{"secretName":renewed}}}))?;
    roll(name, &old)?;
    for pod in list("pod", name)? {
        ensure!(
            array(&pod["spec"]["volumes"])?
                .iter()
                .any(|v| v["name"] == "client-tls-secret" && v["secret"]["secretName"] == renewed)
        );
        let ip = text(&pod["status"]["podIP"])?;
        ensure!(probe(&format!("{ip}:2282"), "peer", &opts)? == new_cert);
    }
    let expected = stop(child)?;
    ensure!(secure("check")? == expected);
    k(&["delete", "secret", &renewed])?;
    eventually(45, || {
        let cr = get("zk", name)?;
        let op = &cr["status"]["operation"];
        ensure!(op["phase"] == "Failed" && text(&op["message"])?.contains("client TLS Secret"));
        Ok(())
    })?;
    issuer.install(&renewed)?;
    eventually(240, || {
        let cr = get("zk", name)?;
        ensure!(cr["status"]["operation"]["phase"] == "Completed");
        condition(&cr, "Available", true)?;
        Ok(())
    })?;
    delete(name)?;
    k(&["delete", "secret", secret, &renewed])?;
    Ok(())
}
