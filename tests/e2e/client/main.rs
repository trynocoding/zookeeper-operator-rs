//! Runs in a separate Pod. Check ZooKeeper directly, never via operator status.
use anyhow::{Context, Result, bail, ensure};
use rustls::{ClientConfig, ClientConnection, RootCertStore, pki_types::ServerName};
use sha2::{Digest, Sha256};
use std::{
    env, fs,
    io::ErrorKind,
    net::{TcpStream, ToSocketAddrs},
    path::Path,
    time::{Duration, Instant},
};
use tokio::time::{sleep, timeout};
use zookeeper_client::{Acls, Client, CreateMode, TlsOptions};

const DATA: &str = "/e2e-client-data";
const SECOND: Duration = Duration::from_secs(1);

fn dial(endpoint: &str) -> std::io::Result<TcpStream> {
    let addr = endpoint
        .to_socket_addrs()?
        .next()
        .ok_or(ErrorKind::AddrNotAvailable)?;
    TcpStream::connect_timeout(&addr, 2 * SECOND)
}

fn peer(endpoint: &str, name: ServerName<'static>, ca: &str) -> Result<()> {
    let mut roots = RootCertStore::empty();
    for cert in rustls_pemfile::certs(&mut ca.as_bytes()) {
        roots.add(cert?)?;
    }
    let config = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let mut tls = ClientConnection::new(config.into(), name)?;
    let mut socket = dial(endpoint)?;
    socket.set_read_timeout(Some(5 * SECOND))?;
    socket.set_write_timeout(Some(5 * SECOND))?;
    tls.complete_io(&mut socket)?;
    let leaf = tls
        .peer_certificates()
        .and_then(|c| c.first())
        .context("missing leaf")?;
    println!("{}", hex::encode(Sha256::digest(leaf)));
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut args = env::args().skip(1);
    let mut mode = String::from("check");
    let mut endpoint = String::new();
    let mut ca = None;
    let mut name = String::new();
    while let Some(key) = args.next() {
        let value = args.next().context("expected flag value")?;
        match key.as_str() {
            "-endpoint" => endpoint = value,
            "-mode" => mode = value,
            "-ca" => ca = Some(fs::read_to_string(value)?),
            "-name" => name = value,
            _ => bail!("unknown option {key}"),
        }
    }
    ensure!(!endpoint.is_empty(), "missing endpoint");
    match mode.as_str() {
        "http" => {
            let response = reqwest::Client::new()
                .get(endpoint)
                .timeout(5 * SECOND)
                .send()
                .await?;
            ensure!(response.status() == 200, "HTTP {}", response.status());
            print!("{}", response.text().await?);
            return Ok(());
        }
        "tcp-closed" => {
            ensure!(
                dial(&endpoint).is_err_and(|e| e.kind() == ErrorKind::ConnectionRefused),
                "expected connection refused: {endpoint}"
            );
            return Ok(());
        }
        "peer" => return peer(&endpoint, name.try_into()?, &ca.context("missing CA")?),
        _ => {}
    }
    let connector = Client::connector().with_session_timeout(5 * SECOND);
    let connection = if let Some(ca) = ca {
        let options = TlsOptions::new()
            .with_pem_ca(&ca)?
            .with_server_name(name.try_into()?);
        timeout(
            6 * SECOND,
            connector.with_tls(options).secure_connect(&endpoint),
        )
        .await
    } else {
        timeout(6 * SECOND, connector.connect(&endpoint)).await
    };
    if mode == "reject" {
        ensure!(
            !matches!(connection, Ok(Ok(_))),
            "unexpectedly established a session"
        );
        return Ok(());
    }
    let client = connection.context("session deadline")??;
    match mode.as_str() {
        "session" => {}
        "init" => {
            client
                .create(
                    DATA,
                    b"0",
                    &CreateMode::Persistent.with_acls(Acls::anyone_all()),
                )
                .await?;
        }
        "check" => println!(
            "{}",
            String::from_utf8(client.get_data(DATA).await?.0)?.parse::<u64>()?
        ),
        "config" => print!(
            "{}",
            String::from_utf8(client.get_data("/zookeeper/config").await?.0)?
        ),
        "continuity" | "write" => {
            timeout(240 * SECOND, writer(&client, mode == "continuity")).await??
        }
        _ => bail!("unknown mode {mode}"),
    }
    Ok(())
}

async fn writer(client: &Client, read_back: bool) -> Result<()> {
    let mut last = Instant::now();
    let mut longest = Duration::ZERO;
    let mut writes = 0;
    let mut errors = 0;
    loop {
        let value = (writes + 1).to_string();
        let cycle = async {
            client.set_data(DATA, value.as_bytes(), None).await?;
            if read_back {
                client.get_data(DATA).await.map(|(data, _)| Some(data))
            } else {
                Ok(None)
            }
        };
        let gap = 20 * SECOND;
        let result = timeout(gap.saturating_sub(last.elapsed()), cycle)
            .await
            .context("write gap exceeded 20s")?;
        ensure!(last.elapsed() <= gap, "write gap exceeded 20s");
        match result {
            Ok(actual) => {
                if let Some(actual) = actual {
                    ensure!(
                        actual == value.as_bytes(),
                        "read-after-write mismatch: expected {value}, got {actual:?}"
                    );
                }
                writes += 1;
                longest = longest.max(last.elapsed());
                last = Instant::now();
                if Path::new("/tmp/stop-writer").exists() {
                    eprintln!("cycles={writes}, max gap={longest:?}, transient errors={errors}");
                    println!("{writes}");
                    return Ok(());
                }
            }
            Err(e) => {
                errors += 1;
                eprintln!("transient operation error: {e}");
            }
        }
        sleep(Duration::from_millis(300)).await;
    }
}
