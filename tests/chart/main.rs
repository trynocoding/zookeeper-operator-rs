use serde_json::{Value, json};
use std::{
    fs,
    path::Path,
    process::{Command, Output},
};

const CHART: &str = "../charts/zookeeper-operator-rs";

#[test]
fn generated_chart_files() {
    let compare = |src: &Path, dest: &Path| {
        assert!(
            fs::read(src).unwrap() == fs::read(dest).unwrap(),
            "{dest:?} differs from {src:?}; run make chart-sync"
        );
    };
    let chart = Path::new(CHART);
    compare(
        Path::new("../config/webhook/manifests.yaml"),
        &chart.join("generated/webhook.yaml"),
    );
    compare(
        Path::new("../config/rbac/role.yaml"),
        &chart.join("generated/manager-role.yaml"),
    );
    let source = Path::new("../config/crd/bases");
    let crds = chart.join("crds");
    let mut count = 0;
    for file in fs::read_dir(source).unwrap() {
        let file = file.unwrap();
        if file.path().extension().is_some_and(|e| e == "yaml") && file.path().is_file() {
            compare(&file.path(), &crds.join(file.file_name()));
            count += 1;
        }
    }
    assert_eq!(
        fs::read_dir(crds).unwrap().count(),
        count,
        "unexpected CRD files"
    );
}

fn template(args: &[&str]) -> Output {
    Command::new("helm")
        .args([
            "template",
            "customer-release",
            CHART,
            "--namespace",
            "customer-system",
            "--kube-version",
            "1.35.0",
        ])
        .args(args)
        .output()
        .unwrap()
}
fn render(args: &[&str]) -> String {
    let out = template(args);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

#[test]
#[ignore = "requires Helm; run make test-helm"]
fn image_pull_secrets_reach_every_pod_template() {
    let output = render(&["--set", "imagePullSecrets[0].name=customer-registry"]);
    let mut pods = 0;
    for obj in serde_saphyr::from_multiple::<Value>(&output).unwrap() {
        let spec = match obj["kind"].as_str() {
            Some("Job" | "Deployment") => &obj["spec"],
            Some("CronJob") => &obj["spec"]["jobTemplate"]["spec"],
            _ => continue,
        };
        assert_eq!(
            spec["template"]["spec"]["imagePullSecrets"],
            json!([{"name":"customer-registry"}])
        );
        pods += 1;
    }
    assert_eq!(pods, 4);
}

#[test]
#[ignore = "requires Helm; run make test-helm"]
fn certificate_policy() {
    for (output, ca, serving, renew) in [
        (render(&[]), 36500, 3650, 90),
        (
            render(&[
                "--set",
                "webhook.certificates.caValidityDays=3650,webhook.certificates.servingValidityDays=365,webhook.renewal.renewBeforeDays=30",
            ]),
            3650,
            365,
            30,
        ),
    ] {
        for (key, n) in [
            ("ca-validity", ca),
            ("serving-validity", serving),
            ("renew-before", renew),
        ] {
            let flag = format!("--{key}-days={n}\n");
            assert_eq!(output.matches(&flag).count(), 2, "{flag}");
        }
    }
}

#[test]
#[ignore = "requires Helm; run make test-helm"]
fn invalid_webhook_values() {
    for (setting, message) in [
        (
            "webhook.renewal.renewBeforeDays=3650",
            "webhook certificate policy requires",
        ),
        (
            "webhook.certificates.servingValidityDays=36500",
            "webhook certificate policy requires",
        ),
        (
            "webhook.certificates.caValidityDays=100001",
            "caValidityDays",
        ),
        ("webhook.renewal.renewBeforeDays=0", "renewBeforeDays"),
        (
            "webhook.certificates.servingValidityDays=1.5",
            "servingValidityDays",
        ),
        ("webhook.renewal.schedule=123", "schedule"),
        ("webhook.renewal.suspend=123", "suspend"),
    ] {
        let out = template(&["--set", setting]);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success() && stderr.contains(message),
            "{setting}: expected {message}, got {stderr}"
        );
    }
}

#[test]
#[ignore = "requires Helm; run make test-helm"]
fn webhook_matches_generated_rules() {
    let actual: Value =
        serde_saphyr::from_str(&render(&["--show-only", "templates/webhook.yaml"])).unwrap();
    let mut source: Value =
        serde_saphyr::from_str(&fs::read_to_string("../config/webhook/manifests.yaml").unwrap())
            .unwrap();
    let expected = source["webhooks"].as_array_mut().unwrap();
    assert!(!expected.is_empty());
    for (i, hook) in expected.iter_mut().enumerate() {
        let config = &actual["webhooks"][i]["clientConfig"];
        assert!(config["caBundle"].as_str().unwrap_or_default().is_empty());
        let service = &config["service"];
        assert_eq!(service["namespace"], "customer-system");
        assert!(
            service["name"]
                .as_str()
                .unwrap()
                .starts_with("zk-customer-release-")
        );
        for key in ["name", "namespace"] {
            hook["clientConfig"]["service"][key] = service[key].clone();
        }
    }
    assert_eq!(actual["webhooks"], source["webhooks"]);
}
