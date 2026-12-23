#![allow(clippy::disallowed_methods)] // integration tests drive real processes and real time; the phase 7 seam covers server/src
use clap::{Parser, error::ErrorKind};
use nabedra_database_server::{
    cli::{Cli, Command},
    config::{Config, ServeOptions},
};

#[test]
fn partition_size_spellings_allow_default_and_explicit_workers() {
    for flag in ["--partition-size", "--partition_size"] {
        for (input, expected_bytes) in [
            ("1 B", 1),
            ("64MiB", 67_108_864),
            ("67108864B", 67_108_864),
            ("64kb", 64_000),
            ("64 kb", 64_000),
            ("64 Kb", 64_000),
            ("64 KB", 64_000),
            ("64kib", 65_536),
            ("1 MiB", 1_048_576),
            ("2 mB", 2_000_000),
            (" \t61 mIb\n", 63_963_136),
            ("64 MB", 64_000_000),
            ("64000000b", 64_000_000),
            ("65 MiB", 65 * 1024 * 1024),
        ] {
            for (worker_args, expected_workers) in [(&[][..], 4), (&["--workers", "7"][..], 7)] {
                let mut args = vec!["nabedra-db", "serve", flag, input];
                args.extend_from_slice(worker_args);
                let Command::Serve(options) = Cli::try_parse_from(args).unwrap().command else {
                    panic!("expected serve");
                };
                assert_eq!(
                    options.partition_size.bytes(),
                    expected_bytes,
                    "{flag} {input}"
                );
                assert_eq!(options.workers, expected_workers);
            }
        }
    }
}

#[test]
fn partition_size_cli_rejects_invalid_values_and_shows_alias() {
    for flag in ["--partition-size", "--partition_size"] {
        for value in [
            "",
            "64",
            "0 B",
            "-1 KB",
            "+1 KB",
            "1.0 MB",
            "0.5 MiB",
            "1e3 B",
            "161 MiB",
            "167772161B",
            "167772161 B",
            "18446744073709551616 B",
            "18446744073709551615 MiB",
            "1 GB",
            "KB",
            "1 K B",
            "1_000 B",
            "1 B garbage",
            "garbage 1 B",
            "1 MB 2 B",
            "1\0B",
        ] {
            let error = Cli::try_parse_from(["nabedra-db", "serve", &format!("{flag}={value}")])
                .unwrap_err();
            assert_eq!(error.kind(), ErrorKind::ValueValidation, "{flag} {value}");
            assert!(
                error.to_string().contains("167772160 B (160 MiB)"),
                "{flag} {value}: {error}"
            );
        }
        let Command::Serve(options) = Cli::try_parse_from(["nabedra-db", "serve", flag, "160 MiB"])
            .unwrap()
            .command
        else {
            panic!("expected serve")
        };
        assert_eq!(options.partition_size.bytes(), 167_772_160);
    }
    let help = Cli::try_parse_from(["nabedra-db", "serve", "--help"])
        .unwrap_err()
        .to_string();
    assert!(help.contains("--partition-size"));
    assert!(help.contains("--partition_size"));
    assert!(help.contains("at most 160 MiB"));
}

#[test]
fn documented_commands_parse_into_existing_options() {
    for args in [
        vec!["nabedra-db", "serve"],
        vec![
            "nabedra-db",
            "serve",
            "--host",
            "127.0.0.1",
            "--port",
            "8000",
            "--workers",
            "4",
            "--queue-size",
            "64",
        ],
    ] {
        let Command::Serve(options) = Cli::try_parse_from(args).unwrap().command else {
            panic!("expected serve")
        };
        let defaults = ServeOptions::default();
        assert_eq!(options.host, defaults.host);
        assert_eq!(options.port, defaults.port);
        assert_eq!(options.workers, defaults.workers);
        assert_eq!(options.queue_size, defaults.queue_size);
        assert_eq!(options.partition_size, defaults.partition_size);
        assert_eq!(options.tls_cert, defaults.tls_cert);
        assert_eq!(options.tls_key, defaults.tls_key);
    }
    let Command::Serve(options) = Cli::try_parse_from([
        "nabedra-db",
        "serve",
        "--host",
        "0.0.0.0",
        "--port",
        "8443",
        "--workers",
        "4",
        "--queue-size",
        "64",
        "--tls-cert",
        "cert.pem",
        "--tls-key",
        "key.pem",
    ])
    .unwrap()
    .command
    else {
        panic!("expected serve")
    };
    assert_eq!(options.host, "0.0.0.0".parse::<std::net::IpAddr>().unwrap());
    assert_eq!(
        (options.port, options.workers, options.queue_size),
        (8443, 4, 64)
    );
    assert_eq!(
        options.tls_cert.as_deref(),
        Some(std::path::Path::new("cert.pem"))
    );
    assert_eq!(
        options.tls_key.as_deref(),
        Some(std::path::Path::new("key.pem"))
    );

    // Parsing performs no TLS I/O and leaves validation to Config.
    let Command::Serve(options) = Cli::try_parse_from([
        "nabedra-db",
        "serve",
        "--queue-size",
        "0",
        "--workers",
        "0",
        "--tls-cert",
        "missing-cert.pem",
    ])
    .unwrap()
    .command
    else {
        panic!("expected serve")
    };
    assert_eq!(options.queue_size, 0);
    assert!(options.tls_key.is_none());
    let error =
        Config::from_lookup(options, |_| panic!("workers checked before environment")).unwrap_err();
    assert_eq!(error.to_string(), "workers must be at least 1");
}

#[test]
fn command_shape_typed_inputs_and_clap_controls() {
    assert!(Cli::try_parse_from(["nabedra-db"]).is_err());
    assert!(Cli::try_parse_from(["nabedra-db", "status"]).is_err());
    assert!(Cli::try_parse_from(["nabedra-db", "--host", "127.0.0.1"]).is_err());
    for (flag, value) in [
        ("--host", "localhost"),
        ("--port", "65536"),
        ("--workers", "-1"),
        ("--queue-size", "-1"),
        ("--queue-size", "18446744073709551616"),
        ("--token", "value"),
        ("--aws-region", "value"),
    ] {
        assert!(
            Cli::try_parse_from(["nabedra-db", "serve", &format!("{flag}={value}")]).is_err(),
            "{flag} {value}"
        );
    }
    for (args, kind) in [
        (vec!["nabedra-db", "--help"], ErrorKind::DisplayHelp),
        (
            vec!["nabedra-db", "serve", "--help"],
            ErrorKind::DisplayHelp,
        ),
        (vec!["nabedra-db", "--version"], ErrorKind::DisplayVersion),
    ] {
        assert_eq!(Cli::try_parse_from(args).unwrap_err().kind(), kind);
    }
}

#[cfg(feature = "s3")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s3_uses_aws_endpoint_settings_with_path_style() {
    use nabedra_database_server::storage::{Namespace, ObjectStore, S3Store, WriteCondition};
    use std::{process::Command, time::Duration};

    // AWS environment and profile settings are varied only in isolated children.
    if std::env::var_os("NABEDRA_TEST_S3_ENDPOINT_CHILD").is_some() {
        let namespace = Namespace::new("fixture").unwrap();
        let store = S3Store::connect_region("fixture-bucket", namespace, Some("us-east-1"))
            .await
            .unwrap();
        let etag = tokio::time::timeout(
            Duration::from_secs(3),
            store.put(
                "fixture/catalog.json",
                b"fixture".to_vec(),
                WriteCondition::Create,
            ),
        )
        .await
        .expect("S3 endpoint did not answer")
        .expect("S3 conditional PUT did not reach the configured bucket");
        assert_eq!(etag, "\"fixture-etag\"");
        return;
    }

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://localhost:{}", listener.local_addr().unwrap().port());
    let app = axum::Router::new().route(
        "/fixture-bucket/fixture/catalog.json",
        axum::routing::put(
            |headers: axum::http::HeaderMap, body: axum::body::Bytes| async move {
                assert_eq!(headers.get("if-none-match").unwrap(), "*");
                assert_eq!(body.as_ref(), b"fixture");
                ([(axum::http::header::ETAG, "\"fixture-etag\"")], "")
            },
        ),
    );
    let fixture = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let profile = std::env::temp_dir().join(format!("nabedra-s3-{}.ini", uuid::Uuid::new_v4()));
    std::fs::write(
        &profile,
        format!("[profile fixture]\nendpoint_url = {endpoint}\n"),
    )
    .unwrap();
    for (name, overrides) in [
        ("global", vec![("AWS_ENDPOINT_URL", endpoint.as_str())]),
        (
            "service",
            vec![
                ("AWS_ENDPOINT_URL", "http://localhost:1"),
                ("AWS_ENDPOINT_URL_S3", endpoint.as_str()),
            ],
        ),
        ("profile", vec![]),
    ] {
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "s3_uses_aws_endpoint_settings_with_path_style",
                "--nocapture",
            ])
            .env_clear()
            .env("NABEDRA_TEST_S3_ENDPOINT_CHILD", "true")
            .env("NABEDRA_S3_FORCE_PATH_STYLE", "true")
            .env("AWS_ACCESS_KEY_ID", "fixture-key")
            .env("AWS_SECRET_ACCESS_KEY", "fixture-secret")
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .env(
                "AWS_CONFIG_FILE",
                if name == "profile" {
                    profile.as_path()
                } else {
                    std::path::Path::new("/dev/null")
                },
            )
            .env("AWS_SHARED_CREDENTIALS_FILE", "/dev/null")
            .env("AWS_PROFILE", "fixture")
            .env("HTTPS_PROXY", "http://127.0.0.1:1")
            .env("NO_PROXY", "localhost")
            .envs(overrides)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{name}: {} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
    std::fs::remove_file(profile).unwrap();
    fixture.abort();
}
