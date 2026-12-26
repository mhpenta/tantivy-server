use super::*;
use std::ffi::OsString;

#[test]
fn environment_overrides_preserve_omitted_settings() {
    let mut cfg = Config::parse_yaml(
        "server: {port: 9300}\nauth: {api_keys: [original], read_only_api_keys: [reader]}",
    )
    .unwrap();
    cfg.apply_env_overrides(|name| match name {
        "TANTIVY_SERVER_AUTH_ENABLED" => Some("true".into()),
        "TANTIVY_SERVER_AUTH_API_KEYS" => Some("one, two".into()),
        _ => None,
    })
    .unwrap();
    cfg.validate().unwrap();
    assert!(cfg.auth.enabled);
    assert_eq!(cfg.auth.api_keys, ["one", "two"]);
    assert_eq!(cfg.auth.read_only_api_keys, ["reader"]);
    assert_eq!(cfg.server.port, 9300);
}

#[cfg(unix)]
#[test]
fn non_unicode_overrides_fail_without_exposing_values_but_paths_keep_their_bytes() {
    use std::os::unix::ffi::OsStringExt;

    let value = OsString::from_vec(b"secret-\xff".to_vec());
    for key in [
        "TANTIVY_SERVER_AUTH_ENABLED",
        "TANTIVY_SERVER_AUTH_API_KEYS",
        "TANTIVY_SERVER_AUTH_READ_ONLY_API_KEYS",
        "TANTIVY_SERVER_PORT",
        "TANTIVY_SERVER_BACKUP_STORE",
    ] {
        let err = Config::default()
            .apply_env_overrides(|name| (name == key).then(|| value.clone()))
            .unwrap_err();
        assert!(matches!(err, AppError::Invalid(ref msg) if msg.contains(key)));
        assert!(!err.to_string().contains("secret"));
    }

    let mut cfg = Config::default();
    cfg.apply_env_overrides(|name| {
        matches!(
            name,
            "TANTIVY_SERVER_DATA_DIR" | "TANTIVY_SERVER_BACKUP_TEMP_DIR"
        )
        .then(|| value.clone())
    })
    .unwrap();
    cfg.validate().unwrap();
    assert_eq!(cfg.data.dir.as_os_str(), value);
    assert_eq!(cfg.backup.temp_dir.as_deref(), Some(Path::new(&value)));
}

#[test]
fn roles_and_request_limits() {
    let cfg = Config::parse_yaml(
            "auth: {enabled: true, admin_api_keys: [a], read_only_api_keys: [b]}\nserver: {requests_per_second: 30, max_concurrent_requests: 4}"
        ).unwrap();
    cfg.validate().unwrap();
    assert_eq!(cfg.auth.api_keys, ["a"]);
    assert_eq!(cfg.auth.read_only_api_keys, ["b"]);
    assert_eq!(cfg.server.requests_per_second, 30);
    assert_eq!(cfg.server.max_concurrent_requests, 4);
    Config::parse_yaml("auth: {enabled: true, read_only_api_keys: [reader]}")
        .unwrap()
        .validate()
        .unwrap();

    for raw in [
        "auth: {enabled: true, api_keys: [secret], read_only_api_keys: [secret]}",
        "auth: {enabled: true, read_only_api_keys: ['  ']}",
        "auth: {enabled: true, read_only_api_keys: [null]}",
        "auth: {api_keys: [a], admin_api_keys: [b]}",
        "server: {requests_per_second: -1}",
        "server: {max_concurrent_requests: -1}",
    ] {
        let err = Config::parse_yaml(raw)
            .and_then(|cfg| cfg.validate())
            .unwrap_err();
        assert!(!err.to_string().contains("secret"));
    }
}

#[test]
fn tls_modes_and_validation() {
    let load = |s: &str| {
        let cfg = Config::parse_yaml(&format!("tls: {{{s}}}"))?;
        cfg.validate()?;
        Ok::<_, AppError>(cfg.tls)
    };
    assert!(matches!(load("mode: off").unwrap(), TlsConfig::Off));
    assert!(matches!(
        load("mode: manual, cert_path: cert.pem, key_path: key.pem").unwrap(),
        TlsConfig::Manual {
            reload_interval_secs: 30,
            ..
        }
    ));
    assert!(matches!(
        load("mode: acme, domain: search.example.com").unwrap(),
        TlsConfig::Acme {
            staging: false,
            email: None,
            ..
        }
    ));
    assert!(matches!(
        load("mode: acme, domain: search.example.com, staging: true, email: ops@example.com")
            .unwrap(),
        TlsConfig::Acme { staging: true, .. }
    ));
    for options in [
        "mode: invalid",
        "cert_path: a",
        "mode: manual",
        "mode: manual, cert_path: a",
        "mode: manual, cert_path: a, key_path: b, reload_interval_secs: 0",
        "mode: manual, cert_path: '', key_path: b",
        "mode: acme",
        "mode: acme, domain: localhost",
        "mode: acme, domain: 127.0.0.1",
        "mode: acme, domain: '*.example.com'",
        "mode: acme, domain: https://example.com",
        "mode: acme, domain: example.com, cache_dir: ''",
        "mode: acme, domain: example.com, email: malformed",
        "mode: acme, domain: example.com, stageing: true",
    ] {
        assert!(load(options).is_err(), "{options}");
    }
}

#[test]
fn tls_environment_can_complete_or_replace_a_mode_without_implicit_fallback() {
    let load = |yaml: &str, vars: &[(&str, &str)]| {
        let mut tls = Config::parse_yaml(yaml)?.tls;
        tls.apply_env(|name| {
            vars.iter()
                .find(|(key, _)| name == *key)
                .map(|(_, v)| v.into())
        })?;
        tls.validate()?;
        Ok::<_, AppError>(tls)
    };
    let manual = "tls: {mode: manual, cert_path: chain.pem}";
    let tls = load(
        manual,
        &[
            ("TANTIVY_SERVER_TLS_MODE", "manual"),
            ("TANTIVY_SERVER_TLS_KEY_PATH", "key.pem"),
            ("TANTIVY_SERVER_TLS_RELOAD_INTERVAL_SECS", "12"),
        ],
    )
    .unwrap();
    assert!(
        matches!(tls, TlsConfig::Manual { cert_path, key_path, reload_interval_secs: 12 }
            if cert_path == Path::new("chain.pem") && key_path == Path::new("key.pem"))
    );
    let tls = load(
        manual,
        &[
            ("TANTIVY_SERVER_TLS_MODE", "acme"),
            ("TANTIVY_SERVER_TLS_DOMAIN", "search.example.org"),
            ("TANTIVY_SERVER_TLS_EMAIL", "ops@example.org"),
            ("TANTIVY_SERVER_TLS_CACHE_DIR", "cache"),
            ("TANTIVY_SERVER_TLS_STAGING", "true"),
        ],
    )
    .unwrap();
    assert!(
        matches!(tls, TlsConfig::Acme { domain, email, cache_dir, staging: true }
            if domain == "search.example.org" && email.as_deref() == Some("ops@example.org")
                && cache_dir == Path::new("cache"))
    );
    let tls = load(
        "",
        &[
            ("TANTIVY_SERVER_TLS_MODE", "manual"),
            ("TANTIVY_SERVER_TLS_CERT_PATH", "chain.pem"),
            ("TANTIVY_SERVER_TLS_KEY_PATH", "key.pem"),
        ],
    )
    .unwrap();
    assert!(matches!(
        tls,
        TlsConfig::Manual {
            reload_interval_secs: 30,
            ..
        }
    ));
    assert!(matches!(
        load(manual, &[("TANTIVY_SERVER_TLS_MODE", "off")]).unwrap(),
        TlsConfig::Off
    ));
    for vars in [
        vec![("TANTIVY_SERVER_TLS_MODE", "unknown")],
        vec![("TANTIVY_SERVER_TLS_CERT_PATH", "chain.pem")],
        vec![("TANTIVY_SERVER_TLS_MODE", "manual")],
        vec![("TANTIVY_SERVER_TLS_MODE", "acme")],
        vec![("TANTIVY_SERVER_TLS_DOMAIN", "example.org")],
        vec![
            ("TANTIVY_SERVER_TLS_MODE", "acme"),
            ("TANTIVY_SERVER_TLS_DOMAIN", "example.org"),
            ("TANTIVY_SERVER_TLS_STAGING", "invalid"),
        ],
    ] {
        assert!(load("", &vars).is_err());
    }
}

#[test]
fn config_debug_omits_credentials() {
    let cfg = Config {
        auth: AuthConfig {
            enabled: true,
            api_keys: vec!["test-key-marker".into()],
            read_only_api_keys: vec!["test-key-marker-read".into()],
        },
        ..Default::default()
    };
    for debug in [format!("{:?}", cfg.auth), format!("{cfg:#?}")] {
        assert!(debug.contains("api_key_count: 1"));
        assert!(!debug.contains("test-key-marker"));
    }
}

#[test]
fn cloud_command_timeout_is_positive_and_defaults_to_five_minutes() {
    let default = BackupConfig::default();
    assert_eq!(default.command_timeout().unwrap(), Duration::from_secs(300));
    let custom = Config::parse_yaml("backup: {command_timeout_secs: 7}").unwrap();
    assert_eq!(
        custom.backup.command_timeout().unwrap(),
        Duration::from_secs(7)
    );
    let invalid = Config::parse_yaml("backup: {command_timeout_secs: 0}").unwrap();
    assert!(invalid.validate().is_err());
}

#[test]
fn log_formats_round_trip_and_reject_unknown_names() {
    assert_eq!(Config::default().logging.format, LogFormat::Json);
    for (name, format) in [("json", LogFormat::Json), ("text", LogFormat::Text)] {
        let raw = format!("logging:\n  format: {name}");
        let config = Config::parse_yaml(&raw).unwrap();
        assert_eq!(config.logging.format, format);
        assert_eq!(serde_json::to_value(format).unwrap(), name);
        assert_eq!(name.parse::<LogFormat>().unwrap(), format);
        assert_eq!(LogFormat::try_from(name.to_string()).unwrap(), format);
    }
    for invalid in ["", "unknown", "JSON", " text "] {
        assert!(invalid.parse::<LogFormat>().is_err());
    }
    assert!(Config::parse_yaml("logging:\n  format: unknown").is_err());
}

#[test]
fn example_config_matches_the_safe_defaults() {
    let example = Config::parse_yaml(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/config.example.yaml"
    )))
    .unwrap();
    let defaults = Config::default();
    assert_eq!(
        serde_json::to_value(&example).unwrap(),
        serde_json::to_value(&defaults).unwrap()
    );
    assert_eq!(defaults.server.host, "127.0.0.1");
    assert!(defaults.cors.allowed_origins.is_empty());

    // The example must not ship a usable key: enabling auth alone has to fail.
    let mut enabled = example;
    enabled.auth.enabled = true;
    assert!(enabled.validate().is_err());
}

#[test]
fn empty_config_files_use_defaults() {
    for raw in ["", "# only a comment\n", "server:\n  port: 9200\n"] {
        let config = Config::parse_yaml(raw).unwrap();
        assert_eq!(
            serde_json::to_value(config).unwrap(),
            serde_json::to_value(Config::default()).unwrap(),
            "{raw:?}"
        );
    }
}

#[test]
fn yaml_errors_report_locations_without_configuration_contents() {
    let file = tempfile::NamedTempFile::new().unwrap();
    for raw in [
        "auth:\n  api_keys: [sensitive-example]\nlogging:\n  format: invalid",
        "logging:\n  format: sensitive-example",
        "sensitive-example: 1\nsensitive-example: 2",
        "auth:\n  api_keys: [sensitive-example",
    ] {
        std::fs::write(file.path(), raw).unwrap();
        let err = Config::load(Some(file.path())).unwrap_err().to_string();
        assert!(err.contains(&file.path().display().to_string()), "{err}");
        assert!(err.contains("line ") && err.contains("column "), "{err}");
        assert!(!err.contains("sensitive-example"), "{err}");
    }
}

#[test]
fn blank_optional_settings_and_explicit_empty_values_are_equivalent() {
    let config = Config::parse_yaml(
        "data:
  required_file:
  expected_indexes:
backup:
  store:
  schedule:
  region: ''
auth:
  api_keys:
cors:
  allowed_origins:",
    )
    .unwrap();
    assert!(config.data.required_file.is_none());
    assert!(config.data.expected_indexes.is_empty());
    assert!(!config.backup.enabled());
    assert!(config.backup.schedule.is_empty());
    assert!(config.backup.region.is_empty());
    assert!(config.auth.api_keys.is_empty());
    assert!(config.cors.allowed_origins.is_empty());
}

#[test]
fn backup_temp_dir_defaults_and_overrides() -> Result<()> {
    for raw in [
        "backup: {}",
        "backup: {temp_dir: ''}",
        "backup: {temp_dir: '  '}",
        "backup: {temp_dir: null}",
    ] {
        assert_eq!(Config::parse_yaml(raw)?.backup.temp_dir, None);
    }
    let mut cfg = Config::parse_yaml("backup: {temp_dir: ' local backups '}")?;
    assert_eq!(
        cfg.backup.temp_dir.as_deref(),
        Some(Path::new("local backups"))
    );
    cfg.apply_env_overrides(|name| (name == "TANTIVY_SERVER_BACKUP_TEMP_DIR").then(OsString::new))?;
    assert!(cfg.backup.temp_dir.is_none());
    Ok(())
}

#[test]
fn data_paths_preserve_explicit_values_and_disable_blank_markers() {
    for raw in [
        "data: {}",
        "data: {required_file: ''}",
        "data: {required_file: null}",
    ] {
        let config = Config::parse_yaml(raw).unwrap();
        assert_eq!(config.data.dir, Path::new("./data/indexes"));
        assert_eq!(config.data.required_file, None);
    }
    let config =
        Config::parse_yaml("data: {dir: 'local indexes', required_file: 'root/ready'}").unwrap();
    assert_eq!(config.data.dir, Path::new("local indexes"));
    assert_eq!(
        config.data.required_file.as_deref(),
        Some(Path::new("root/ready"))
    );
    for dir in ["", "   "] {
        let config = Config::parse_yaml(&format!("data: {{dir: '{dir}'}}")).unwrap();
        assert!(config.validate().is_err());
    }
}

#[test]
fn null_entries_cannot_grant_access() {
    for raw in [
        "auth: {enabled: true, api_keys: [null]}",
        "auth: {api_keys: [test-key, ~]}",
        "cors: {allowed_origins: [null]}",
    ] {
        assert!(Config::parse_yaml(raw).is_err(), "{raw}");
    }
    let config = Config::parse_yaml(
        "auth: {api_keys: ['null', test-key]}\ncors: {allowed_origins: ['null']}",
    )
    .unwrap();
    assert_eq!(config.auth.api_keys, ["null", "test-key"]);
    assert_eq!(config.cors.allowed_origins, ["null"]);
}

#[test]
fn yaml_keeps_explicit_settings_and_ignores_merge_keys() {
    let config = Config::parse_yaml(
        "defaults: &defaults {host: 0.0.0.0, port: 9300}\nserver: {<<: *defaults, port: 9400}",
    )
    .unwrap();
    assert_eq!(config.server.host, "127.0.0.1");
    assert_eq!(config.server.port, 9400);
}

#[test]
fn yaml_rejects_ambiguous_booleans_numbers_and_duplicate_fields() {
    for raw in [
        "auth: {enabled: yes}",
        "auth: {enabled: off}",
        "auth: {enabled: true, enabled: false}",
        "server: {port: 9_200}",
        "server: {port: 09200}",
        "server: {port: 0X1234}",
    ] {
        assert!(Config::parse_yaml(raw).is_err(), "{raw}");
    }
}
