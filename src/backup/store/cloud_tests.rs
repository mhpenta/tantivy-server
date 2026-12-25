//! Isolate PATH and the CLI profiles from the rest of the test process.
use super::*;
use std::os::unix::fs::PermissionsExt;
use std::process::Command;

#[test]
fn cloud_metadata_range_reads_and_path_style() -> Result<()> {
    if let Some(dir) = std::env::var_os("TANTIVY_TEST_CLOUD_DIR") {
        return exercise_stores(Path::new(&dir));
    }
    let dir = tempfile::tempdir()?;
    let config = dir.path().join("original");
    fs::write(&config, "[profile backup]\nregion = eu-west-1\n")?;
    fs::create_dir(dir.path().join(".aws"))?;
    let default_config = dir.path().join(".aws/config");
    fs::write(&default_config, "[default]\nregion = us-west-2\n")?;
    let stub = r#"#!/bin/sh
set -eu
if [ "${0##*/}" = aws ]; then
    test "${AWS_PROFILE-}" = "$EXPECTED_PROFILE"
    test -n "$EXPECTED_PROFILE" || test -z "${AWS_PROFILE+x}"
    test -z "${AWS_DEFAULT_PROFILE+x}"
fi
case "$1 $2" in
    "configure set")
        test "$3 $4" = 's3.addressing_style path'
        if [ -n "$EXPECTED_PROFILE" ]; then
            test "$5 $6" = "--profile $EXPECTED_PROFILE"
        else
            test "$#" = 4
        fi
        test "$AWS_CONFIG_FILE" != "$HOME/original"
        test "$AWS_CONFIG_FILE" != "$HOME/.aws/config"
        grep -q "region = $EXPECTED_REGION" "$AWS_CONFIG_FILE"
        echo 's3 =' >> "$AWS_CONFIG_FILE"
        echo '    addressing_style = path' >> "$AWS_CONFIG_FILE"
        printf %s "$AWS_CONFIG_FILE" > "$HOME/used-config"
        ;;
    "s3api head-object")
        grep -q 'addressing_style = path' "$AWS_CONFIG_FILE"
        if [ "$6" = missing ]; then echo '(404) Not Found' >&2; exit 1; fi
        ;;
    "s3api get-object")
        grep -q 'addressing_style = path' "$AWS_CONFIG_FILE"
        test "$7 $8" = '--range bytes=0-4'
        test "$6" = exact && printf data > "$9" || printf excess > "$9"
        ;;
    "storage objects")
        test "$3" = describe
        if [ "$4" = gs://fixture/missing ]; then echo 'gs://fixture/missing not found: 404.' >&2; exit 1; fi
        test "$4" = gs://fixture/large && printf 6 || printf 4
        ;;
    "storage cat")
        test "$3" = '--range=0-3'
        test "$4" = gs://fixture/exact
        printf data
        ;;
    *) exit 3 ;;
esac
"#;
    for program in ["aws", "gcloud"] {
        let path = dir.path().join(program);
        fs::write(&path, stub)?;
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    }
    for (profile, fallback, expected, use_default_config) in [
        ("backup", "other", "backup", false),
        ("backup", "", "backup", false),
        ("", "backup", "backup", false),
        ("", "", "", true),
    ] {
        let output = Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "backup::store::cloud_tests::cloud_metadata_range_reads_and_path_style",
            ])
            .env_clear()
            .env("TANTIVY_TEST_CLOUD_DIR", dir.path())
            .env("HOME", dir.path())
            .env("PATH", format!("{}:/usr/bin:/bin", dir.path().display()))
            .env(
                "AWS_CONFIG_FILE",
                if use_default_config {
                    Path::new("")
                } else {
                    &config
                },
            )
            .env("AWS_PROFILE", profile)
            .env("AWS_DEFAULT_PROFILE", fallback)
            .env("EXPECTED_PROFILE", expected)
            .env(
                "EXPECTED_REGION",
                if use_default_config {
                    "us-west-2"
                } else {
                    "eu-west-1"
                },
            )
            .env("TMPDIR", dir.path())
            .output()?;
        assert!(
            output.status.success(),
            "{profile:?} / {fallback:?}: {output:?}"
        );
        let copy = fs::read_to_string(dir.path().join("used-config"))?;
        assert!(!Path::new(&copy).exists());
    }
    assert_eq!(
        fs::read_to_string(config)?,
        "[profile backup]\nregion = eu-west-1\n"
    );
    assert_eq!(
        fs::read_to_string(default_config)?,
        "[default]\nregion = us-west-2\n"
    );
    Ok(())
}

fn exercise_stores(dir: &Path) -> Result<()> {
    for scheme in ["s3", "gs"] {
        let cfg = BackupConfig {
            store: format!("{scheme}://fixture"),
            force_path_style: scheme == "s3",
            ..Default::default()
        };
        let (store, _) = BackupStore::open(&cfg)?.unwrap();
        assert!(store.exists("exact")?);
        assert!(!store.exists("missing")?);
        assert_eq!(store.read_bytes("exact", 4)?, b"data");
        let error = store.read_bytes("large", 4).unwrap_err();
        assert!(
            error.to_string().contains("exceeds maximum size"),
            "{error}"
        );
    }
    assert!(dir.join("used-config").is_file());
    Ok(())
}
