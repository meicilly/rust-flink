use flink_end_to_end_tests::{
    fixtures::{read_settings, with_workspace},
    TestResult,
};
use flink_quickstart::{QuickstartConfig, QuickstartGenerator, QuickstartTemplate};
use rh_common_error::ErrorCode;
use std::{fs, path::Path};

fn check_project(
    template: QuickstartTemplate,
    dependencies: &[&str],
    calls: &[&str],
) -> TestResult {
    with_workspace(|workspace| {
        let checkout = Path::new(env!("CARGO_MANIFEST_DIR"))
            .ancestors()
            .nth(2)
            .unwrap();
        for local in [false, true] {
            let root = workspace
                .path()
                .join(if local { "local" } else { "registry" });
            let mut config =
                QuickstartConfig::new("fruit_sales", template).with_version("1.2.3-rc.1");
            if local {
                config = config.with_rust_flink_workspace(checkout);
            }
            let preview = QuickstartGenerator::render_files(&config)?;
            assert!(!root.try_exists()?);
            let project = QuickstartGenerator::generate(&config, &root)?;
            assert_eq!(project.root_dir, root);
            assert_eq!(project.template, template);
            assert_eq!(project.files.len(), 4);
            for file in ["Cargo.toml", "src/main.rs", "conf/config.yaml", "README.md"] {
                assert!(project.files.iter().any(|path| path == Path::new(file)));
                assert_eq!(fs::read_to_string(root.join(file))?, preview[file]);
            }
            assert_eq!(fs::read_dir(&root)?.count(), 4);
            for dir in ["src", "conf"] {
                assert_eq!(fs::read_dir(root.join(dir))?.count(), 1);
            }
            let manifest: toml::Table =
                toml::from_str(&fs::read_to_string(project.manifest_path())?)?;
            let package = &manifest["package"];
            assert_eq!(package["name"].as_str(), Some("fruit_sales"));
            assert_eq!(package["version"].as_str(), Some("1.2.3-rc.1"));
            assert_eq!(package["edition"].as_str(), Some("2021"));
            assert_eq!(
                package["description"].as_str(),
                Some(template.description())
            );
            assert!(manifest["workspace"].as_table().unwrap().is_empty());
            let deps = manifest["dependencies"].as_table().unwrap();
            assert_eq!(deps.len(), dependencies.len());
            let main = fs::read_to_string(project.main_rs_path())?;
            for &name in dependencies {
                if local {
                    let path = Path::new(deps[name]["path"].as_str().unwrap());
                    assert_eq!(path, checkout.join("crates").join(name));
                    let dep: toml::Table =
                        toml::from_str(&fs::read_to_string(path.join("Cargo.toml"))?)?;
                    assert_eq!(dep["package"]["name"].as_str(), Some(name));
                } else {
                    assert_eq!(deps[name].as_str(), Some(env!("CARGO_PKG_VERSION")));
                }
                assert!(main.contains(&format!("use {}::", name.replace('-', "_"))));
            }
            assert!(main.contains("fn main() -> Result<()>"));
            for call in calls {
                assert!(main.contains(call), "{template} is missing {call}");
            }
            let settings = read_settings(project.config_yaml_path())?;
            assert_eq!(settings["pipeline.name"], config.package_name);
            assert_eq!(settings["parallelism.default"], "1");
            assert_eq!(settings["rest.port"], "8081");
            let readme = fs::read_to_string(project.readme_path())?;
            assert!(readme.contains(template.as_str()) && readme.contains("cargo run"));
        }
        Ok(())
    })
}

#[test]
fn datastream_v2_generates_a_keyed_reduction_project() -> TestResult {
    check_project(
        QuickstartTemplate::DataStreamV2,
        &["flink-datastream", "rh-common-error"],
        &[
            "ExecutionEnvironment::new()",
            ".from_collection(",
            ".key_by(",
            ".reduce(",
            ".collect()?",
        ],
    )
}

#[test]
fn table_sql_generates_a_filtered_projection_project() -> TestResult {
    check_project(
        QuickstartTemplate::TableSql,
        &["flink-table-api", "flink-table-common", "rh-common-error"],
        &[
            "TableEnvironment::new()",
            "Schema::new(",
            ".from_values(",
            ".filter(",
            ".select(",
            ".execute()",
        ],
    )
}

#[test]
fn invalid_or_repeated_generation_never_silently_replaces_a_project() -> TestResult {
    with_workspace(|workspace| {
        let root = workspace.path().join("project");
        let invalid = QuickstartConfig::new("../outside", QuickstartTemplate::TableSql);
        assert_eq!(
            QuickstartGenerator::generate(&invalid, &root)
                .unwrap_err()
                .code(),
            ErrorCode::Config
        );
        assert!(!root.try_exists()?);
        let original = QuickstartConfig::new("sales", QuickstartTemplate::TableSql);
        let project = QuickstartGenerator::generate(&original, &root)?;
        let before = fs::read_to_string(project.main_rs_path())?;
        workspace.write_file("project/src/custom.rs", "pub const UNITS: u32 = 1;")?;
        let replacement = QuickstartConfig::new("sales", QuickstartTemplate::DataStreamV2);
        assert_eq!(
            QuickstartGenerator::generate(&replacement, &root)
                .unwrap_err()
                .code(),
            ErrorCode::Config
        );
        assert_eq!(fs::read_to_string(project.main_rs_path())?, before);
        QuickstartGenerator::generate(&replacement.with_overwrite(true), &root)?;
        assert!(fs::read_to_string(project.main_rs_path())?.contains("ExecutionEnvironment::new()"));
        assert_eq!(
            fs::read_to_string(root.join("src/custom.rs"))?,
            "pub const UNITS: u32 = 1;"
        );
        Ok(())
    })
}
