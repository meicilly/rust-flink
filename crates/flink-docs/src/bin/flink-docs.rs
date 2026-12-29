use flink_docs::{check_drift, generate_docs, verify_repo_docs, GenerateOptions, Result};
use std::{env, path::PathBuf, process::ExitCode};

const HELP: &str = "\
Generate or verify Rust-Flink reference documentation.

Usage
  flink-docs --output-dir <path> [--format <markdown|json|all>]
  flink-docs --check --output-dir <path> [--format <markdown|json|all>] [--repo-root <path>]
  flink-docs --verify-repo [--repo-root <path>]

Options
  --format <format>    Select Markdown tables, JSON including metadata, or all (default)
  --output-dir <path>  Directory to write or check
  --repo-root <path>   Repository to verify (default is the current directory)
  --check              Check generated files and repository pages without writing
  --verify-repo        Check repository pages directly without generating files
  -h, --help           Show this help";

#[derive(Default)]
struct Cli {
    options: GenerateOptions,
    output: Option<PathBuf>,
    root: Option<PathBuf>,
    check: bool,
    verify: bool,
}

impl Cli {
    fn parse() -> std::result::Result<Option<Self>, String> {
        let mut cli = Self::default();
        let mut args = env::args().skip(1);
        while let Some(arg) = args.next() {
            let mut value = || {
                args.next()
                    .filter(|v| !v.is_empty() && !v.starts_with("--") && v != "-h")
                    .ok_or_else(|| format!("missing value for {arg}"))
            };
            match arg.as_str() {
                "--format" => {
                    cli.options.format = value()?
                        .parse()
                        .map_err(|e: flink_docs::DocsError| e.message)?
                }
                "--output-dir" => cli.output = Some(value()?.into()),
                "--repo-root" => cli.root = Some(value()?.into()),
                "--check" => cli.check = true,
                "--verify-repo" => cli.verify = true,
                "--help" | "-h" => return Ok(None),
                _ => return Err(format!("unknown argument {arg:?}")),
            }
        }
        if cli.output.is_none() && (cli.check || !cli.verify) {
            return Err("--output-dir is required for generation and --check".into());
        }
        Ok(Some(cli))
    }

    fn run(self) -> Result<ExitCode> {
        if self.verify || self.check {
            let root = self.root.unwrap_or_else(|| PathBuf::from("."));
            let mut report = verify_repo_docs(&root)?;
            if self.check {
                let bundle = generate_docs(&self.options)?;
                report.merge(check_drift(
                    &bundle,
                    self.output.as_deref().expect("checked by parse"),
                )?);
            }
            if !report.is_clean() {
                eprint!("{report}");
                return Ok(ExitCode::FAILURE);
            }
            print!("{report}");
        } else {
            let output = self.output.expect("checked by parse");
            let bundle = generate_docs(&self.options)?;
            bundle.write_to(&output)?;
            println!(
                "Wrote {} files to {}",
                bundle.artifacts.len(),
                output.display()
            );
        }
        Ok(ExitCode::SUCCESS)
    }
}

fn main() -> ExitCode {
    match Cli::parse() {
        Ok(None) => {
            println!("{HELP}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("{error}\n\n{HELP}");
            ExitCode::from(2)
        }
        Ok(Some(cli)) => cli.run().unwrap_or_else(|error| {
            eprintln!("flink-docs failed with {error}");
            ExitCode::FAILURE
        }),
    }
}
