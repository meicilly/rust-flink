use super::{CliClient, ResultMode};
use crate::{invalid, Configuration, Executor, Result, RESULT_MODE};
use std::{
    fs::File,
    io::{BufRead, BufReader, Write},
    path::{Path, PathBuf},
};

pub const HELP: &str = "\
Usage: flink-sql-client [embedded | gateway --endpoint <http://host:port>] [options]

  embedded                   Start a local SQL Gateway on a free port (default)
  gateway                    Connect to a running SQL Gateway
      --endpoint <url>       Select remote mode, with or without 'gateway'
  -i, --init <init-file>     Run initialization SQL in the same session
  -f, --file <sql-file>      Run a SQL script and exit
  -e, --execute <sql>        Run one or more SQL statements and exit
  -D <key=value>             Set a session property (repeatable)
  -h, --help                 Show this help
  -V, --version              Print the client version

Without -f or -e the client reads interactive SQL terminated by ';'.
Example: flink-sql-client -D sql-client.execution.result-mode=tableau -e 'SELECT 1;'";

#[derive(Debug, Default, PartialEq, Eq)]
pub enum Mode {
    #[default]
    Embedded,
    Gateway(String),
}

#[derive(Debug, Default)]
pub struct CliOptions {
    pub mode: Mode,
    pub file: Option<PathBuf>,
    pub execute: Option<String>,
    pub init: Option<PathBuf>,
    pub properties: Configuration,
    pub help: bool,
    pub version: bool,
}

impl CliOptions {
    /// Parse arguments after the program name.
    pub fn parse(args: impl IntoIterator<Item = impl Into<String>>) -> Result<Self> {
        let mut options = Self::default();
        let mut args = args.into_iter().map(Into::into).peekable();
        let mode = match args.peek().map(String::as_str) {
            Some("embedded" | "gateway") => args.next(),
            _ => None,
        };
        let mut endpoint = None;
        while let Some(arg) = args.next() {
            let mut value = || {
                args.next()
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| invalid(format!("Missing value for {arg}")))
            };
            match arg.as_str() {
                "-h" | "--help" => options.help = true,
                "-V" | "--version" => options.version = true,
                "-i" | "--init" if options.init.is_none() => options.init = Some(value()?.into()),
                "-f" | "--file" if options.file.is_none() => options.file = Some(value()?.into()),
                "-e" | "--execute" if options.execute.is_none() => options.execute = Some(value()?),
                "--endpoint" if endpoint.is_none() => endpoint = Some(value()?),
                "-D" => options.property(&value()?)?,
                _ if arg.starts_with("-D") => options.property(&arg[2..])?,
                _ if endpoint.is_none() && arg.starts_with("--endpoint=") => {
                    endpoint = Some(arg[11..].into())
                }
                _ => return Err(invalid(format!("Unknown or repeated option '{arg}'"))),
            }
        }
        if options.help || options.version {
            return Ok(options);
        }
        options.mode = match (mode.as_deref(), endpoint) {
            (Some("embedded"), Some(_)) => return Err(invalid("embedded cannot use --endpoint")),
            (Some("gateway"), None) => {
                return Err(invalid("gateway requires --endpoint <http://host:port>"))
            }
            (_, Some(url)) => Mode::Gateway(url),
            _ => Mode::Embedded,
        };
        if options.file.is_some() && options.execute.is_some() {
            return Err(invalid("Use only one of --file and --execute"));
        }
        if let Some(mode) = options.properties.get(RESULT_MODE) {
            mode.parse::<ResultMode>()?;
        }
        Ok(options)
    }

    fn property(&mut self, property: &str) -> Result<()> {
        let (key, value) = property
            .split_once('=')
            .filter(|(k, _)| !k.is_empty() && !k.contains(char::is_whitespace))
            .ok_or_else(|| invalid("Expected -D key=value"))?;
        self.properties.insert(key.into(), value.into());
        Ok(())
    }

    pub async fn run(self, input: impl BufRead, mut out: impl Write) -> Result<()> {
        if self.help {
            writeln!(out, "{HELP}")?;
            return Ok(());
        }
        if self.version {
            writeln!(out, "flink-sql-client {}", env!("CARGO_PKG_VERSION"))?;
            return Ok(());
        }
        let executor = match self.mode {
            Mode::Embedded => Executor::embedded(self.properties).await?,
            Mode::Gateway(url) => Executor::connect(&url, self.properties).await?,
        };
        let mut client = CliClient::new(executor)?;
        let result = async {
            if let Some(init) = self.init {
                client.run_script(open(&init)?, &mut out).await?;
            }
            if client.is_quit() {
                return Ok(());
            }
            if let Some(file) = self.file {
                client.run_script(open(&file)?, &mut out).await
            } else if let Some(sql) = self.execute {
                client.execute_script(&sql, &mut out).await
            } else {
                client.run_repl(input, &mut out).await
            }
        }
        .await;
        let closed = client.close().await;
        result.and(closed)
    }
}

fn open(path: &Path) -> Result<BufReader<File>> {
    let file = File::open(path)
        .map_err(|e| std::io::Error::new(e.kind(), format!("{}: {e}", path.display())))?;
    Ok(BufReader::new(file))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn different_modes_and_invalid_arguments() {
        let options = CliOptions::parse([
            "--endpoint=http://x:1234",
            "-Da=1",
            "-D",
            "b=2=3",
            "--execute",
            "SET;",
        ])
        .unwrap();
        assert_eq!(options.mode, Mode::Gateway("http://x:1234".into()));
        assert_eq!(options.properties["b"], "2=3");
        assert!(CliOptions::parse(["gateway", "--help"]).unwrap().help);
        for args in [
            &["gateway"][..],
            &["embedded", "--endpoint", "http://x:1"],
            &["--unknown"],
            &["-D=x"],
            &["-f", "a", "--execute", "QUIT;"],
            &["-i"],
            &["--execute", "a", "-e", "b"],
            &["-Dsql-client.execution.result-mode=csv"],
        ] {
            assert!(CliOptions::parse(args.iter().copied()).is_err(), "{args:?}");
        }
    }
}
