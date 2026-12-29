use super::{
    catalog::{Catalog, Output},
    result_view::{grid, ResultMode},
    sql_parser::{assignment, key, SqlParser},
};
use crate::{invalid, Configuration, Executor, Result, ResultKind, RESULT_MODE};
use rh_common_error::ErrorCode;
use std::io::{BufRead, Write};

const COMMANDS: &str = "\
Available commands
  HELP;                     Show this help
  QUIT; EXIT;               Exit the SQL client
  CLEAR;                    Clear the terminal
  SET;                      List session properties
  SET '<key>' = '<value>';  Change a session property
  RESET [<key>];            Reset one or all properties
  USE CATALOG <catalog>;    Select a catalog
  USE [<catalog>.]<db>;     Select a database
  SHOW CATALOGS; SHOW DATABASES; SHOW TABLES; SHOW CREATE TABLE <table>;
  EXPLAIN [PLAN FOR] <sql>; Show a logical plan
  CREATE TABLE ...; DROP TABLE ...; INSERT INTO ...; SELECT ...;

End each statement with a semicolon. Result modes are table, changelog and tableau.
  SET 'sql-client.execution.result-mode' = 'tableau';";

pub struct CliClient {
    executor: Executor,
    catalog: Catalog,
    mode: ResultMode,
    quit: bool,
}

impl CliClient {
    pub fn new(executor: Executor) -> Result<Self> {
        let mode = result_mode(executor.properties())?;
        Ok(Self {
            executor,
            catalog: Catalog::default(),
            mode,
            quit: false,
        })
    }

    pub fn executor(&self) -> &Executor {
        &self.executor
    }

    pub fn result_mode(&self) -> ResultMode {
        self.mode
    }

    pub fn is_quit(&self) -> bool {
        self.quit
    }

    pub async fn close(self) -> Result<()> {
        self.executor.close_session().await
    }

    /// Read through QUIT or EOF. Failed statements leave the session usable.
    pub async fn run_repl(&mut self, input: impl BufRead, out: impl Write) -> Result<()> {
        self.run(input, out, true).await
    }

    /// Stop at the first failed statement. No interactive prompts are printed.
    pub async fn run_script(&mut self, input: impl BufRead, out: impl Write) -> Result<()> {
        self.run(input, out, false).await
    }

    pub async fn execute_script(&mut self, sql: &str, out: impl Write) -> Result<()> {
        self.run_script(sql.as_bytes(), out).await
    }

    async fn run(
        &mut self,
        mut input: impl BufRead,
        mut out: impl Write,
        interactive: bool,
    ) -> Result<()> {
        let mut parser = SqlParser::default();
        let mut line = String::new();
        if interactive {
            writeln!(
                out,
                "Flink SQL Client\nEnter 'HELP;' for commands or 'QUIT;' to exit."
            )?;
        }
        while !self.quit {
            if interactive {
                write!(
                    out,
                    "{}",
                    if parser.is_pending() {
                        "     ...> "
                    } else {
                        "Flink SQL> "
                    }
                )?;
                out.flush()?;
            }
            line.clear();
            if input.read_line(&mut line)? == 0 {
                if let Some(sql) = parser.finish()? {
                    if interactive {
                        return Err(invalid("Incomplete SQL statement. Terminate it with ';'"));
                    }
                    self.statement(&sql, &mut out).await?;
                }
                break;
            }
            for sql in parser.push_line(&line) {
                if let Err(error) = self.statement(&sql, &mut out).await {
                    if !interactive || error.code() == ErrorCode::Io {
                        return Err(error);
                    }
                    writeln!(out, "[ERROR] {error}")?;
                }
                if self.quit {
                    break;
                }
            }
        }
        out.flush()?;
        Ok(())
    }

    async fn statement(&mut self, sql: &str, out: &mut impl Write) -> Result<()> {
        let (command, args) = sql.split_once(char::is_whitespace).unwrap_or((sql, ""));
        let args = args.trim();
        match command.to_ascii_uppercase().as_str() {
            "HELP" if args.is_empty() => writeln!(out, "{COMMANDS}")?,
            "QUIT" | "EXIT" if args.is_empty() => {
                self.quit = true;
                writeln!(out, "Exiting Flink SQL Client.")?;
            }
            "CLEAR" if args.is_empty() => write!(out, "\x1b[2J\x1b[H")?,
            "SET" if args.is_empty() => {
                let config = self.executor.get_session_config().await?;
                let rows: Vec<_> = config.into_iter().map(|(k, v)| vec![k, v]).collect();
                grid(&["key".into(), "value".into()], &rows, true, out)?;
            }
            "SET" => {
                let (key, value) = assignment(args)?;
                let mode = if key == RESULT_MODE {
                    value.parse()?
                } else {
                    self.mode
                };
                self.executor
                    .configure_session(Configuration::from([(key, value)]))
                    .await?;
                self.mode = mode;
                writeln!(out, "OK")?;
            }
            "RESET" => {
                let key = (!args.is_empty()).then(|| key(args)).transpose()?;
                self.executor.reset_session(key.as_deref()).await?;
                self.mode = result_mode(self.executor.properties())?;
                writeln!(out, "OK")?;
            }
            _ => {
                let output = if self.executor.has_native_config() {
                    Output::Statement(self.executor.execute(sql).await?, Vec::new())
                } else {
                    self.catalog.execute(&self.executor, sql).await?
                };
                match output {
                    Output::Ok => writeln!(out, "OK")?,
                    Output::Text(text) => writeln!(out, "{text}")?,
                    Output::Listing(header, values) => {
                        let rows: Vec<_> = values.into_iter().map(|s| vec![s]).collect();
                        grid(&[header.into()], &rows, true, out)?;
                    }
                    Output::Statement(result, indices) if result.is_query_result => {
                        self.mode.render_with_key(&result, &indices, out)?;
                    }
                    Output::Statement(result, _) if result.result_kind == ResultKind::Success => {
                        writeln!(out, "OK")?
                    }
                    Output::Statement(result, _) => ResultMode::Tableau.render(&result, out)?,
                }
            }
        }
        Ok(())
    }
}

fn result_mode(properties: &Configuration) -> Result<ResultMode> {
    properties
        .get(RESULT_MODE)
        .map(|s| s.parse())
        .unwrap_or(Ok(ResultMode::Table))
}
