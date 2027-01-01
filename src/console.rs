//! Console helpers: read-only mode, write confirmation, completion, and output
//! formatting.
//!
//! These helpers are independent of any console crate. A REPL or embedding
//! application calls them with the same backend registered on its engine, so
//! script semantics are identical in both. Policies wrap the backend and apply
//! only to commands that go through the wrapped backend.

use std::io::{self, BufRead, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use rhai::{Array, Dynamic, Engine, Map, Scope};

use super::{guard_mutations, Backend, Mutation, Read};

/// Concise database syntax shown by [`syntax_help`] and the REPL `:syntax` command.
pub const DB_SYNTAX_HELP: &str = "\
@model[key, ...] / @model.key         read via primary key(s)\n\
@model::all                           read all rows\n\
@model where <expr>                   read matching rows\n\
@model [where ...] [order +/-field, ...] [with relation, ...] [offset n] [first|last|limit n|tail n|count|exists]\n\
\n\
    where: field, (), literals, arithmetic, comparisons, &&, ||, ??, if-else, in, like, ilike, matches\n\
    name clashes: @{field} is a database field; {{expr}} is a Rhai value\n\
\n\
    @model[...] / @model where ... do update field = <expr>, ...    update field value(s)\n\
    @model[...] / @model where ... do update => #{patch}            apply a patch to matching rows\n\
    @model do insert field = <expr>, ...                            insert a new row with field value(s)\n\
    @model do insert => #{template}                                 insert a new row based on a template\n\
    @model[...] / @model where ... do delete                        delete rows\n\
\n\
@model::all do update / do delete     update / delete all rows (needs `:all`)\n\
@model::new [=> #{template}]          create new row (with optional template)\n\
@model describe                       print model metadata\n\
@@model where expr / @(relation)...   compose commands\n\
@>begin / @>commit / @>rollback       transaction\n\
@>transaction { ... }                 transaction (block form)\n";

/// Concise database syntax for console hosts.
#[inline(always)]
pub fn syntax_help() -> &'static str {
    DB_SYNTAX_HELP
}

/// A shared switch for read-only mode; clones refer to the same switch.
#[derive(Clone, Debug, Default)]
pub struct ReadOnlyMode(Arc<AtomicBool>);

impl ReadOnlyMode {
    /// Create a switch with the given initial state.
    pub fn new(enabled: bool) -> Self {
        Self(Arc::new(AtomicBool::new(enabled)))
    }

    /// Enable or disable read-only mode.
    pub fn set(&self, enabled: bool) {
        self.0.store(enabled, Ordering::SeqCst);
    }

    /// Whether writes are currently rejected.
    pub fn is_enabled(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}

/// Wrap `backend` so every mutation is rejected while `mode` is enabled.
///
/// Reads and drafts are unaffected. The rejection happens before the wrapped
/// backend is called. This does not replace database permissions.
pub fn read_only(backend: Arc<dyn Backend>, mode: &ReadOnlyMode) -> Arc<dyn Backend> {
    let mode = mode.clone();
    guard_mutations(backend, move |model, mutation| {
        if mode.is_enabled() {
            Err(format!(
                "read-only mode: {} rejected",
                describe_mutation(model, mutation)
            )
            .into())
        } else {
            Ok(())
        }
    })
}

/// Wrap `backend` so each mutation needs approval from `confirm`.
///
/// `confirm` receives the model and the mutation, and returns whether to
/// proceed; [`describe_mutation`] gives a one-line summary to show the user.
/// A declined mutation fails before the wrapped backend is called.
pub fn confirm_mutations<F>(backend: Arc<dyn Backend>, confirm: F) -> Arc<dyn Backend>
where
    F: Fn(&str, &Mutation) -> bool + Send + Sync + 'static,
{
    guard_mutations(backend, move |model, mutation| {
        if confirm(model, mutation) {
            Ok(())
        } else {
            Err(format!("{} declined", describe_mutation(model, mutation)).into())
        }
    })
}

/// Whether a mutation affects rows beyond a single key or an explicit filter.
pub fn is_broad_mutation(mutation: &Mutation) -> bool {
    matches!(
        mutation,
        Mutation::Update { all: true, .. } | Mutation::Delete { all: true, .. }
    )
}

/// A one-line summary of a mutation for confirmation prompts and errors.
pub fn describe_mutation(model: &str, mutation: &Mutation) -> String {
    fn target(target: &Option<Read>, all: bool) -> &'static str {
        match (target, all) {
            (_, true) => " on ALL rows",
            (Some(Read::Key(_)), _) => " by key",
            (Some(_), _) => " on filtered rows",
            (None, _) => " on nothing",
        }
    }
    match mutation {
        Mutation::Insert { values, .. } => {
            let fields: Vec<_> = values.keys().map(|key| key.as_str()).collect();
            format!("insert into `{model}` ({})", fields.join(", "))
        }
        Mutation::Update {
            target: read,
            assignments,
            all,
        } => {
            let fields: Vec<_> = assignments.iter().map(|a| a.field.as_str()).collect();
            format!(
                "update `{model}` set `{}`{}",
                fields.join(", "),
                target(read, *all)
            )
        }
        Mutation::Delete { target: read, all } => {
            format!("delete from `{model}` on {}", target(read, *all))
        }
    }
}

/// Model names starting with `prefix`, sorted. A backend that cannot
/// enumerate its models has no completions.
pub fn complete_models(backend: &dyn Backend, prefix: &str) -> Vec<String> {
    let mut names: Vec<_> = backend
        .model_names()
        .unwrap_or_default()
        .into_iter()
        .filter(|name| name.starts_with(prefix))
        .collect();
    names.sort();
    names
}

/// Field names of `model` starting with `prefix`, in declared order.
/// An unknown model has no completions.
pub fn complete_fields(backend: &dyn Backend, model: &str, prefix: &str) -> Vec<String> {
    backend
        .model(model)
        .map(|metadata| {
            metadata
                .fields
                .into_iter()
                .map(|field| field.name)
                .filter(|name| name.starts_with(prefix))
                .collect()
        })
        .unwrap_or_default()
}

/// Format one value for display: `()` is `NULL`, strings are shown unquoted.
pub fn format_value(value: &Dynamic) -> String {
    if value.is_unit() {
        "NULL".to_owned()
    } else {
        value.to_string()
    }
}

/// Format records as a table, with columns in order of first appearance.
pub fn format_records(records: &[Map]) -> String {
    if records.is_empty() {
        return "(no rows)".to_owned();
    }
    let mut columns: Vec<String> = Vec::new();
    for record in records {
        for key in record.keys() {
            if !columns.iter().any(|column| column == key.as_str()) {
                columns.push(key.to_string());
            }
        }
    }
    let rows = records
        .iter()
        .map(|record| {
            columns
                .iter()
                .map(|column| {
                    record
                        .get(column.as_str())
                        .map_or_else(String::new, format_value)
                })
                .collect()
        })
        .collect();
    let headers: Vec<&str> = columns.iter().map(String::as_str).collect();
    table(&headers, rows)
}

/// Format a query result: arrays of maps as a table, a map as `Field | Value`,
/// anything else as its display form.
pub fn format_result(value: &Dynamic) -> String {
    if let Some(array) = value.read_lock::<Array>() {
        let records: Option<Vec<Map>> = array
            .iter()
            .map(|item| item.clone().try_cast::<Map>())
            .collect();
        if let Some(records) = records {
            return format_records(&records);
        }
    }
    if let Some(map) = value.read_lock::<Map>() {
        let rows = map
            .iter()
            .map(|(key, value)| vec![key.to_string(), format_value(value)])
            .collect();
        return table(&["Field", "Value"], rows);
    }
    format_value(value)
}

fn table(headers: &[&str], rows: Vec<Vec<String>>) -> String {
    let width = |column: usize| {
        rows.iter()
            .map(|row| row[column].chars().count())
            .chain([headers[column].chars().count()])
            .max()
            .unwrap_or(0)
    };
    let widths: Vec<_> = (0..headers.len()).map(width).collect();
    let line = |cells: &[&str]| {
        let cells: Vec<_> = cells
            .iter()
            .zip(&widths)
            .map(|(cell, width)| format!("{cell:<width$}"))
            .collect();
        format!("{}\n", cells.join(" | ").trim_end())
    };
    let mut out = line(headers);
    let rule: Vec<_> = widths.iter().map(|width| "-".repeat(*width)).collect();
    out.push_str(&rule.join("-+-"));
    out.push('\n');
    for row in &rows {
        let cells: Vec<&str> = row.iter().map(String::as_str).collect();
        out.push_str(&line(&cells));
    }
    out.truncate(out.trim_end().len());
    out
}

type Command<'a> = Box<dyn Fn(&[&str]) -> Result<String, String> + 'a>;
type Cleanup<'a> = Box<dyn Fn() -> Result<bool, String> + 'a>;

/// A line-oriented REPL over any reader and writer, so a terminal, a pipe and
/// a test all behave the same.
///
/// Each line is evaluated against one persistent scope, so variables and open
/// transactions survive between lines. A failed line prints `error: ...` and
/// the session continues. A line ending in `\` continues on the next line.
/// `:`-prefixed lines are commands (`:help` lists them). Configure the engine
/// (registration, `print` handler) before building the REPL; line editing and
/// history are left to the host, which can feed lines from any editor.
pub struct Repl<'a> {
    engine: &'a Engine,
    backend: Arc<dyn Backend>,
    read_only: Option<ReadOnlyMode>,
    commands: Vec<(&'static str, &'static str, Command<'a>)>,
    cleanup: Option<Cleanup<'a>>,
    prompt: String,
}

impl<'a> Repl<'a> {
    /// Create a REPL for `engine`; `backend` is the one registered on it and
    /// is used only for `:models` and `:fields` completion.
    pub fn new(engine: &'a Engine, backend: Arc<dyn Backend>) -> Self {
        Self {
            engine,
            backend,
            read_only: None,
            commands: Vec::new(),
            cleanup: None,
            prompt: "db> ".to_owned(),
        }
    }

    /// Enable `:readonly [on|off]` for a switch used by [`read_only`].
    pub fn read_only(mut self, mode: ReadOnlyMode) -> Self {
        self.read_only = Some(mode);
        self
    }

    /// Add a command such as `:allow-broad`. `name` has no leading colon; the
    /// handler receives the whitespace-separated arguments and returns text to print.
    pub fn command(
        mut self,
        name: &'static str,
        help: &'static str,
        handler: impl Fn(&[&str]) -> Result<String, String> + 'a,
    ) -> Self {
        self.commands.push((name, help, Box::new(handler)));
        self
    }

    /// Run when the session ends by `:quit` or end of input, returning whether
    /// anything was undone. Pass `|| session.rollback_if_open()` so an open
    /// transaction is rolled back; process exit does not run destructors.
    pub fn on_exit(mut self, cleanup: impl Fn() -> Result<bool, String> + 'a) -> Self {
        self.cleanup = Some(Box::new(cleanup));
        self
    }

    /// Set the prompt written before each line (empty to suppress it).
    pub fn prompt(mut self, prompt: impl Into<String>) -> Self {
        self.prompt = prompt.into();
        self
    }

    /// Read lines until `:quit` or end of input, then run the exit cleanup.
    pub fn run(&self, mut input: impl BufRead, mut output: impl Write) -> io::Result<()> {
        let result = self.run_lines(&mut input, &mut output);
        if let Some(cleanup) = &self.cleanup {
            match cleanup() {
                Ok(true) => writeln!(output, "rolled back the open transaction")?,
                Ok(false) => {}
                Err(error) => writeln!(output, "rollback failed: {error}")?,
            }
        }
        result
    }

    fn run_lines(&self, input: &mut impl BufRead, output: &mut impl Write) -> io::Result<()> {
        let mut scope = Scope::new();
        let mut line = String::new();
        loop {
            let mut statement = String::new();
            let mut prompt = self.prompt.as_str();
            let continuation = if self.prompt.is_empty() { "" } else { "... " };
            loop {
                write!(output, "{prompt}")?;
                output.flush()?;
                line.clear();
                if input.read_line(&mut line)? == 0 {
                    if !self.prompt.is_empty() {
                        writeln!(output)?;
                    }
                    return Ok(());
                }
                let text = line.trim_end_matches(['\n', '\r']);
                if let Some(text) = text.strip_suffix('\\') {
                    statement.push_str(text);
                    statement.push('\n');
                    prompt = continuation;
                } else {
                    statement.push_str(text);
                    break;
                }
            }
            let statement = statement.trim();
            if statement.is_empty() {
                continue;
            }
            if let Some(command) = statement.strip_prefix(':') {
                if self.command_line(command, output)? {
                    return Ok(());
                }
                continue;
            }
            match self
                .engine
                .eval_with_scope::<Dynamic>(&mut scope, statement)
            {
                Ok(value) if value.is_unit() => {}
                Ok(value) => writeln!(output, "{}", format_result(&value))?,
                Err(error) => writeln!(output, "error: {error}")?,
            }
        }
    }

    // Returns true when the session should end.
    fn command_line(&self, command: &str, output: &mut impl Write) -> io::Result<bool> {
        let parts: Vec<&str> = command.split_whitespace().collect();
        let Some((&name, args)) = parts.split_first() else {
            writeln!(output, "error: empty command; try :help")?;
            return Ok(false);
        };
        let reply: Result<String, String> = match (name, args) {
            ("quit" | "q" | "exit", _) => return Ok(true),
            ("help" | "h", _) => Ok(self.help()),
            ("syntax", []) => Ok(DB_SYNTAX_HELP.to_owned()),
            ("models", [prefix]) => Ok(complete_models(self.backend.as_ref(), prefix).join("\n")),
            ("models", []) => Ok(complete_models(self.backend.as_ref(), "").join("\n")),
            ("fields", [model]) => Ok(complete_fields(self.backend.as_ref(), model, "").join("\n")),
            ("fields", [model, prefix]) => {
                Ok(complete_fields(self.backend.as_ref(), model, prefix).join("\n"))
            }
            ("readonly", args) if self.read_only.is_some() => {
                let mode = self.read_only.as_ref().expect("checked above");
                match args {
                    [] => {}
                    ["on"] => mode.set(true),
                    ["off"] => mode.set(false),
                    _ => return self.usage(output, ":readonly [on|off]"),
                }
                Ok(format!(
                    "read-only is {}",
                    if mode.is_enabled() { "on" } else { "off" }
                ))
            }
            _ => match self.commands.iter().find(|(known, _, _)| *known == name) {
                Some((_, _, handler)) => handler(args),
                None => Err(format!("unknown command `:{name}`; try :help")),
            },
        };
        match reply {
            Ok(text) if text.is_empty() => {}
            Ok(text) => writeln!(output, "{text}")?,
            Err(error) => writeln!(output, "error: {error}")?,
        }
        Ok(false)
    }

    fn usage(&self, output: &mut impl Write, usage: &str) -> io::Result<bool> {
        writeln!(output, "usage: {usage}")?;
        Ok(false)
    }

    fn help(&self) -> String {
        let mut lines = vec![
            ":help               show this list".to_owned(),
            ":syntax             show concise database syntax".to_owned(),
            ":models [prefix]    list model names".to_owned(),
            ":fields <model> [prefix]  list a model's fields".to_owned(),
        ];
        if self.read_only.is_some() {
            lines.push(":readonly [on|off]  show or set read-only mode".to_owned());
        }
        for (name, help, _) in &self.commands {
            lines.push(format!(":{name:<18} {help}"));
        }
        lines.push(":quit               leave (rolls back an open transaction)".to_owned());
        lines.push("Anything else is a Rhai statement; end a line with \\ to continue.".to_owned());
        lines.join("\n")
    }
}
