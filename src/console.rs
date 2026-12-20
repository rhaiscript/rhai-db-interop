//! Console helpers: read-only mode, write confirmation, completion, and output
//! formatting.
//!
//! These helpers are independent of any console crate. A REPL or embedding
//! application calls them with the same backend registered on its engine, so
//! script semantics are identical in both. Policies wrap the backend and apply
//! only to commands that go through the wrapped backend.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use rhai::{Array, Dynamic, Map};

use super::{guard_mutations, Backend, Mutation, Read};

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
            (_, true) => "ALL rows",
            (Some(Read::Key(_)), _) => "one key",
            (Some(_), _) => "filtered rows",
            (None, _) => "no target",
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
                "update `{model}` set {} on {}",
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
