//! Backend-neutral SQL expression translation shared by the SQL adapters.
//!
//! Adapters supply column metadata through [`Columns`] and execute the
//! `sea-query` expressions built here. Only registered columns and bound
//! values appear in generated SQL.

use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime};
use rhai::Dynamic;
#[cfg(feature = "db-postgres")]
use sea_query::extension::postgres::PgBinOper;
use sea_query::{
    Alias, ArrayType, BinOper, ColumnRef, ColumnType, Expr, ExprTrait, Func, LikeExpr,
    Query as SqlQuery, Value,
};

use super::{Condition, DateUnit, FieldType, Function, Operator};

/// The SQL dialect a request is generated for.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Dialect {
    Sqlite,
    Postgres,
    MySql,
}

fn postgres_ilike() -> Result<BinOper, String> {
    #[cfg(feature = "db-postgres")]
    {
        Ok(BinOper::PgOperator(PgBinOper::ILike))
    }
    #[cfg(not(feature = "db-postgres"))]
    {
        Err("PostgreSQL support is not enabled".into())
    }
}

fn postgres_regex() -> Result<BinOper, String> {
    #[cfg(feature = "db-postgres")]
    {
        Ok(BinOper::PgOperator(PgBinOper::Regex))
    }
    #[cfg(not(feature = "db-postgres"))]
    {
        Err("PostgreSQL support is not enabled".into())
    }
}

/// Column metadata for the registered model a request targets.
pub(crate) trait Columns {
    /// The column reference used in generated SQL, or an unknown-field error.
    fn column_ref(&self, name: &str) -> Result<ColumnRef, String>;

    /// The native type of a registered column.
    fn column_type(&self, name: &str) -> Result<ColumnType, String>;
}

pub(crate) fn common_type(column: &ColumnType) -> FieldType {
    match column {
        ColumnType::Boolean => FieldType::Boolean,
        ColumnType::TinyInteger
        | ColumnType::SmallInteger
        | ColumnType::Integer
        | ColumnType::BigInteger
        | ColumnType::TinyUnsigned
        | ColumnType::SmallUnsigned
        | ColumnType::Unsigned
        | ColumnType::BigUnsigned => FieldType::Integer,
        ColumnType::Float | ColumnType::Double => FieldType::Float,
        ColumnType::Decimal(_) | ColumnType::Money(_) => FieldType::Decimal,
        ColumnType::Char(_) | ColumnType::String(_) | ColumnType::Text => FieldType::String,
        ColumnType::Blob | ColumnType::Binary(_) | ColumnType::VarBinary(_) => FieldType::Bytes,
        ColumnType::Date => FieldType::Date,
        ColumnType::Time => FieldType::Time,
        ColumnType::DateTime | ColumnType::Timestamp => FieldType::DateTime,
        ColumnType::TimestampWithTimeZone => FieldType::DateTimeWithOffset,
        ColumnType::Uuid => FieldType::Uuid,
        ColumnType::Json | ColumnType::JsonBinary => FieldType::Json,
        ColumnType::Array(_) => FieldType::Array,
        _ => FieldType::Other,
    }
}

// Infer a native type from a field, including one nested in COALESCE. This
// supplies parameter and typed-NULL hints without evaluating the SQL expression.
// Whether an arithmetic operand is certainly an integer. MySQL's `/` is
// decimal division, so integers use `DIV` to truncate like the other databases.
fn is_integer(cols: &dyn Columns, condition: &Condition) -> bool {
    match condition {
        Condition::Value(value) => value.is_int(),
        Condition::Field(name) => cols
            .column_type(name)
            .is_ok_and(|ty| common_type(&ty) == FieldType::Integer),
        Condition::Binary { op, left, right } => {
            matches!(
                op,
                Operator::Add
                    | Operator::Subtract
                    | Operator::Multiply
                    | Operator::Divide
                    | Operator::Remainder
            ) && is_integer(cols, left)
                && is_integer(cols, right)
        }
        _ => false,
    }
}

pub(crate) fn field_type(
    cols: &dyn Columns,
    condition: &Condition,
) -> Result<Option<ColumnType>, String> {
    match condition {
        Condition::Field(name) => Ok(Some(cols.column_type(name)?)),
        Condition::Function {
            function: Function::Coalesce,
            arguments,
        } => {
            for argument in arguments {
                if let Some(ty) = field_type(cols, argument)? {
                    return Ok(Some(ty));
                }
            }
            Ok(None)
        }
        Condition::Function {
            function:
                Function::Trim
                | Function::Substring
                | Function::Replace
                | Function::Concat
                | Function::Upper
                | Function::Lower
                | Function::DateFormat,
            ..
        } => Ok(Some(ColumnType::Text)),
        Condition::Function {
            function: Function::DatePart(_) | Function::DateDifference(_),
            ..
        } => Ok(Some(ColumnType::BigInteger)),
        Condition::Function {
            function: Function::ParseDateTime | Function::CurrentDateTime,
            ..
        } => Ok(Some(ColumnType::DateTime)),
        Condition::Function {
            function: Function::DateAdd(_) | Function::DateSubtract(_) | Function::DateTruncate,
            arguments,
        } => match arguments.first() {
            Some(argument) => field_type(cols, argument),
            None => Ok(None),
        },
        Condition::Function {
            function: Function::CurrentDate | Function::ParseDate,
            ..
        } => Ok(Some(ColumnType::Date)),
        Condition::Case {
            branches,
            otherwise,
        } => {
            for result in branches
                .iter()
                .map(|(_, then)| then)
                .chain(otherwise.as_deref())
            {
                if let Some(ty) = field_type(cols, result)? {
                    return Ok(Some(ty));
                }
            }
            Ok(None)
        }
        Condition::Binary {
            op: Operator::Add,
            left,
            right,
        } => {
            if is_text(cols, left)? || is_text(cols, right)? {
                Ok(Some(ColumnType::Text))
            } else {
                Ok(None)
            }
        }
        _ => Ok(None),
    }
}

pub(crate) fn is_text(cols: &dyn Columns, condition: &Condition) -> Result<bool, String> {
    Ok(
        matches!(condition, Condition::Value(value) if value.is_string())
            || field_type(cols, condition)?.is_some_and(|ty| common_type(&ty) == FieldType::String),
    )
}

pub(crate) fn validate_text(cols: &dyn Columns, condition: &Condition) -> Result<(), String> {
    match condition {
        Condition::Value(value) if value.is_string() || value.is_unit() => Ok(()),
        _ if field_type(cols, condition)?
            .is_some_and(|ty| common_type(&ty) == FieldType::String) =>
        {
            Ok(())
        }
        _ => Err("string operations require text operands".into()),
    }
}

pub(crate) fn concat(expressions: Vec<Expr>, dialect: Dialect) -> Result<Expr, String> {
    if dialect == Dialect::MySql {
        let mut call = Func::cust(Alias::new("CONCAT"));
        for expression in expressions {
            call = call.arg(expression);
        }
        return Ok(call.into());
    }
    if matches!(dialect, Dialect::Postgres | Dialect::Sqlite) {
        let mut expressions = expressions.into_iter();
        let first = expressions
            .next()
            .ok_or("concat requires at least one argument")?;
        return Ok(expressions.fold(first, |left, right| {
            left.binary(BinOper::Custom("||"), right)
        }));
    }
    Err("string concatenation is unsupported by this database".into())
}

pub(crate) fn validate_numeric(cols: &dyn Columns, condition: &Condition) -> Result<(), String> {
    match condition {
        Condition::Field(name) => {
            let ty = cols.column_type(name)?;
            if matches!(
                common_type(&ty),
                FieldType::Integer | FieldType::Float | FieldType::Decimal
            ) {
                Ok(())
            } else {
                Err(format!("arithmetic requires a numeric field, got `{name}`"))
            }
        }
        Condition::Value(value) if value.is_int() || value.is_float() || value.is_unit() => Ok(()),
        #[cfg(any(feature = "db-decimal", feature = "db-big-decimal"))]
        Condition::Value(value) if value.is::<rust_decimal::Decimal>() => Ok(()),
        Condition::Binary {
            op:
                Operator::Add
                | Operator::Subtract
                | Operator::Multiply
                | Operator::Divide
                | Operator::Remainder,
            left,
            right,
        } => {
            validate_numeric(cols, left)?;
            validate_numeric(cols, right)
        }
        Condition::Function {
            function:
                Function::Length
                | Function::Round
                | Function::Floor
                | Function::Ceil
                | Function::Abs
                | Function::Sign
                | Function::DatePart(_),
            ..
        } => Ok(()),
        Condition::Case {
            branches,
            otherwise,
        } => {
            for result in branches
                .iter()
                .map(|(_, then)| then)
                .chain(otherwise.as_deref())
            {
                validate_numeric(cols, result)?;
            }
            Ok(())
        }
        Condition::Function {
            function: Function::Coalesce,
            arguments,
        } => {
            for argument in arguments {
                validate_numeric(cols, argument)?;
            }
            Ok(())
        }
        _ => Err("arithmetic requires numeric operands".into()),
    }
}

pub(crate) fn validate_integer(cols: &dyn Columns, condition: &Condition) -> Result<(), String> {
    match condition {
        Condition::Value(value) if value.is_int() || value.is_unit() => Ok(()),
        Condition::Field(_)
            if field_type(cols, condition)?
                .is_some_and(|ty| common_type(&ty) == FieldType::Integer) =>
        {
            Ok(())
        }
        Condition::Binary {
            op:
                Operator::Add
                | Operator::Subtract
                | Operator::Multiply
                | Operator::Divide
                | Operator::Remainder,
            left,
            right,
        } => {
            validate_integer(cols, left)?;
            validate_integer(cols, right)
        }
        _ => Err("round precision requires an integer".into()),
    }
}

// Build SeaQuery expressions only from registered columns and bound values.
// `expected` is an optional native type hint from the surrounding expression.
pub(crate) fn expression(
    cols: &dyn Columns,
    condition: &Condition,
    expected: Option<&ColumnType>,
    dialect: Dialect,
    timezone: chrono::FixedOffset,
) -> Result<Expr, String> {
    match condition {
        Condition::Field(name) => Ok(Expr::col(cols.column_ref(name)?)),
        Condition::Value(value) => Ok(Expr::val(sql_value(value, expected, timezone)?)),
        Condition::IsNull(value) => Ok(expression(cols, value, None, dialect, timezone)?.is_null()),
        Condition::Not(value) => Ok(expression(cols, value, None, dialect, timezone)?.not()),
        Condition::Case {
            branches,
            otherwise,
        } => {
            let ty = field_type(cols, condition)?;
            let hint = ty.as_ref().or(expected);
            let mut branches = branches.iter();
            let (first_when, first_then) = branches.next().ok_or("conditional has no branches")?;
            let mut case = Expr::case(
                expression(cols, first_when, None, dialect, timezone)?,
                expression(cols, first_then, hint, dialect, timezone)?,
            );
            for (when, then) in branches {
                case = case.case(
                    expression(cols, when, None, dialect, timezone)?,
                    expression(cols, then, hint, dialect, timezone)?,
                );
            }
            if let Some(otherwise) = otherwise {
                case = case.finally(expression(cols, otherwise, hint, dialect, timezone)?);
            }
            Ok(case.into())
        }
        Condition::In { value, values } => {
            if values.len() > super::MAX_MEMBERSHIP_VALUES {
                return Err("database membership list is too large".into());
            }
            if values.iter().any(Dynamic::is_unit) {
                return Err("database membership lists cannot contain null".into());
            }
            let ty = field_type(cols, value)?;
            let operand = expression(cols, value, None, dialect, timezone)?;
            if values.is_empty() {
                return Ok(Expr::val(false));
            }
            if dialect == Dialect::Sqlite && is_timestamp_type(ty.as_ref()) {
                let items = values
                    .iter()
                    .map(|value| sqlite_timestamp_parameter(value, ty.as_ref(), timezone))
                    .collect::<Result<Vec<_>, _>>()?;
                return Ok(sqlite_timestamp_key(operand).is_in(items));
            }
            let items = values
                .iter()
                .map(|item| sql_value(item, ty.as_ref(), timezone).map(Expr::val))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(operand.is_in(items))
        }
        Condition::Binary { op, left, right } => {
            if *op == Operator::Add && (is_text(cols, left)? || is_text(cols, right)?) {
                validate_text(cols, left)?;
                validate_text(cols, right)?;
                return concat(
                    vec![
                        expression(cols, left, None, dialect, timezone)?,
                        expression(cols, right, None, dialect, timezone)?,
                    ],
                    dialect,
                );
            }
            if matches!(
                op,
                Operator::Add
                    | Operator::Subtract
                    | Operator::Multiply
                    | Operator::Divide
                    | Operator::Remainder
            ) {
                validate_numeric(cols, left)?;
                validate_numeric(cols, right)?;
                let (left_condition, right_condition) = (&**left, &**right);
                let left_hint = field_type(cols, right)?;
                let right_hint = field_type(cols, left)?;
                let left_null_type = if matches!(&**left, Condition::Value(value) if value.is_unit())
                {
                    left_hint.as_ref()
                } else {
                    None
                };
                let right_null_type = if matches!(&**right, Condition::Value(value) if value.is_unit())
                {
                    right_hint.as_ref()
                } else {
                    None
                };
                let integer_division = dialect == Dialect::MySql
                    && *op == Operator::Divide
                    && is_integer(cols, left_condition)
                    && is_integer(cols, right_condition);
                let left = expression(cols, left, left_null_type, dialect, timezone)?;
                let right = expression(cols, right, right_null_type, dialect, timezone)?;
                if integer_division {
                    return Ok(left.binary(BinOper::Custom("DIV"), right));
                }
                return Ok(match op {
                    Operator::Add => left.binary(BinOper::Add, right),
                    Operator::Subtract => left.binary(BinOper::Sub, right),
                    Operator::Multiply => left.binary(BinOper::Mul, right),
                    Operator::Divide => left.binary(BinOper::Div, right),
                    Operator::Remainder => left.binary(BinOper::Mod, right),
                    _ => unreachable!(),
                });
            }
            // A field on either side determines the opposite parameter's type.
            let left_type = field_type(cols, left)?;
            let right_type = field_type(cols, right)?;
            let timestamp_comparison = dialect == Dialect::Sqlite
                && matches!(
                    op,
                    Operator::Eq
                        | Operator::Ne
                        | Operator::Lt
                        | Operator::Le
                        | Operator::Gt
                        | Operator::Ge
                )
                && (is_timestamp_type(left_type.as_ref())
                    || is_timestamp_type(right_type.as_ref()));
            let left = if timestamp_comparison {
                sqlite_timestamp_operand(cols, left, right_type.as_ref(), timezone)?
            } else {
                expression(cols, left, right_type.as_ref(), dialect, timezone)?
            };
            let right = if timestamp_comparison {
                sqlite_timestamp_operand(cols, right, left_type.as_ref(), timezone)?
            } else {
                expression(cols, right, left_type.as_ref(), dialect, timezone)?
            };
            Ok(match op {
                Operator::Eq => left.eq(right),
                Operator::Ne => left.ne(right),
                Operator::Lt => left.lt(right),
                Operator::Le => left.lte(right),
                Operator::Gt => left.gt(right),
                Operator::Ge => left.gte(right),
                Operator::And => left.and(right),
                Operator::Or => left.or(right),
                Operator::Add
                | Operator::Subtract
                | Operator::Multiply
                | Operator::Divide
                | Operator::Remainder => unreachable!("arithmetic handled above"),
            })
        }
        Condition::Function {
            function,
            arguments,
        } => match function {
            Function::CurrentDate => {
                if !arguments.is_empty() {
                    return Err("today requires no arguments".into());
                }
                match dialect {
                    Dialect::Sqlite => Ok(Expr::cust("CURRENT_DATE")),
                    Dialect::Postgres => {
                        let timestamp = Func::cust(Alias::new("statement_timestamp"));
                        let utc = Func::cust(Alias::new("timezone"))
                            .arg(Expr::val("UTC"))
                            .arg(timestamp);
                        Ok(Expr::from(utc).cast_as(Alias::new("date")))
                    }
                    Dialect::MySql => Ok(Expr::cust("UTC_DATE()")),
                }
            }
            Function::CurrentDateTime => {
                if !arguments.is_empty() {
                    return Err("now requires no arguments".into());
                }
                match dialect {
                    Dialect::Sqlite => Ok(Func::cust(Alias::new("strftime"))
                        .arg(Expr::val("%Y-%m-%dT%H:%M:%fZ"))
                        .arg(Expr::val("now"))
                        .into()),
                    Dialect::Postgres => {
                        let timestamp = Expr::from(Func::cust(Alias::new("statement_timestamp")));
                        if matches!(expected, Some(ColumnType::TimestampWithTimeZone)) {
                            Ok(timestamp)
                        } else {
                            Ok(Func::cust(Alias::new("timezone"))
                                .arg(Expr::val("UTC"))
                                .arg(timestamp)
                                .into())
                        }
                    }
                    Dialect::MySql => Ok(Expr::cust("UTC_TIMESTAMP(6)")),
                }
            }
            Function::ParseDate => {
                let [Condition::Value(value)] = arguments.as_slice() else {
                    return Err("date requires a captured ISO date string".into());
                };
                Ok(Expr::val(sql_value(
                    value,
                    Some(&ColumnType::Date),
                    timezone,
                )?))
            }
            Function::ParseDateTime => {
                let [Condition::Value(value)] = arguments.as_slice() else {
                    return Err("datetime requires a captured ISO date/time string".into());
                };
                let datetime_type = match expected {
                    Some(ColumnType::TimestampWithTimeZone) => ColumnType::TimestampWithTimeZone,
                    _ => ColumnType::DateTime,
                };
                Ok(Expr::val(sql_value(value, Some(&datetime_type), timezone)?))
            }
            Function::DateDifference(unit) => {
                let [left, right] = arguments.as_slice() else {
                    return Err("invalid argument count for date difference".into());
                };
                let left_type = field_type(cols, left)?;
                let right_type = field_type(cols, right)?;
                if is_timestamp_type(left_type.as_ref()) || is_timestamp_type(right_type.as_ref()) {
                    for (value, ty) in [(left, &left_type), (right, &right_type)] {
                        match value {
                            Condition::Value(value) if value.is_string() || value.is_unit() => {}
                            _ if is_timestamp_type(ty.as_ref()) => {}
                            _ => {
                                return Err("timestamp difference requires timestamp values".into())
                            }
                        }
                    }
                    if matches!(unit, DateUnit::Month | DateUnit::Year) {
                        return calendar_timestamp_difference(
                            cols,
                            left,
                            right,
                            *unit,
                            left_type.as_ref(),
                            right_type.as_ref(),
                            dialect,
                            timezone,
                        );
                    }
                    return timestamp_difference(
                        cols,
                        left,
                        right,
                        *unit,
                        left_type.as_ref(),
                        right_type.as_ref(),
                        dialect,
                        timezone,
                    );
                }
                if !matches!(unit, DateUnit::Day | DateUnit::Month | DateUnit::Year) {
                    return Err("time difference requires timestamp values".into());
                }
                for date in [left, right] {
                    match date {
                        Condition::Value(value) if value.is_string() || value.is_unit() => {}
                        _ if matches!(field_type(cols, date)?, Some(ColumnType::Date)) => {}
                        _ => return Err("day difference requires date values".into()),
                    }
                }
                let left = expression(cols, left, Some(&ColumnType::Date), dialect, timezone)?;
                let right = expression(cols, right, Some(&ColumnType::Date), dialect, timezone)?;
                if matches!(unit, DateUnit::Month | DateUnit::Year) {
                    return calendar_date_difference(left, right, *unit, dialect, false);
                }
                match dialect {
                    Dialect::Postgres => Ok(left.binary(BinOper::Sub, right)),
                    Dialect::Sqlite => {
                        let julian =
                            |date| Expr::from(Func::cust(Alias::new("julianday")).arg(date));
                        Ok(julian(left)
                            .binary(BinOper::Sub, julian(right))
                            .cast_as(Alias::new("bigint")))
                    }
                    Dialect::MySql => Ok(Expr::cust_with_exprs("DATEDIFF(?, ?)", [left, right])
                        .cast_as(Alias::new("SIGNED"))),
                }
            }
            Function::DateAdd(unit) | Function::DateSubtract(unit) => {
                let [date, amount] = arguments.as_slice() else {
                    return Err(format!("invalid argument count for {function:?}"));
                };
                let date_type = field_type(cols, date)?;
                let date_type = timestamp_argument_type(date, date_type.as_ref(), expected);
                let subtract = matches!(function, Function::DateSubtract(_));
                if is_timestamp_type(date_type) {
                    validate_integer(cols, amount)?;
                    return timestamp_add(
                        cols, date, amount, *unit, subtract, date_type, dialect, timezone,
                    );
                }
                if !matches!(field_type(cols, date)?, Some(ColumnType::Date)) {
                    return Err("date arithmetic requires a date field".into());
                }
                if !matches!(unit, DateUnit::Day | DateUnit::Month | DateUnit::Year) {
                    return Err("time arithmetic requires a timestamp field".into());
                }
                validate_integer(cols, amount)?;
                let date = expression(cols, date, None, dialect, timezone)?;
                let amount = expression(cols, amount, None, dialect, timezone)?;
                match dialect {
                    Dialect::Postgres => {
                        let amount = amount.cast_as(Alias::new("integer"));
                        let amount = match unit {
                            DateUnit::Day => amount,
                            DateUnit::Month => {
                                amount.binary(BinOper::Mul, Expr::cust("INTERVAL '1 month'"))
                            }
                            DateUnit::Year => {
                                amount.binary(BinOper::Mul, Expr::cust("INTERVAL '1 year'"))
                            }
                            _ => unreachable!(),
                        };
                        let result =
                            date.binary(if subtract { BinOper::Sub } else { BinOper::Add }, amount);
                        Ok(if *unit == DateUnit::Day {
                            result
                        } else {
                            result.cast_as(Alias::new("date"))
                        })
                    }
                    Dialect::Sqlite => Ok(sqlite_date_add(date, amount, *unit, subtract)),
                    Dialect::MySql => Ok(mysql_date_add(date, amount, *unit, subtract)),
                }
            }
            Function::DatePart(unit) => {
                let [argument] = arguments.as_slice() else {
                    return Err(format!("invalid argument count for {function:?}"));
                };
                let argument_type = field_type(cols, argument)?;
                let is_date = matches!(argument_type, Some(ColumnType::Date));
                let is_datetime = matches!(
                    argument_type,
                    Some(
                        ColumnType::DateTime
                            | ColumnType::Timestamp
                            | ColumnType::TimestampWithTimeZone
                    )
                );
                if !is_date && !is_datetime {
                    return Err("date parts require a date/time field".into());
                }
                if is_date && !matches!(unit, DateUnit::Year | DateUnit::Month | DateUnit::Day) {
                    return Err("time parts require a timestamp field".into());
                }
                let (part, format) = match unit {
                    DateUnit::Year => ("year", "%Y"),
                    DateUnit::Month => ("month", "%m"),
                    DateUnit::Day => ("day", "%d"),
                    DateUnit::Hour => ("hour", "%H"),
                    DateUnit::Minute => ("minute", "%M"),
                    DateUnit::Second => ("second", "%S"),
                };
                let mut argument = expression(cols, argument, None, dialect, timezone)?;
                if dialect == Dialect::Postgres
                    && matches!(argument_type, Some(ColumnType::TimestampWithTimeZone))
                {
                    argument = Func::cust(Alias::new("timezone"))
                        .arg(Expr::val("UTC"))
                        .arg(argument)
                        .into();
                }
                let call = match dialect {
                    Dialect::Sqlite if is_datetime => Func::cust(Alias::new("strftime"))
                        .arg(Expr::val(format))
                        .arg(sqlite_timestamp_seconds(argument))
                        .arg(Expr::val("unixepoch")),
                    Dialect::Sqlite => Func::cust(Alias::new("strftime"))
                        .arg(Expr::val(format))
                        .arg(argument),
                    Dialect::Postgres => Func::cust(Alias::new("date_part"))
                        .arg(Expr::val(part))
                        .arg(argument),
                    Dialect::MySql => Func::cust(Alias::new(part)).arg(argument),
                };
                let part = Expr::from(call);
                let part = if dialect == Dialect::Postgres && *unit == DateUnit::Second {
                    Func::cust(Alias::new("trunc")).arg(part).into()
                } else {
                    part
                };
                Ok(part.cast_as(Alias::new(if dialect == Dialect::MySql {
                    "SIGNED"
                } else {
                    "bigint"
                })))
            }
            Function::DateTruncate => {
                let [date, unit] = arguments.as_slice() else {
                    return Err("invalid argument count for date truncation".into());
                };
                let Condition::Value(unit) = unit else {
                    return Err("date truncation unit must be a captured string".into());
                };
                if !unit.is_string() {
                    return Err("date truncation unit must be a string".into());
                }
                let unit = unit.clone_cast::<String>();
                let date_type = field_type(cols, date)?;
                let date_type = timestamp_argument_type(date, date_type.as_ref(), expected);
                let is_datetime = is_timestamp_type(date_type);
                let is_date = matches!(date_type, Some(ColumnType::Date));
                if !is_date && !is_datetime {
                    return Err("date truncation requires a date or timestamp field".into());
                }
                let format = match unit.as_str() {
                    "year" => "%Y-01-01T00:00:00Z",
                    "month" => "%Y-%m-01T00:00:00Z",
                    "day" => "%Y-%m-%dT00:00:00Z",
                    "hour" if is_datetime => "%Y-%m-%dT%H:00:00Z",
                    "minute" if is_datetime => "%Y-%m-%dT%H:%M:00Z",
                    "second" if is_datetime => "%Y-%m-%dT%H:%M:%SZ",
                    _ => return Err(format!("unsupported date truncation unit `{unit}`")),
                };
                let mut date = expression(cols, date, date_type, dialect, timezone)?;
                match dialect {
                    Dialect::Sqlite if is_date => match unit.as_str() {
                        "year" | "month" => Ok(Func::cust(Alias::new("date"))
                            .arg(date)
                            .arg(Expr::val(format!("start of {unit}")))
                            .into()),
                        "day" => Ok(date),
                        _ => unreachable!(),
                    },
                    Dialect::Sqlite => Ok(Func::cust(Alias::new("strftime"))
                        .arg(Expr::val(format))
                        .arg(sqlite_timestamp_seconds(date))
                        .arg(Expr::val("unixepoch"))
                        .into()),
                    Dialect::Postgres => {
                        let offset = matches!(date_type, Some(ColumnType::TimestampWithTimeZone));
                        if offset {
                            date = Func::cust(Alias::new("timezone"))
                                .arg(Expr::val("UTC"))
                                .arg(date)
                                .into();
                        } else if is_date {
                            date = date.cast_as(Alias::new("timestamp"));
                        }
                        let truncated = Expr::from(
                            Func::cust(Alias::new("date_trunc"))
                                .arg(Expr::val(unit))
                                .arg(date),
                        );
                        Ok(if offset {
                            Func::cust(Alias::new("timezone"))
                                .arg(Expr::val("UTC"))
                                .arg(truncated)
                                .into()
                        } else if is_date {
                            truncated.cast_as(Alias::new("date"))
                        } else {
                            truncated
                        })
                    }
                    Dialect::MySql => {
                        let format = match unit.as_str() {
                            "year" => "%Y-01-01 00:00:00",
                            "month" => "%Y-%m-01 00:00:00",
                            "day" => "%Y-%m-%d 00:00:00",
                            "hour" => "%Y-%m-%d %H:00:00",
                            "minute" => "%Y-%m-%d %H:%i:00",
                            _ => "%Y-%m-%d %H:%i:%S",
                        };
                        let truncated = Func::cust(Alias::new("DATE_FORMAT"))
                            .arg(date)
                            .arg(Expr::val(format));
                        Ok(Expr::from(truncated).cast_as(Alias::new(if is_date {
                            "DATE"
                        } else {
                            "DATETIME(6)"
                        })))
                    }
                }
            }
            Function::DateFormat => {
                let [date, format] = arguments.as_slice() else {
                    return Err("invalid argument count for date format".into());
                };
                let date_type = field_type(cols, date)?;
                let is_datetime = is_timestamp_type(date_type.as_ref());
                if !is_datetime && !matches!(date_type, Some(ColumnType::Date)) {
                    return Err("date formatting requires a date or timestamp field".into());
                }
                let Condition::Value(format) = format else {
                    return Err("date format must be a captured string".into());
                };
                if !format.is_string() {
                    return Err("date format must be a string".into());
                }
                let format = format.clone_cast::<String>();
                let postgres_format = postgres_date_format(&format, is_datetime)?;
                let mut date = expression(cols, date, None, dialect, timezone)?;
                match dialect {
                    Dialect::Sqlite => {
                        let mut call = Func::cust(Alias::new("strftime")).arg(Expr::val(format));
                        if is_datetime {
                            call = call
                                .arg(sqlite_timestamp_seconds(date))
                                .arg(Expr::val("unixepoch"));
                        } else {
                            call = call.arg(date);
                        }
                        Ok(call.into())
                    }
                    Dialect::Postgres => {
                        if matches!(date_type, Some(ColumnType::TimestampWithTimeZone)) {
                            date = Func::cust(Alias::new("timezone"))
                                .arg(Expr::val("UTC"))
                                .arg(date)
                                .into();
                        } else if matches!(date_type, Some(ColumnType::Date)) {
                            date = date.cast_as(Alias::new("timestamp"));
                        }
                        Ok(Func::cust(Alias::new("to_char"))
                            .arg(date)
                            .arg(Expr::val(postgres_format))
                            .into())
                    }
                    Dialect::MySql => Ok(Func::cust(Alias::new("DATE_FORMAT"))
                        .arg(date)
                        .arg(Expr::val(mysql_date_format(&format, is_datetime)?))
                        .into()),
                }
            }
            Function::Contains
            | Function::StartsWith
            | Function::EndsWith
            | Function::Like
            | Function::ILike => {
                match arguments.as_slice() {
                    [Condition::Field(name), Condition::Value(needle)]
                        if matches!(cols.column_type(name)?, ColumnType::Array(_)) =>
                    {
                        let ColumnType::Array(element) = cols.column_type(name)? else {
                            unreachable!()
                        };
                        if *function != Function::Contains || dialect != Dialect::Postgres {
                            return Err("array fields only support membership on PostgreSQL".into());
                        }
                        if needle.is_unit() {
                            return Err(
                                "array membership cannot search for (); use an explicit null check"
                                    .into(),
                            );
                        }
                        let member = Expr::val(sql_value(needle, Some(&element), timezone)?);
                        Ok(member
                            .eq(Func::cust(Alias::new("ANY"))
                                .arg(Expr::col(cols.column_ref(name)?))))
                    }
                    [haystack, Condition::Value(needle)] => {
                        let is_text = match haystack {
                            Condition::Value(value) => value.is_string() || value.is_unit(),
                            _ => field_type(cols, haystack)?
                                .is_some_and(|ty| common_type(&ty) == FieldType::String),
                        };
                        if !is_text {
                            return Err("string matching requires a text expression".into());
                        }
                        let haystack = expression(cols, haystack, None, dialect, timezone)?;
                        if needle.is_unit() {
                            // LIKE NULL remains unknown, including under NOT.
                            Ok(haystack.binary(
                                if *function == Function::ILike && dialect == Dialect::Postgres {
                                    postgres_ilike()?
                                } else {
                                    BinOper::Like
                                },
                                Expr::val(Value::String(None)),
                            ))
                        } else if needle.is_string() {
                            let text = needle.clone_cast::<String>();
                            if !matches!(function, Function::Like | Function::ILike) {
                                // Containment treats LIKE metacharacters as literal.
                                let escaped = text
                                    .replace('!', "!!")
                                    .replace('%', "!%")
                                    .replace('_', "!_");
                                let pattern = match function {
                                    Function::Contains => format!("%{escaped}%"),
                                    Function::StartsWith => format!("{escaped}%"),
                                    Function::EndsWith => format!("%{escaped}"),
                                    _ => unreachable!(),
                                };
                                Ok(haystack.like(LikeExpr::new(pattern).escape('!')))
                            } else if *function == Function::ILike {
                                // A LIKE pattern is passed through without escaping wildcards.
                                if dialect == Dialect::Postgres {
                                    Ok(haystack.binary(postgres_ilike()?, Expr::val(text)))
                                } else {
                                    let lower =
                                        |expr: Expr| Func::cust(Alias::new("LOWER")).arg(expr);
                                    Ok(Expr::expr(lower(haystack))
                                        .binary(BinOper::Like, Expr::expr(lower(Expr::val(text)))))
                                }
                            } else {
                                // A LIKE pattern is passed through without escaping wildcards.
                                Ok(haystack.like(text))
                            }
                        } else {
                            Err("string matching requires a string search value".into())
                        }
                    }
                    _ => Err("SeaORM string matching requires a captured search value".into()),
                }
            }
            Function::Matches => {
                let [haystack, Condition::Value(pattern)] = arguments.as_slice() else {
                    return Err("SeaORM regex matching requires a captured pattern".into());
                };
                let is_text = match haystack {
                    Condition::Value(value) => value.is_string() || value.is_unit(),
                    _ => field_type(cols, haystack)?
                        .is_some_and(|ty| common_type(&ty) == FieldType::String),
                };
                if !is_text {
                    return Err("regex matching requires a text expression".into());
                }
                if !pattern.is_string() && !pattern.is_unit() {
                    return Err("regex matching requires a string pattern".into());
                }
                let haystack = expression(cols, haystack, None, dialect, timezone)?;
                let pattern = if pattern.is_unit() {
                    Value::String(None)
                } else {
                    Value::String(Some(pattern.clone_cast::<String>()))
                };
                match dialect {
                    Dialect::Postgres => Ok(haystack.binary(postgres_regex()?, Expr::val(pattern))),
                    Dialect::MySql => Ok(Func::cust(Alias::new("REGEXP_LIKE"))
                        .arg(haystack)
                        .arg(Expr::val(pattern))
                        .arg(Expr::cust("'c'"))
                        .into()),
                    Dialect::Sqlite => Err("regex matching is not supported on SQLite".into()),
                }
            }
            Function::Coalesce => {
                let argument_type = field_type(cols, condition)?;
                let args = arguments
                    .iter()
                    .map(|arg| {
                        let hint = if matches!(arg, Condition::Value(value) if value.is_unit()) {
                            argument_type.as_ref().or(expected)
                        } else {
                            None
                        };
                        expression(cols, arg, hint, dialect, timezone)
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(Func::coalesce(args).into())
            }
            Function::Concat => {
                if arguments.len() < 2 {
                    return Err("concat requires at least two arguments".into());
                }
                let mut expressions = Vec::with_capacity(arguments.len());
                for argument in arguments {
                    validate_text(cols, argument)?;
                    expressions.push(expression(cols, argument, None, dialect, timezone)?);
                }
                concat(expressions, dialect)
            }
            Function::Trim | Function::Substring | Function::Replace => {
                let (name, valid_arity) = match function {
                    Function::Trim => ("TRIM", arguments.len() == 1),
                    Function::Substring => ("SUBSTR", (2..=3).contains(&arguments.len())),
                    Function::Replace => ("REPLACE", arguments.len() == 3),
                    _ => unreachable!(),
                };
                if !valid_arity {
                    return Err(format!("invalid argument count for {function:?}"));
                }
                validate_text(cols, &arguments[0])?;
                if *function == Function::Replace {
                    validate_text(cols, &arguments[1])?;
                    validate_text(cols, &arguments[2])?;
                } else if *function == Function::Substring {
                    for argument in &arguments[1..] {
                        match argument {
                            Condition::Value(value) if value.is_int() || value.is_unit() => {}
                            Condition::Field(_)
                                if field_type(cols, argument)?
                                    .is_some_and(|ty| common_type(&ty) == FieldType::Integer) => {}
                            _ => return Err("substring indexes must be integers".into()),
                        }
                    }
                }
                let mut call = Func::cust(Alias::new(name));
                for (index, argument) in arguments.iter().enumerate() {
                    let mut argument = expression(cols, argument, None, dialect, timezone)?;
                    if *function == Function::Substring && index > 0 && dialect == Dialect::Postgres
                    {
                        argument = argument.cast_as(Alias::new("integer"));
                    }
                    call = call.arg(argument);
                }
                Ok(call.into())
            }
            Function::Upper | Function::Lower | Function::Length => {
                let [argument] = arguments.as_slice() else {
                    return Err(format!("invalid argument count for {function:?}"));
                };
                if *function == Function::Length
                    && field_type(cols, argument)?
                        .is_some_and(|ty| matches!(ty, ColumnType::Array(_)))
                {
                    if dialect != Dialect::Postgres {
                        return Err("array fields are only supported on PostgreSQL".into());
                    }
                    let argument = expression(cols, argument, None, dialect, timezone)?;
                    return Ok(Func::cust(Alias::new("cardinality")).arg(argument).into());
                }
                validate_text(cols, argument)?;
                let argument = expression(cols, argument, None, dialect, timezone)?;
                Ok(match function {
                    Function::Upper => Func::upper(argument),
                    Function::Lower => Func::lower(argument),
                    Function::Length => Func::char_length(argument),
                    _ => unreachable!(),
                }
                .into())
            }
            Function::Round | Function::Floor | Function::Ceil | Function::Abs | Function::Sign => {
                let valid_arity = if *function == Function::Round {
                    (1..=2).contains(&arguments.len())
                } else {
                    arguments.len() == 1
                };
                if !valid_arity {
                    return Err(format!("invalid argument count for {function:?}"));
                }
                validate_numeric(cols, &arguments[0])?;
                let name = match function {
                    Function::Round => "ROUND",
                    Function::Floor => "FLOOR",
                    Function::Ceil => "CEIL",
                    Function::Abs => "ABS",
                    Function::Sign => "SIGN",
                    _ => unreachable!(),
                };
                let mut value = expression(cols, &arguments[0], None, dialect, timezone)?;
                if *function == Function::Round
                    && arguments.len() == 2
                    && dialect == Dialect::Postgres
                {
                    value = value.cast_as(Alias::new("numeric"));
                }
                // MySQL rounds a binary float to its nearest binary neighbour
                // (2.45 becomes 2.4); decimal arithmetic rounds half away from zero.
                let mysql_round = *function == Function::Round && dialect == Dialect::MySql;
                if mysql_round {
                    value = value.cast_as(Alias::new("DECIMAL(65,30)"));
                }
                let mut call = Func::cust(Alias::new(name)).arg(value);
                if let Some(precision) = arguments.get(1) {
                    validate_integer(cols, precision)?;
                    let mut precision = expression(cols, precision, None, dialect, timezone)?;
                    if dialect == Dialect::Postgres {
                        precision = precision.cast_as(Alias::new("integer"));
                    }
                    call = call.arg(precision);
                }
                if mysql_round {
                    return Ok(Expr::from(call).cast_as(Alias::new("DOUBLE")));
                }
                Ok(call.into())
            }
        },
    }
}

pub(crate) fn sqlite_date_add(date: Expr, amount: Expr, unit: DateUnit, subtract: bool) -> Expr {
    let amount = if subtract {
        Expr::val(0).binary(BinOper::Sub, amount)
    } else {
        amount
    };
    if unit == DateUnit::Day {
        let modifier = amount.binary(BinOper::Custom("||"), Expr::val(" days"));
        return Func::cust(Alias::new("date"))
            .arg(date)
            .arg(modifier)
            .into();
    }
    let inputs = SqlQuery::select()
        .expr_as(date, Alias::new("date_add_value"))
        .expr_as(amount, Alias::new("date_add_amount"))
        .to_owned();
    let date = Expr::col(Alias::new("date_add_value"));
    let amount = Expr::col(Alias::new("date_add_amount"));
    let months = if unit == DateUnit::Year {
        amount.binary(BinOper::Mul, Expr::val(12))
    } else {
        amount
    };
    let shift = months.binary(BinOper::Custom("||"), Expr::val(" months"));
    let first = Expr::from(
        Func::cust(Alias::new("date"))
            .arg(date.clone())
            .arg(Expr::val("start of month"))
            .arg(shift),
    );
    let day = |date| {
        Expr::from(
            Func::cust(Alias::new("strftime"))
                .arg(Expr::val("%d"))
                .arg(date),
        )
        .cast_as(Alias::new("integer"))
    };
    let month = |date| {
        Expr::from(
            Func::cust(Alias::new("strftime"))
                .arg(Expr::val("%m"))
                .arg(date),
        )
    };
    let same_month_after = |days| {
        let later = Func::cust(Alias::new("date"))
            .arg(first.clone())
            .arg(Expr::val(days));
        month(Expr::from(later)).eq(month(first.clone()))
    };
    // Avoid stepping beyond SQLite's maximum date for December 9999.
    let month_length = Expr::case(same_month_after("+30 days"), 31)
        .case(same_month_after("+29 days"), 30)
        .case(same_month_after("+28 days"), 29)
        .finally(28);
    let capped = Expr::from(
        Func::cust(Alias::new("min"))
            .arg(day(date))
            .arg(month_length),
    );
    let modifier = capped
        .binary(BinOper::Sub, Expr::val(1))
        .binary(BinOper::Custom("||"), Expr::val(" days"));
    let result = Func::cust(Alias::new("date")).arg(first).arg(modifier);
    SqlQuery::select()
        .expr(result)
        .from_subquery(inputs, Alias::new("date_add_inputs"))
        .to_owned()
        .into()
}

pub(crate) fn calendar_date_difference(
    left: Expr,
    right: Expr,
    unit: DateUnit,
    dialect: Dialect,
    timestamp: bool,
) -> Result<Expr, String> {
    let order = left.clone().gte(right.clone());
    let early: Expr = Expr::case(order.clone(), right.clone())
        .finally(left.clone())
        .into();
    let late: Expr = Expr::case(order.clone(), left.clone())
        .finally(right.clone())
        .into();
    let part = |date: Expr, name: &str, format: &str| -> Result<Expr, String> {
        let value = match dialect {
            Dialect::Sqlite => {
                let date = if timestamp {
                    Expr::from(
                        Func::cust(Alias::new("substr"))
                            .arg(date)
                            .arg(Expr::val(1))
                            .arg(Expr::val(10)),
                    )
                } else {
                    date
                };
                Func::cust(Alias::new("strftime"))
                    .arg(Expr::val(format))
                    .arg(date)
            }
            Dialect::Postgres => Func::cust(Alias::new("date_part"))
                .arg(Expr::val(name))
                .arg(date.cast_as(Alias::new("timestamp"))),
            Dialect::MySql => Func::cust(Alias::new(name)).arg(date),
        };
        Ok(
            Expr::from(value).cast_as(Alias::new(if dialect == Dialect::MySql {
                "SIGNED"
            } else {
                "integer"
            })),
        )
    };
    let years = part(late.clone(), "year", "%Y")?
        .binary(BinOper::Sub, part(early.clone(), "year", "%Y")?)
        .binary(BinOper::Mul, Expr::val(12));
    let months = years.binary(
        BinOper::Add,
        part(late.clone(), "month", "%m")?
            .binary(BinOper::Sub, part(early.clone(), "month", "%m")?),
    );
    let candidate = match dialect {
        Dialect::Sqlite if timestamp => {
            let date = Func::cust(Alias::new("substr"))
                .arg(early.clone())
                .arg(Expr::val(1))
                .arg(Expr::val(10));
            let time = Func::cust(Alias::new("substr"))
                .arg(early)
                .arg(Expr::val(11));
            sqlite_date_add(date.into(), months.clone(), DateUnit::Month, false)
                .binary(BinOper::Custom("||"), time)
        }
        Dialect::Sqlite => sqlite_date_add(early, months.clone(), DateUnit::Month, false),
        Dialect::Postgres => early.binary(
            BinOper::Add,
            months
                .clone()
                .binary(BinOper::Mul, Expr::cust("INTERVAL '1 month'")),
        ),
        Dialect::MySql => {
            Expr::cust_with_exprs("DATE_ADD(?, INTERVAL ? MONTH)", [early, months.clone()])
        }
    };
    let completed: Expr = Expr::case(
        candidate.gt(late),
        months.clone().binary(BinOper::Sub, Expr::val(1)),
    )
    .finally(months)
    .into();
    let signed: Expr = Expr::case(order, completed.clone())
        .finally(Expr::val(0).binary(BinOper::Sub, completed))
        .into();
    let result = if unit == DateUnit::Year {
        let divide = if dialect == Dialect::MySql {
            BinOper::Custom("DIV")
        } else {
            BinOper::Div
        };
        signed.binary(divide, Expr::val(12))
    } else {
        signed
    };
    Ok(Expr::case(
        left.is_null().or(right.is_null()),
        Expr::val(Value::BigInt(None)),
    )
    .finally(result)
    .into())
}

fn timestamp_argument_type<'a>(
    value: &Condition,
    own_type: Option<&'a ColumnType>,
    other_type: Option<&'a ColumnType>,
) -> Option<&'a ColumnType> {
    fn is_contextual(value: &Condition) -> bool {
        match value {
            Condition::Value(_)
            | Condition::Function {
                function: Function::ParseDateTime | Function::CurrentDateTime,
                ..
            } => true,
            Condition::Function {
                function: Function::DateAdd(_) | Function::DateSubtract(_) | Function::DateTruncate,
                arguments,
            } => arguments.first().is_some_and(is_contextual),
            _ => false,
        }
    }
    if is_contextual(value) && is_timestamp_type(other_type) {
        other_type.or(own_type)
    } else {
        own_type.or(other_type)
    }
}

pub(crate) fn calendar_timestamp_difference(
    cols: &dyn Columns,
    left: &Condition,
    right: &Condition,
    unit: DateUnit,
    left_type: Option<&ColumnType>,
    right_type: Option<&ColumnType>,
    dialect: Dialect,
    timezone: chrono::FixedOffset,
) -> Result<Expr, String> {
    let normalize = |value: &Condition, ty: Option<&ColumnType>| -> Result<Expr, String> {
        let value = expression(
            cols,
            value,
            Some(ty.unwrap_or(&ColumnType::DateTime)),
            dialect,
            timezone,
        )?;
        match dialect {
            Dialect::Sqlite => {
                let (seconds, fraction) = sqlite_timestamp_components(value);
                let date = Func::cust(Alias::new("strftime"))
                    .arg(Expr::val("%Y-%m-%dT%H:%M:%S"))
                    .arg(seconds)
                    .arg(Expr::val("unixepoch"));
                Ok(Expr::from(date)
                    .binary(BinOper::Custom("||"), Expr::val("."))
                    .binary(BinOper::Custom("||"), fraction))
            }
            Dialect::Postgres => {
                if matches!(ty, Some(ColumnType::TimestampWithTimeZone)) {
                    Ok(Func::cust(Alias::new("timezone"))
                        .arg(Expr::val("UTC"))
                        .arg(value)
                        .into())
                } else {
                    Ok(value)
                }
            }
            Dialect::MySql => Ok(value),
        }
    };
    let left_type = timestamp_argument_type(left, left_type, right_type);
    let right_type = timestamp_argument_type(right, right_type, left_type);
    let inputs = SqlQuery::select()
        .expr_as(normalize(left, left_type)?, Alias::new("left_timestamp"))
        .expr_as(normalize(right, right_type)?, Alias::new("right_timestamp"))
        .to_owned();
    let result = calendar_date_difference(
        Expr::col(Alias::new("left_timestamp")),
        Expr::col(Alias::new("right_timestamp")),
        unit,
        dialect,
        true,
    )?;
    let query = SqlQuery::select()
        .expr(result)
        .from_subquery(inputs, Alias::new("calendar_inputs"))
        .to_owned();
    Ok(Expr::from(query))
}

pub(crate) fn timestamp_difference(
    cols: &dyn Columns,
    left: &Condition,
    right: &Condition,
    unit: DateUnit,
    left_type: Option<&ColumnType>,
    right_type: Option<&ColumnType>,
    dialect: Dialect,
    timezone: chrono::FixedOffset,
) -> Result<Expr, String> {
    let left_type = timestamp_argument_type(left, left_type, right_type);
    let right_type = timestamp_argument_type(right, right_type, left_type);
    let mut left = expression(
        cols,
        left,
        Some(left_type.unwrap_or(&ColumnType::DateTime)),
        dialect,
        timezone,
    )?;
    let mut right = expression(
        cols,
        right,
        Some(right_type.unwrap_or(&ColumnType::DateTime)),
        dialect,
        timezone,
    )?;
    let divisor = match unit {
        DateUnit::Day => 86_400,
        DateUnit::Hour => 3_600,
        DateUnit::Minute => 60,
        DateUnit::Second => 1,
        _ => return Err("unsupported timestamp difference unit".into()),
    };
    match dialect {
        Dialect::Sqlite => {
            let inputs = SqlQuery::select()
                .expr_as(left, Alias::new("difference_left"))
                .expr_as(right, Alias::new("difference_right"))
                .to_owned();
            let (left_seconds, left_fraction) =
                sqlite_timestamp_components(Expr::col(Alias::new("difference_left")));
            let (right_seconds, right_fraction) =
                sqlite_timestamp_components(Expr::col(Alias::new("difference_right")));
            let delta = left_seconds.binary(BinOper::Sub, right_seconds);
            let adjusted: Expr = Expr::case(
                delta
                    .clone()
                    .gt(Expr::val(0))
                    .and(left_fraction.clone().lt(right_fraction.clone())),
                delta.clone().binary(BinOper::Sub, Expr::val(1)),
            )
            .case(
                delta
                    .clone()
                    .lt(Expr::val(0))
                    .and(left_fraction.gt(right_fraction)),
                delta.clone().binary(BinOper::Add, Expr::val(1)),
            )
            .finally(delta)
            .into();
            Ok(SqlQuery::select()
                .expr(adjusted.binary(BinOper::Div, Expr::val(divisor)))
                .from_subquery(inputs, Alias::new("difference_inputs"))
                .to_owned()
                .into())
        }
        Dialect::Postgres => {
            let utc = |value| {
                Expr::from(
                    Func::cust(Alias::new("timezone"))
                        .arg(Expr::val("UTC"))
                        .arg(value),
                )
            };
            if matches!(left_type, Some(ColumnType::TimestampWithTimeZone)) {
                left = utc(left);
            }
            if matches!(right_type, Some(ColumnType::TimestampWithTimeZone)) {
                right = utc(right);
            }
            let interval = left.binary(BinOper::Sub, right);
            let seconds = Expr::cust_with_expr("EXTRACT(EPOCH FROM $1)", interval);
            let units = seconds.binary(BinOper::Div, Expr::val(divisor));
            Ok(
                Expr::from(Func::cust(Alias::new("trunc")).arg(units))
                    .cast_as(Alias::new("bigint")),
            )
        }
        Dialect::MySql => {
            let microseconds =
                Expr::cust_with_exprs("TIMESTAMPDIFF(MICROSECOND, ?, ?)", [right, left]);
            // DIV truncates toward zero, matching the other dialects.
            Ok(microseconds.binary(BinOper::Custom("DIV"), Expr::val(divisor * 1_000_000)))
        }
    }
}

pub(crate) fn timestamp_add(
    cols: &dyn Columns,
    date: &Condition,
    amount: &Condition,
    unit: DateUnit,
    subtract: bool,
    date_type: Option<&ColumnType>,
    dialect: Dialect,
    timezone: chrono::FixedOffset,
) -> Result<Expr, String> {
    let mut date = expression(cols, date, date_type, dialect, timezone)?;
    let amount = expression(cols, amount, None, dialect, timezone)?;
    let operation = if subtract { BinOper::Sub } else { BinOper::Add };
    match dialect {
        Dialect::Sqlite => {
            let inputs = SqlQuery::select()
                .expr_as(date, Alias::new("timestamp_add_value"))
                .expr_as(amount, Alias::new("timestamp_add_amount"))
                .to_owned();
            let (seconds, fraction) =
                sqlite_timestamp_components(Expr::col(Alias::new("timestamp_add_value")));
            let amount = Expr::col(Alias::new("timestamp_add_amount"));
            let base = if matches!(unit, DateUnit::Month | DateUnit::Year) {
                let day = Expr::from(
                    Func::cust(Alias::new("strftime"))
                        .arg(Expr::val("%Y-%m-%d"))
                        .arg(seconds.clone())
                        .arg(Expr::val("unixepoch")),
                );
                let clock = Expr::from(
                    Func::cust(Alias::new("strftime"))
                        .arg(Expr::val("T%H:%M:%S"))
                        .arg(seconds)
                        .arg(Expr::val("unixepoch")),
                );
                sqlite_date_add(day, amount, unit, subtract).binary(BinOper::Custom("||"), clock)
            } else {
                let multiplier = match unit {
                    DateUnit::Day => 86_400,
                    DateUnit::Hour => 3_600,
                    DateUnit::Minute => 60,
                    DateUnit::Second => 1,
                    _ => unreachable!(),
                };
                let delta = amount.binary(BinOper::Mul, Expr::val(multiplier));
                let shifted = seconds.binary(operation, delta);
                Func::cust(Alias::new("strftime"))
                    .arg(Expr::val("%Y-%m-%dT%H:%M:%S"))
                    .arg(shifted)
                    .arg(Expr::val("unixepoch"))
                    .into()
            };
            let fractional = Expr::case(fraction.clone().eq(Expr::val("")), Expr::val(""))
                .finally(Expr::val(".").binary(BinOper::Custom("||"), fraction));
            let result = base
                .binary(BinOper::Custom("||"), fractional)
                .binary(BinOper::Custom("||"), Expr::val("Z"));
            Ok(SqlQuery::select()
                .expr(result)
                .from_subquery(inputs, Alias::new("timestamp_add_inputs"))
                .to_owned()
                .into())
        }
        Dialect::Postgres => {
            let interval = match unit {
                DateUnit::Year => "INTERVAL '1 year'",
                DateUnit::Month => "INTERVAL '1 month'",
                DateUnit::Day => "INTERVAL '1 day'",
                DateUnit::Hour => "INTERVAL '1 hour'",
                DateUnit::Minute => "INTERVAL '1 minute'",
                DateUnit::Second => "INTERVAL '1 second'",
            };
            let offset = matches!(date_type, Some(ColumnType::TimestampWithTimeZone));
            if offset {
                date = Func::cust(Alias::new("timezone"))
                    .arg(Expr::val("UTC"))
                    .arg(date)
                    .into();
            }
            let shifted = date.binary(
                operation,
                amount
                    .cast_as(Alias::new("integer"))
                    .binary(BinOper::Mul, Expr::cust(interval)),
            );
            Ok(if offset {
                Func::cust(Alias::new("timezone"))
                    .arg(Expr::val("UTC"))
                    .arg(shifted)
                    .into()
            } else {
                shifted
            })
        }
        Dialect::MySql => Ok(mysql_date_add(date, amount, unit, subtract)),
    }
}

pub(crate) fn is_timestamp_type(ty: Option<&ColumnType>) -> bool {
    matches!(
        ty,
        Some(ColumnType::DateTime | ColumnType::Timestamp | ColumnType::TimestampWithTimeZone)
    )
}

pub(crate) fn sqlite_timestamp_parameter(
    value: &Dynamic,
    expected: Option<&ColumnType>,
    timezone: chrono::FixedOffset,
) -> Result<Expr, String> {
    if value.is_unit() {
        return Ok(Expr::val(Value::String(None)));
    }
    if !value.is_string() {
        return Err("expected an ISO date/time string".into());
    }
    let timezone = if matches!(expected, Some(ColumnType::DateTime | ColumnType::Timestamp)) {
        utc()
    } else {
        timezone
    };
    let (datetime, _) = parse_iso_datetime(&value.clone_cast::<String>(), timezone)?;
    let timestamp = datetime.and_utc();
    let seconds = timestamp.timestamp();
    let fraction = format!("{:09}", timestamp.timestamp_subsec_nanos());
    let prefix = if seconds < 0 {
        format!("0{:019}", seconds - i64::MIN)
    } else {
        format!("1{seconds:019}")
    };
    Ok(Expr::val(format!(
        "{prefix}.{}",
        fraction.trim_end_matches('0')
    )))
}

pub(crate) fn sqlite_timestamp_operand(
    cols: &dyn Columns,
    condition: &Condition,
    expected: Option<&ColumnType>,
    timezone: chrono::FixedOffset,
) -> Result<Expr, String> {
    match condition {
        Condition::Value(value) => sqlite_timestamp_parameter(value, expected, timezone),
        Condition::Function {
            function: Function::ParseDateTime,
            arguments,
        } => match arguments.as_slice() {
            [Condition::Value(value)] => sqlite_timestamp_parameter(value, expected, timezone),
            _ => Err("datetime requires a captured ISO date/time string".into()),
        },
        _ => Ok(sqlite_timestamp_key(expression(
            cols,
            condition,
            expected,
            Dialect::Sqlite,
            timezone,
        )?)),
    }
}

pub(crate) fn sqlite_timestamp_seconds(value: Expr) -> Expr {
    let input = SqlQuery::select()
        .expr_as(value, Alias::new("timestamp_seconds_value"))
        .to_owned();
    let (seconds, _) =
        sqlite_timestamp_components(Expr::col(Alias::new("timestamp_seconds_value")));
    SqlQuery::select()
        .expr(seconds)
        .from_subquery(input, Alias::new("timestamp_seconds_input"))
        .to_owned()
        .into()
}

pub(crate) fn sqlite_timestamp_components(value: Expr) -> (Expr, Expr) {
    let call = |name: &str, arguments: Vec<Expr>| {
        let mut function = Func::cust(Alias::new(name));
        for argument in arguments {
            function = function.arg(argument);
        }
        Expr::from(function)
    };
    let substring = |start, length| {
        call(
            "substr",
            vec![value.clone(), Expr::val(start), Expr::val(length)],
        )
    };
    let integer = call("typeof", vec![value.clone()]).eq(Expr::val("integer"));
    let utc_suffix = substring(-1, 1).eq(Expr::val("Z"));
    let offset_suffix = call("length", vec![value.clone()])
        .gt(Expr::val(16))
        .and(substring(-6, 1).is_in([Expr::val("+"), Expr::val("-")]));
    let suffix = Expr::case(utc_suffix.clone(), Expr::val("Z"))
        .case(offset_suffix.clone(), substring(-6, 6))
        .finally(Expr::val(""));
    let suffix_length = Expr::case(utc_suffix, Expr::val(1))
        .case(offset_suffix, Expr::val(6))
        .finally(Expr::val(0));
    let base: Expr = Expr::case(
        call("length", vec![value.clone()]).eq(Expr::val(10)),
        value
            .clone()
            .binary(BinOper::Custom("||"), Expr::val(" 00:00:00")),
    )
    .case(substring(17, 1).eq(Expr::val(":")), substring(1, 19))
    .finally(substring(1, 16).binary(BinOper::Custom("||"), Expr::val(":00")))
    .into();
    let seconds: Expr = Expr::case(integer.clone(), value.clone())
        .finally(
            call(
                "strftime",
                vec![Expr::val("%s"), base.binary(BinOper::Custom("||"), suffix)],
            )
            .cast_as(Alias::new("bigint")),
        )
        .into();
    let fraction_length = call("length", vec![value.clone()])
        .binary(BinOper::Sub, Expr::val(20))
        .binary(BinOper::Sub, suffix_length);
    let fraction = Expr::case(
        substring(20, 1).eq(Expr::val(".")),
        call(
            "substr",
            vec![value.clone(), Expr::val(21), fraction_length],
        ),
    )
    .finally(Expr::val(""));
    let fraction = call("rtrim", vec![fraction.into(), Expr::val("0")]);
    (seconds, fraction)
}

pub(crate) fn sqlite_timestamp_key(value: Expr) -> Expr {
    let input = SqlQuery::select()
        .expr_as(value, Alias::new("timestamp_key_value"))
        .to_owned();
    let (seconds, fraction) =
        sqlite_timestamp_components(Expr::col(Alias::new("timestamp_key_value")));
    let printf = |value| {
        Expr::from(
            Func::cust(Alias::new("printf"))
                .arg(Expr::val("%019d"))
                .arg(value),
        )
    };
    let negative = Expr::val("0").binary(
        BinOper::Custom("||"),
        printf(seconds.clone().binary(BinOper::Sub, Expr::val(i64::MIN))),
    );
    let positive = Expr::val("1").binary(BinOper::Custom("||"), printf(seconds.clone()));
    let prefix: Expr = Expr::case(seconds.clone().lt(Expr::val(0)), negative)
        .finally(positive)
        .into();
    let key = prefix
        .binary(BinOper::Custom("||"), Expr::val("."))
        .binary(BinOper::Custom("||"), fraction);
    let result = Expr::case(seconds.is_null(), Expr::val(Value::String(None))).finally(key);
    SqlQuery::select()
        .expr(result)
        .from_subquery(input, Alias::new("timestamp_key_input"))
        .to_owned()
        .into()
}

pub(crate) fn mysql_date_add(date: Expr, amount: Expr, unit: DateUnit, subtract: bool) -> Expr {
    let unit = match unit {
        DateUnit::Year => "YEAR",
        DateUnit::Month => "MONTH",
        DateUnit::Day => "DAY",
        DateUnit::Hour => "HOUR",
        DateUnit::Minute => "MINUTE",
        DateUnit::Second => "SECOND",
    };
    let function = if subtract { "DATE_SUB" } else { "DATE_ADD" };
    Expr::cust_with_exprs(format!("{function}(?, INTERVAL ? {unit})"), [date, amount])
}

pub(crate) fn mysql_date_format(format: &str, is_datetime: bool) -> Result<String, String> {
    let mut result = String::new();
    let mut chars = format.chars();
    while let Some(ch) = chars.next() {
        if ch != '%' {
            if ch.is_control() {
                return Err("date format contains an unsupported literal character".into());
            }
            result.push(ch);
            continue;
        }
        let token = chars.next().ok_or("incomplete date format directive")?;
        result.push_str(match token {
            '%' => "%%",
            'Y' => "%Y",
            'm' => "%m",
            'd' => "%d",
            'H' if is_datetime => "%H",
            'M' if is_datetime => "%i",
            'S' if is_datetime => "%S",
            _ => return Err(format!("unsupported date format directive `%{token}`")),
        });
    }
    Ok(result)
}

pub(crate) fn postgres_date_format(format: &str, is_datetime: bool) -> Result<String, String> {
    let mut result = String::new();
    let mut literal = String::new();
    let mut chars = format.chars();
    while let Some(ch) = chars.next() {
        if ch != '%' {
            if matches!(ch, '"' | '\\') || ch.is_control() {
                return Err("date format contains an unsupported literal character".into());
            }
            literal.push(ch);
            continue;
        }
        let token = chars.next().ok_or("incomplete date format directive")?;
        if token == '%' {
            literal.push('%');
            continue;
        }
        let translated = match token {
            'Y' => "YYYY",
            'm' => "MM",
            'd' => "DD",
            'H' if is_datetime => "HH24",
            'M' if is_datetime => "MI",
            'S' if is_datetime => "SS",
            _ => return Err(format!("unsupported date format directive `%{token}`")),
        };
        if !literal.is_empty() {
            result.push('"');
            result.push_str(&literal);
            result.push('"');
            literal.clear();
        }
        result.push_str(translated);
    }
    if !literal.is_empty() {
        result.push('"');
        result.push_str(&literal);
        result.push('"');
    }
    Ok(result)
}

// Check values against the native type before binding, including integer range.
// When no field supplies a type, retain a supported Rhai scalar's own type.
pub(crate) fn sql_value(
    value: &Dynamic,
    expected: Option<&ColumnType>,
    timezone: chrono::FixedOffset,
) -> Result<Value, String> {
    macro_rules! integer {
        ($ty:ty, $variant:ident) => {{
            let number = value.as_int().map_err(|_| "expected an integer")?;
            Value::$variant(Some(
                <$ty>::try_from(number).map_err(|_| "integer out of range")?,
            ))
        }};
    }
    if value.is_unit() {
        // A bound NULL keeps normal SQL comparison semantics; only an explicit
        // unit literal equality is translated into IS NULL by the front end.
        return match expected {
            Some(ColumnType::Boolean) => Ok(Value::Bool(None)),
            Some(ColumnType::TinyInteger) => Ok(Value::TinyInt(None)),
            Some(ColumnType::SmallInteger) => Ok(Value::SmallInt(None)),
            Some(ColumnType::Integer) => Ok(Value::Int(None)),
            Some(ColumnType::BigInteger) => Ok(Value::BigInt(None)),
            Some(ColumnType::TinyUnsigned) => Ok(Value::TinyUnsigned(None)),
            Some(ColumnType::SmallUnsigned) => Ok(Value::SmallUnsigned(None)),
            Some(ColumnType::Unsigned) => Ok(Value::Unsigned(None)),
            Some(ColumnType::BigUnsigned) => Ok(Value::BigUnsigned(None)),
            Some(ColumnType::Float) => Ok(Value::Float(None)),
            Some(ColumnType::Double) => Ok(Value::Double(None)),
            #[cfg(feature = "db-decimal")]
            Some(ColumnType::Decimal(_)) => Ok(Value::Decimal(None)),
            #[cfg(all(feature = "db-big-decimal", not(feature = "db-decimal")))]
            Some(ColumnType::Decimal(_)) => Ok(Value::BigDecimal(None)),
            #[cfg(feature = "db-uuid")]
            Some(ColumnType::Uuid) => Ok(Value::Uuid(None)),
            Some(ColumnType::Date) => Ok(Value::ChronoDate(None)),
            Some(ColumnType::DateTime | ColumnType::Timestamp) => Ok(Value::ChronoDateTime(None)),
            Some(ColumnType::TimestampWithTimeZone) => Ok(Value::ChronoDateTimeWithTimeZone(None)),
            Some(ColumnType::Char(_) | ColumnType::String(_) | ColumnType::Text) => {
                Ok(Value::String(None))
            }
            Some(ColumnType::Json | ColumnType::JsonBinary) => Ok(Value::Json(None)),
            Some(ColumnType::Array(element)) => Ok(Value::Array(array_type(element)?, None)),
            None => Ok(Value::String(None)),
            _ => Err("unsupported null parameter type".into()),
        };
    }
    Ok(match expected {
        Some(ColumnType::Boolean) => {
            Value::Bool(Some(value.as_bool().map_err(|_| "expected a boolean")?))
        }
        Some(ColumnType::TinyInteger) => integer!(i8, TinyInt),
        Some(ColumnType::SmallInteger) => integer!(i16, SmallInt),
        Some(ColumnType::Integer) => integer!(i32, Int),
        Some(ColumnType::BigInteger) => integer!(i64, BigInt),
        Some(ColumnType::TinyUnsigned) => integer!(u8, TinyUnsigned),
        Some(ColumnType::SmallUnsigned) => integer!(u16, SmallUnsigned),
        Some(ColumnType::Unsigned) => integer!(u32, Unsigned),
        Some(ColumnType::BigUnsigned) => integer!(u64, BigUnsigned),
        Some(ColumnType::Float) => {
            let number = value.as_float().map_err(|_| "expected a float")?;
            let converted = number as f32;
            if number.is_finite() && !converted.is_finite() {
                return Err("float out of range".into());
            }
            Value::Float(Some(converted))
        }
        Some(ColumnType::Double) => {
            Value::Double(Some(value.as_float().map_err(|_| "expected a float")?))
        }
        #[cfg(any(feature = "db-decimal", feature = "db-big-decimal"))]
        Some(ColumnType::Decimal(_)) => decimal_value(value)?,
        #[cfg(feature = "db-uuid")]
        Some(ColumnType::Uuid) => {
            if !value.is_string() {
                return Err("expected a UUID string".into());
            }
            Value::Uuid(Some(
                uuid::Uuid::parse_str(&value.clone_cast::<String>())
                    .map_err(|_| "invalid UUID".to_owned())?,
            ))
        }
        Some(ColumnType::Date) => {
            if !value.is_string() {
                return Err("expected an ISO date string".into());
            }
            let text = value.clone_cast::<String>();
            let bytes = text.as_bytes();
            if bytes.len() != 10
                || bytes[4] != b'-'
                || bytes[7] != b'-'
                || !bytes
                    .iter()
                    .enumerate()
                    .all(|(index, byte)| index == 4 || index == 7 || byte.is_ascii_digit())
            {
                return Err("expected an ISO date in YYYY-MM-DD format".into());
            }
            let date = NaiveDate::parse_from_str(&text, "%Y-%m-%d")
                .map_err(|_| "invalid ISO date".to_owned())?;
            Value::ChronoDate(Some(date))
        }
        Some(ColumnType::DateTime | ColumnType::Timestamp) => {
            if !value.is_string() {
                return Err("expected an ISO date/time string".into());
            }
            let text = value.clone_cast::<String>();
            let (datetime, _) = parse_iso_datetime(&text, utc())?;
            Value::ChronoDateTime(Some(datetime))
        }
        Some(ColumnType::TimestampWithTimeZone) => {
            if !value.is_string() {
                return Err("expected an ISO date/time string".into());
            }
            let text = value.clone_cast::<String>();
            let (_, datetime) = parse_iso_datetime(&text, timezone)?;
            Value::ChronoDateTimeWithTimeZone(Some(datetime))
        }
        Some(ColumnType::Char(_) | ColumnType::String(_) | ColumnType::Text)
            if value.is_string() =>
        {
            Value::String(Some(value.clone_cast::<String>()))
        }
        Some(ColumnType::Json | ColumnType::JsonBinary) => {
            if !value.is_string() {
                return Err("expected a JSON string".into());
            }
            let json = serde_json::from_str::<serde_json::Value>(&value.clone_cast::<String>())
                .map_err(|error| format!("invalid JSON: {error}"))?;
            Value::Json(Some(Box::new(json)))
        }
        Some(ColumnType::Array(element)) => {
            let items = value
                .clone()
                .try_cast::<rhai::Array>()
                .ok_or("expected an array")?;
            let mut values = Vec::with_capacity(items.len());
            for item in &items {
                if item.is_unit() {
                    return Err("database arrays cannot contain ()".into());
                }
                values.push(sql_value(item, Some(element), timezone)?);
            }
            Value::Array(array_type(element)?, Some(Box::new(values)))
        }
        Some(ty) => return Err(format!("unsupported value for database field type {ty:?}")),
        None if value.is_string() => Value::String(Some(value.clone_cast::<String>())),
        None if value.is_bool() => {
            Value::Bool(Some(value.as_bool().map_err(|_| "expected a boolean")?))
        }
        None if value.is_int() => {
            Value::BigInt(Some(value.as_int().map_err(|_| "expected an integer")?))
        }
        None if value.is_float() => {
            Value::Double(Some(value.as_float().map_err(|_| "expected a float")?))
        }
        None => {
            return Err(format!(
                "unsupported database value type `{}`",
                value.type_name()
            ))
        }
    })
}

/// Convert a Rhai decimal (or an integer or float) to a database decimal value.
#[cfg(any(feature = "db-decimal", feature = "db-big-decimal"))]
fn decimal_value(value: &Dynamic) -> Result<Value, String> {
    let decimal = if let Some(decimal) = value.clone().try_cast::<rust_decimal::Decimal>() {
        decimal
    } else if let Ok(number) = value.as_int() {
        rust_decimal::Decimal::from(number)
    } else if let Ok(number) = value.as_float() {
        rust_decimal::Decimal::try_from(number).map_err(|_| "float out of decimal range")?
    } else {
        return Err("expected a decimal".into());
    };
    #[cfg(feature = "db-decimal")]
    {
        Ok(Value::Decimal(Some(decimal)))
    }
    #[cfg(all(feature = "db-big-decimal", not(feature = "db-decimal")))]
    {
        Ok(Value::BigDecimal(Some(Box::new(big_decimal(decimal)))))
    }
}

/// Convert a Rhai decimal to a `BigDecimal` without losing precision.
#[cfg(feature = "db-big-decimal")]
pub(crate) fn big_decimal(decimal: rust_decimal::Decimal) -> bigdecimal::BigDecimal {
    decimal
        .to_string()
        .parse()
        .expect("a decimal's text is a valid BigDecimal")
}

/// Convert a `BigDecimal` to a Rhai decimal, rejecting values it cannot hold exactly.
#[cfg(feature = "db-big-decimal")]
pub(crate) fn rhai_decimal(
    value: &bigdecimal::BigDecimal,
) -> Result<rust_decimal::Decimal, String> {
    rust_decimal::Decimal::from_str_exact(&value.normalized().to_plain_string())
        .map_err(|_| "decimal out of Rhai range".to_owned())
}

/// Whether a column type can be exchanged with scripts by the adapters.
pub(crate) fn is_supported_result(column: &ColumnType) -> bool {
    match column {
        ColumnType::Decimal(_) => cfg!(any(feature = "db-decimal", feature = "db-big-decimal")),
        ColumnType::Uuid => cfg!(feature = "db-uuid"),
        ty => matches!(
            common_type(ty),
            FieldType::Boolean
                | FieldType::Integer
                | FieldType::Float
                | FieldType::String
                | FieldType::Date
                | FieldType::DateTime
                | FieldType::DateTimeWithOffset
                | FieldType::Json
        ),
    }
}

/// The element type of a supported array column.
fn array_type(element: &ColumnType) -> Result<ArrayType, String> {
    Ok(match element {
        ColumnType::Boolean => ArrayType::Bool,
        ColumnType::TinyInteger => ArrayType::TinyInt,
        ColumnType::SmallInteger => ArrayType::SmallInt,
        ColumnType::Integer => ArrayType::Int,
        ColumnType::BigInteger => ArrayType::BigInt,
        ColumnType::Float => ArrayType::Float,
        ColumnType::Double => ArrayType::Double,
        ColumnType::Char(_) | ColumnType::String(_) | ColumnType::Text => ArrayType::String,
        _ => return Err(format!("unsupported array element type {element:?}")),
    })
}

/// Whether an array column's element type is supported.
pub(crate) fn is_supported_array(column: &ColumnType) -> bool {
    matches!(column, ColumnType::Array(element) if array_type(element).is_ok())
}

pub(crate) fn parse_iso_datetime(
    value: &str,
    timezone: chrono::FixedOffset,
) -> Result<(NaiveDateTime, DateTime<FixedOffset>), String> {
    if let Some((_, fraction)) = value.split_once('.') {
        let digits: String = fraction.chars().take_while(char::is_ascii_digit).collect();
        if digits.len() > 9 && digits.as_bytes()[9..].iter().any(|digit| *digit != b'0') {
            return Err("date/time precision exceeds nanoseconds".into());
        }
    }
    let naive_utc = if let Ok(datetime) = DateTime::<FixedOffset>::parse_from_rfc3339(value) {
        datetime.naive_utc()
    } else {
        let local = NaiveDateTime::parse_from_str(value, "%Y-%m-%dT%H:%M:%S%.f")
            .or_else(|_| NaiveDateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S%.f"))
            .map_err(|_| "expected a valid ISO 8601 date/time".to_owned())?;
        local
            .checked_sub_signed(chrono::Duration::seconds(i64::from(
                timezone.local_minus_utc(),
            )))
            .ok_or("date/time is out of range after applying the UTC offset")?
    };
    if naive_utc.and_utc().timestamp_subsec_nanos() >= 1_000_000_000 {
        return Err("leap-second date/time values are unsupported".into());
    }
    let utc_text = format!("{}Z", naive_utc.format("%Y-%m-%dT%H:%M:%S%.f"));
    let utc_with_offset = DateTime::<FixedOffset>::parse_from_rfc3339(&utc_text)
        .map_err(|_| "invalid ISO 8601 date/time".to_owned())?;
    Ok((naive_utc, utc_with_offset))
}

/// Reject timezone-bearing values on writes to a timezone-free timestamp.
pub(crate) fn validate_naive_timestamp_write(
    cols: &dyn Columns,
    value: &Condition,
    expected: &ColumnType,
) -> Result<(), String> {
    if !matches!(expected, ColumnType::DateTime | ColumnType::Timestamp) {
        return Ok(());
    }
    match value {
        Condition::Value(value) if value.is_string() => {
            if DateTime::parse_from_rfc3339(&value.clone_cast::<String>()).is_ok() {
                return Err("timestamp without time zone cannot accept an offset".into());
            }
        }
        Condition::Field(name) => {
            if matches!(cols.column_type(name)?, ColumnType::TimestampWithTimeZone) {
                return Err("timestamp without time zone cannot accept an offset".into());
            }
        }
        Condition::Case {
            branches,
            otherwise,
        } => {
            for value in branches
                .iter()
                .map(|(_, value)| value)
                .chain(otherwise.as_deref())
            {
                validate_naive_timestamp_write(cols, value, expected)?;
            }
        }
        Condition::Function {
            function: Function::Coalesce | Function::ParseDateTime,
            arguments,
        } => {
            for value in arguments {
                validate_naive_timestamp_write(cols, value, expected)?;
            }
        }
        Condition::Function {
            function: Function::DateAdd(_) | Function::DateSubtract(_) | Function::DateTruncate,
            arguments,
        } => {
            if let Some(value) = arguments.first() {
                validate_naive_timestamp_write(cols, value, expected)?;
            }
        }
        _ => {}
    }
    Ok(())
}

pub(crate) fn utc() -> FixedOffset {
    FixedOffset::east_opt(0).expect("zero is a valid offset")
}

pub(crate) fn utc_offset(minutes: i32) -> Result<FixedOffset, String> {
    minutes
        .checked_mul(60)
        .and_then(FixedOffset::east_opt)
        .ok_or_else(|| format!("UTC offset {minutes} minutes must be between -1439 and 1439"))
}

/// Convert a scalar database value to a detached Rhai value. Nullable values
/// become unit, and unsigned values must fit Rhai's integer.
pub(crate) fn value_to_dynamic(value: Value, name: &str) -> Result<Dynamic, String> {
    Ok(match value {
        Value::Bool(value) => value.map(Dynamic::from).unwrap_or(Dynamic::UNIT),
        Value::TinyInt(value) => value
            .map(|v| Dynamic::from(i64::from(v)))
            .unwrap_or(Dynamic::UNIT),
        Value::SmallInt(value) => value
            .map(|v| Dynamic::from(i64::from(v)))
            .unwrap_or(Dynamic::UNIT),
        Value::Int(value) => value
            .map(|v| Dynamic::from(i64::from(v)))
            .unwrap_or(Dynamic::UNIT),
        Value::BigInt(value) => value.map(Dynamic::from).unwrap_or(Dynamic::UNIT),
        Value::TinyUnsigned(value) => value
            .map(|v| Dynamic::from(i64::from(v)))
            .unwrap_or(Dynamic::UNIT),
        Value::SmallUnsigned(value) => value
            .map(|v| Dynamic::from(i64::from(v)))
            .unwrap_or(Dynamic::UNIT),
        Value::Unsigned(value) => value
            .map(|v| Dynamic::from(i64::from(v)))
            .unwrap_or(Dynamic::UNIT),
        Value::BigUnsigned(Some(value)) => {
            Dynamic::from(i64::try_from(value).map_err(|_| "integer out of Rhai range")?)
        }
        Value::BigUnsigned(None) => Dynamic::UNIT,
        Value::Float(value) => value
            .map(|v| Dynamic::from(f64::from(v)))
            .unwrap_or(Dynamic::UNIT),
        Value::Double(value) => value.map(Dynamic::from).unwrap_or(Dynamic::UNIT),
        Value::String(value) => value.map(Dynamic::from).unwrap_or(Dynamic::UNIT),
        Value::ChronoDate(value) => value
            .map(|date| Dynamic::from(date.format("%Y-%m-%d").to_string()))
            .unwrap_or(Dynamic::UNIT),
        Value::ChronoDateTime(value) => value
            .map(|datetime| Dynamic::from(datetime.format("%Y-%m-%dT%H:%M:%S%.f").to_string()))
            .unwrap_or(Dynamic::UNIT),
        Value::ChronoDateTimeWithTimeZone(value) => value
            .map(|datetime| Dynamic::from(datetime.to_rfc3339()))
            .unwrap_or(Dynamic::UNIT),
        Value::Char(value) => value.map(Dynamic::from).unwrap_or(Dynamic::UNIT),
        #[cfg(feature = "db-uuid")]
        Value::Uuid(value) => value
            .map(|uuid| Dynamic::from(uuid.to_string()))
            .unwrap_or(Dynamic::UNIT),
        #[cfg(feature = "db-decimal")]
        Value::Decimal(value) => value.map(Dynamic::from).unwrap_or(Dynamic::UNIT),
        #[cfg(feature = "db-big-decimal")]
        Value::BigDecimal(value) => match value {
            Some(value) => Dynamic::from(rhai_decimal(&value)?),
            None => Dynamic::UNIT,
        },
        Value::Json(value) => value
            .map(|json| Dynamic::from(json.to_string()))
            .unwrap_or(Dynamic::UNIT),
        Value::Array(_, Some(values)) => Dynamic::from_array(
            values
                .into_iter()
                .map(|item| value_to_dynamic(item, name))
                .collect::<Result<_, _>>()?,
        ),
        Value::Array(_, None) => Dynamic::UNIT,
        _ => return Err(format!("unsupported value in field `{name}`")),
    })
}

#[cfg(all(test, feature = "db-big-decimal"))]
mod decimal_tests {
    use super::*;

    #[test]
    fn big_decimal_conversion_is_exact() {
        let value = "1.00000000000000000000000000000000000"
            .parse::<bigdecimal::BigDecimal>()
            .unwrap();
        assert_eq!(rhai_decimal(&value).unwrap(), rust_decimal::Decimal::ONE);

        for value in [
            "0.00000000000000000000000000001",
            "999999999999999999999999999999",
        ] {
            assert!(rhai_decimal(&value.parse().unwrap()).is_err());
        }
    }

    #[test]
    fn big_decimal_parameters_use_big_decimal_values() {
        let decimal = Dynamic::from(rust_decimal::Decimal::new(125, 1));
        assert!(matches!(
            sql_value(&decimal, Some(&ColumnType::Decimal(None)), utc()).unwrap(),
            Value::BigDecimal(Some(value)) if *value == "12.5".parse::<bigdecimal::BigDecimal>().unwrap()
        ));
        assert!(matches!(
            sql_value(&Dynamic::UNIT, Some(&ColumnType::Decimal(None)), utc()).unwrap(),
            Value::BigDecimal(None)
        ));
    }
}
