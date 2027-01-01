use std::io::Write;
use std::sync::{Arc, Mutex};

use rhai_db_interop::rhai::{Dynamic, Engine, EvalAltResult, Map, Module, Scope};
use rhai_db_interop::{
    self as db, AssignmentOp, Backend, Condition, DateUnit, Field, FieldInfo, FieldType, Function,
    Model, Mutation, MutationResult, Operator, Read, ReadResult,
};

#[derive(Default)]
struct TestBackend {
    // Recording only accepted requests lets tests verify pre-read failures.
    requests: Mutex<Vec<(String, Read)>>,
    mutations: Mutex<Vec<Mutation>>,
}

impl Backend for TestBackend {
    fn model(&self, name: &str) -> Result<Model, Box<EvalAltResult>> {
        let keys: Vec<String> = match name {
            "users" => vec!["id".into()],
            "orders" => vec!["account".into(), "id".into()],
            "wide" => (0..20).map(|i| format!("key{i}")).collect(),
            _ => return Err(format!("unknown model `{name}`").into()),
        };
        let mut fields: Vec<_> = [
            "id",
            "age",
            "active",
            "account",
            "name",
            "created_at",
            "asc",
            "desc",
            "describe",
        ]
        .into_iter()
        .map(|name| Field {
            name: name.to_owned(),
            field_type: match name {
                "id" | "age" => FieldType::Integer,
                "active" | "describe" => FieldType::Boolean,
                "account" | "name" => FieldType::String,
                "created_at" => FieldType::DateTime,
                _ => FieldType::Other,
            },
        })
        .collect();
        if name == "wide" {
            fields.extend(keys.iter().map(|name| Field {
                name: name.clone(),
                field_type: FieldType::Integer,
            }));
            fields.extend((0..70).map(|i| Field {
                name: format!("field{i}"),
                field_type: FieldType::Integer,
            }));
        }
        Ok(Model {
            fields,
            key_fields: keys,
        })
    }

    fn read(
        &self,
        model: &str,
        read: Read,
        _max_rows: usize,
    ) -> Result<ReadResult, Box<EvalAltResult>> {
        if let Read::Key(key) = &read {
            let valid = match model {
                "users" => key[0].is_int() || key[0].is_string(),
                "orders" => key[0].is_string() && key[1].is_int(),
                "wide" => key.iter().all(Dynamic::is_int),
                _ => false,
            };
            if !valid {
                return Err("invalid key type".into());
            }
            if model == "users" && key[0].as_int().ok() == Some(999) {
                return Err("backend unavailable".into());
            }
        }
        let is_filter = matches!(read, Read::Filter(_) | Read::Selection(_));
        self.requests.lock().unwrap().push((model.to_owned(), read));
        let mut record = Map::new();
        record.insert("email".into(), "matched".into());
        record.insert("status".into(), "ready".into());
        Ok(if is_filter {
            ReadResult::Records(vec![record])
        } else {
            ReadResult::Record(record)
        })
    }

    fn mutate(
        &self,
        _model: &str,
        mutation: Mutation,
    ) -> Result<MutationResult, Box<EvalAltResult>> {
        let result = if matches!(mutation, Mutation::Insert { .. }) {
            MutationResult::Record(Map::new())
        } else {
            MutationResult::Count(1)
        };
        self.mutations.lock().unwrap().push(mutation);
        Ok(result)
    }
}

fn setup() -> (Engine, Arc<TestBackend>) {
    let mut engine = Engine::new();
    let backend = Arc::new(TestBackend::default());
    db::register(&mut engine, backend.clone()).unwrap();
    (engine, backend)
}

#[test]
fn model_enumeration_is_explicitly_unsupported_by_default() {
    let backend = Arc::new(TestBackend::default());
    assert!(backend.model_names().is_err());
    let guarded = db::guard_mutations(backend, |_, _| Ok(()));
    assert!(guarded.model_names().is_err());
}

#[test]
fn describe_prints_visible_metadata_without_reading_records() {
    struct Restricted;
    impl Backend for Restricted {
        fn model(&self, name: &str) -> Result<Model, Box<EvalAltResult>> {
            let mut model = TestBackend::default().model(name)?;
            model.fields.retain(|field| field.name == "id");
            Ok(model)
        }
        fn describe(&self, _: &str) -> Result<Vec<FieldInfo>, Box<EvalAltResult>> {
            Ok(vec![
                FieldInfo {
                    name: "id".into(),
                    nullable: Some(false),
                    has_default: Some(false),
                    generated: None,
                    insert_required: Some(true),
                },
                FieldInfo {
                    name: "secret".into(),
                    nullable: None,
                    has_default: None,
                    generated: None,
                    insert_required: None,
                },
            ])
        }
        fn read(&self, _: &str, _: Read, _: usize) -> Result<ReadResult, Box<EvalAltResult>> {
            panic!("describe must not read records")
        }
    }

    let output = Arc::new(Mutex::new(Vec::new()));
    let printed = output.clone();
    let mut engine = Engine::new();
    engine.on_print(move |text| printed.lock().unwrap().push(text.to_owned()));
    db::register_read_only(&mut engine, Arc::new(Restricted)).unwrap();
    assert!(engine.eval::<Dynamic>("@users describe").unwrap().is_unit());
    let output = output.lock().unwrap();
    assert_eq!(output.len(), 1);
    assert!(output[0].contains("Field | Info"));
    assert!(
        output[0].contains("id    | int, primary key 1, not null, no default, required on insert")
    );
    assert!(!output[0].contains("secret"));
    assert!(!output[0].contains("name"));
}

#[test]
fn describe_default_metadata_has_ordered_keys_and_unknown_properties() {
    let (mut engine, backend) = setup();
    let output = Arc::new(Mutex::new(Vec::new()));
    let printed = output.clone();
    engine.on_print(move |text| printed.lock().unwrap().push(text.to_owned()));
    engine.run("@orders describe").unwrap();
    assert!(engine.run("@missing describe").is_err());
    assert!(backend.requests.lock().unwrap().is_empty());
    assert_eq!(engine.eval::<i64>("let describe = 2; describe").unwrap(), 2);
    engine.run("@users where describe").unwrap();
    let output = output.lock().unwrap();
    assert_eq!(output.len(), 1);
    assert!(output[0].contains("account    | string, primary key 1"));
    assert!(output[0].contains("id         | int, primary key 2"));
    assert!(!output[0].contains("nullable"));
    assert!(!output[0].contains("not null"));
    assert_eq!(backend.requests.lock().unwrap().len(), 1);
}

#[test]
fn unsupported_transactions_fail_without_running_the_block() {
    let (engine, backend) = setup();
    assert!(engine.run("@>begin").is_err());
    assert!(engine
        .run("@>transaction { @users[42] do update age = 1; }")
        .is_err());
    assert!(backend.mutations.lock().unwrap().is_empty());
}

#[test]
fn read_only_registration_rejects_all_writes_without_affecting_other_engines() {
    let backend = Arc::new(TestBackend::default());
    let mut read_only = Engine::new();
    db::register_read_only(&mut read_only, backend.clone()).unwrap();
    let mut writable = Engine::new();
    db::register(&mut writable, backend.clone()).unwrap();

    read_only.run("@users[42]").unwrap();
    read_only.run("@users::new").unwrap();
    for script in [
        "@users do insert age = 1",
        "@users[42] do insert age = 1",
        "@users[42] do update age = 1",
        "@users where active do update age = 1",
        "@users::all do update age = 1",
        "@users[42] do delete",
        "@users where active do delete",
        "@users::all do delete",
    ] {
        let error = read_only.run(script).unwrap_err().to_string();
        assert!(error.contains("database is read-only"), "{script}: {error}");
    }
    assert!(backend.mutations.lock().unwrap().is_empty());
    assert_eq!(
        writable
            .eval::<i64>("@users[42] do update age = 1")
            .unwrap(),
        1
    );
    assert_eq!(backend.mutations.lock().unwrap().len(), 1);
}

#[test]
fn mutation_guard_receives_each_target_and_denies_before_backend() {
    let backend = Arc::new(TestBackend::default());
    let calls = Arc::new(Mutex::new(Vec::new()));
    let recorded = calls.clone();
    let guarded = db::guard_mutations(backend.clone(), move |model, mutation| {
        recorded
            .lock()
            .unwrap()
            .push((model.to_owned(), mutation.clone()));
        Err("write rejected by policy".into())
    });
    let mut engine = Engine::new();
    db::register(&mut engine, guarded).unwrap();
    engine.run("@users[42]").unwrap();
    engine.run("@users::new").unwrap();
    assert!(calls.lock().unwrap().is_empty());

    for script in [
        "@users do insert age = 1",
        "@users[42] do insert age = 1",
        "@users[42] do update age = 1",
        "@users where active do update age = 1",
        "@users::all do update age = 1",
        "@users[42] do delete",
        "@users where active do delete",
        "@users::all do delete",
    ] {
        let error = engine.run(script).unwrap_err().to_string();
        assert!(
            error.contains("write rejected by policy"),
            "{script}: {error}"
        );
    }
    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 8);
    assert!(calls.iter().all(|(model, _)| model == "users"));
    assert!(matches!(&calls[0].1, Mutation::Insert { key: None, .. }));
    assert!(
        matches!(&calls[1].1, Mutation::Insert { key: Some(key), .. } if key[0].as_int().unwrap() == 42)
    );
    assert!(
        matches!(&calls[2].1, Mutation::Update { target: Some(Read::Key(key)), all: false, .. } if key[0].as_int().unwrap() == 42)
    );
    assert!(matches!(
        &calls[3].1,
        Mutation::Update {
            target: Some(Read::Filter(_)),
            all: false,
            ..
        }
    ));
    assert!(matches!(
        &calls[4].1,
        Mutation::Update {
            target: None,
            all: true,
            ..
        }
    ));
    assert!(matches!(
        &calls[5].1,
        Mutation::Delete {
            target: Some(Read::Key(_)),
            all: false
        }
    ));
    assert!(matches!(
        &calls[6].1,
        Mutation::Delete {
            target: Some(Read::Filter(_)),
            all: false
        }
    ));
    assert!(matches!(
        &calls[7].1,
        Mutation::Delete {
            target: None,
            all: true
        }
    ));
    assert!(backend.mutations.lock().unwrap().is_empty());
}

#[test]
fn mutation_guard_allows_selected_writes_and_is_registration_scoped() {
    let backend = Arc::new(TestBackend::default());
    let guarded = db::guard_mutations(backend.clone(), |_, mutation| match mutation {
        Mutation::Delete { .. } => Err("deletes are disabled".into()),
        _ => Ok(()),
    });
    let mut guarded_engine = Engine::new();
    db::register(&mut guarded_engine, guarded).unwrap();
    let mut unguarded_engine = Engine::new();
    db::register(&mut unguarded_engine, backend.clone()).unwrap();

    assert_eq!(
        guarded_engine
            .eval::<i64>("@users[42] do update age = 5")
            .unwrap(),
        1
    );
    assert!(guarded_engine.run("@users[42] do delete").is_err());
    assert_eq!(
        unguarded_engine
            .eval::<i64>("@users[42] do delete")
            .unwrap(),
        1
    );
    assert!(guarded_engine
        .run("@users[42] do update missing = 1")
        .is_err());
    let mutations = backend.mutations.lock().unwrap();
    assert_eq!(mutations.len(), 2);
    assert!(matches!(mutations[0], Mutation::Update { .. }));
    assert!(matches!(mutations[1], Mutation::Delete { .. }));
}

#[test]
fn expanded_grammar_preserves_captures_with_unbounded_repeats() {
    let (engine, backend) = setup();
    let operators = ["=", "+=", "-=", "*=", "/=", "%="];
    let assignments = (0..70)
        .map(|index| {
            format!(
                "field{index} {} {index}",
                operators[index % operators.len()]
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    let keys = (0..20)
        .map(|i| i.to_string())
        .collect::<Vec<_>>()
        .join(", ");
    let order = (0..35)
        .map(|i| match i % 4 {
            0 => format!("field{i} desc"),
            1 => format!("+field{i}"),
            2 => format!("field{i} asc"),
            _ => format!("-field{i}"),
        })
        .collect::<Vec<_>>()
        .join(", ");
    for script in [
        format!("@wide[{keys}] do update {assignments}"),
        format!("@wide where active do update {assignments}"),
        format!("@wide::all do update {assignments}"),
    ] {
        assert_eq!(engine.eval::<i64>(&script).unwrap(), 1);
    }
    for mutation in backend.mutations.lock().unwrap().iter() {
        let Mutation::Update { assignments, .. } = mutation else {
            panic!("expected update");
        };
        assert_eq!(assignments.len(), 70);
        for (index, assignment) in assignments.iter().enumerate() {
            assert_eq!(assignment.field, format!("field{index}"));
            assert!(matches!(
                (index % 6, &assignment.op),
                (0, AssignmentOp::Set)
                    | (1, AssignmentOp::Add)
                    | (2, AssignmentOp::Sub)
                    | (3, AssignmentOp::Mul)
                    | (4, AssignmentOp::Div)
                    | (5, AssignmentOp::Rem)
            ));
            let Condition::Value(value) = &assignment.value else {
                panic!("expected captured value");
            };
            assert_eq!(value.as_int().unwrap(), index as i64);
        }
    }
    let _ = engine
        .eval::<Dynamic>(&format!("@wide::all order {order}"))
        .unwrap();
    let requests = backend.requests.lock().unwrap();
    let Read::Selection(selection) = &requests[0].1 else {
        panic!("expected selection");
    };
    assert_eq!(selection.order.len(), 55);
    for (index, key) in selection.order[..35].iter().enumerate() {
        assert_eq!(key.field, format!("field{index}"));
        assert_eq!(
            key.direction,
            if matches!(index % 4, 0 | 3) {
                db::SortDirection::Desc
            } else {
                db::SortDirection::Asc
            }
        );
    }
    drop(requests);
    let insert = (0..70)
        .map(|i| format!("field{i} = {i}"))
        .collect::<Vec<_>>()
        .join(", ");
    let _ = engine
        .eval::<Dynamic>(&format!("@wide do insert {insert}"))
        .unwrap();
    let mutations = backend.mutations.lock().unwrap();
    let Mutation::Insert { values, .. } = &mutations[3] else {
        panic!("expected insert");
    };
    for i in 0..70 {
        assert_eq!(values[format!("field{i}").as_str()].as_int().unwrap(), i);
    }
    drop(mutations);
    assert!(engine.compile(format!("@wide[{keys}, 16]")).is_ok());
    assert!(engine
        .compile(format!("@wide::all order {order}, field35"))
        .is_ok());
    assert!(engine
        .compile(format!("@wide::all do update {assignments}, field0 = 64"))
        .is_ok());
    assert!(engine
        .compile(format!("@wide do insert {insert}, field0 = 64"))
        .is_ok());
    assert!(engine
        .compile("@users::all with a, b, c, d, e, f, g, h, i")
        .is_ok());
    assert!(engine.compile("@users do insert age += 2").is_err());
    assert_eq!(engine.eval::<i64>("let x = 1; x += 2; x").unwrap(), 3);
}

#[test]
fn separated_lists_require_items_and_reject_trailing_commas() {
    let (engine, _) = setup();
    for script in [
        "@users[]",
        "@users[42,]",
        "@users::all order",
        "@users::all order age,",
        "@users::all with",
        "@users::all with posts,",
        "@users do insert",
        "@users do insert age = 1,",
        "@users::all do update",
        "@users::all do update age = 1,",
    ] {
        assert!(engine.compile(script).is_err(), "{script}");
    }
}

#[test]
fn order_supports_direction_alternatives_per_field() {
    let (engine, backend) = setup();
    for script in [
        "@users::all order age desc, +name, active asc",
        "@users where active order age desc, +name, active asc",
        "@users order age desc, +name, active asc",
    ] {
        let _ = engine.eval::<Dynamic>(script).unwrap();
    }
    let requests = backend.requests.lock().unwrap();
    for (_, request) in requests.iter() {
        let Read::Selection(selection) = request else {
            panic!("expected selection");
        };
        assert_eq!(
            selection
                .order
                .iter()
                .map(|sort| (&*sort.field, sort.direction))
                .collect::<Vec<_>>(),
            [
                ("age", db::SortDirection::Desc),
                ("name", db::SortDirection::Asc),
                ("active", db::SortDirection::Asc),
                ("id", db::SortDirection::Asc),
            ]
        );
    }
    drop(requests);
    let _ = engine
        .eval::<Dynamic>("@users::all order desc, asc")
        .unwrap();
    for script in [
        "@users::all order +age asc",
        "@users::all order -age desc",
        "@users::all order +age desc",
        "@users::all order -age asc",
        "@users::all order age desc, -name asc",
        "@users::all order age desc, age asc",
        "@users::all order missing desc",
    ] {
        let count = backend.requests.lock().unwrap().len();
        assert!(engine.run(script).is_err(), "{script}");
        assert_eq!(backend.requests.lock().unwrap().len(), count, "{script}");
    }
    let count = backend.requests.lock().unwrap().len();
    assert!(engine.run("@users::all order age + name").is_err());
    assert_eq!(backend.requests.lock().unwrap().len(), count + 1);
}

#[test]
fn lazy_relations_capture_values_and_extend_on_execution() {
    let (engine, backend) = setup();
    // Building runs nothing and captures `min` now, not when `@(q)` runs.
    let rows = engine
        .eval::<rhai_db_interop::rhai::Array>(
            "let min = 18; let q = @@users where age >= min order name; min = 99; \
             @(q) where active offset 2",
        )
        .unwrap();
    assert_eq!(rows.len(), 1);
    let requests = backend.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    let (model, Read::Selection(selection)) = &requests[0] else {
        panic!("expected selection");
    };
    assert_eq!(model, "users");
    assert_eq!(selection.offset, Some(2));
    assert_eq!(selection.order[0].field, "name");
    let db::Condition::Binary {
        op: db::Operator::And,
        left,
        ..
    } = &selection.condition
    else {
        panic!(
            "expected conjunction of both filters, got {:?}",
            selection.condition
        );
    };
    assert!(format!("{left:?}").contains("18"));
    drop(requests);

    // The relation is reusable and may be shaped, but extensions that conflict
    // with what it already sets are rejected before reading.
    let _ = engine.eval::<Dynamic>("let q = @@users where age > 1; @(q) count");
    assert!(matches!(
        backend.requests.lock().unwrap().last(),
        Some((_, Read::Count(_)))
    ));
    assert!(engine
        .eval::<bool>("let q = @@users::all; @(q) exists")
        .unwrap());
    let count = backend.requests.lock().unwrap().len();
    for script in [
        "let q = @@users where age > 1 order age; @(q) order name",
        "let q = @@users where age > 1 offset 1; @(q) offset 2",
        "let q = 1; @(q)",
        "let q = @@users where age > 1; @(q) do delete",
        "@@users where age > 1 do delete",
        "@@users",
    ] {
        assert!(engine.run(script).is_err(), "{script}");
    }
    assert_eq!(backend.requests.lock().unwrap().len(), count);

    // A relation cannot run against a different backend registration.
    let (other, _) = setup();
    let q = engine.eval::<Dynamic>("@@users where age > 1").unwrap();
    let mut scope = Scope::new();
    scope.push("q", q);
    assert!(other.run_with_scope(&mut scope, "@(q)").is_err());
}

#[test]
fn lazy_relations_combine_with_positional_shapes_and_validate_early() {
    let (engine, backend) = setup();
    let last = |backend: &TestBackend| match backend.requests.lock().unwrap().last().cloned() {
        Some((_, Read::Selection(selection))) => selection,
        other => panic!("expected selection, got {other:?}"),
    };
    let fields = |selection: &db::Selection| {
        selection
            .order
            .iter()
            .map(|key| (key.field.clone(), key.direction))
            .collect::<Vec<_>>()
    };

    // The relation's order and offset feed the shape, with key tie-breakers.
    engine
        .run("let q = @@users where age > 1 order -age offset 1; @(q) limit 5")
        .unwrap();
    let selection = last(&backend);
    assert_eq!(selection.offset, Some(1));
    assert_eq!(selection.limit, Some(5));
    assert_eq!(
        fields(&selection),
        [
            ("age".to_owned(), db::SortDirection::Desc),
            ("id".to_owned(), db::SortDirection::Asc)
        ]
    );

    // `last` reverses the relation's order; a relation offset cannot combine with it.
    engine
        .run("let q = @@users where age > 1 order age; @(q) last")
        .unwrap();
    let selection = last(&backend);
    assert_eq!(selection.limit, Some(1));
    assert_eq!(
        fields(&selection),
        [
            ("age".to_owned(), db::SortDirection::Desc),
            ("id".to_owned(), db::SortDirection::Desc)
        ]
    );
    // The extension supplies the order when the relation has none.
    engine
        .run("let q = @@users where age > 1; @(q) order name first")
        .unwrap();
    assert_eq!(fields(&last(&backend))[0].0, "name");
    let count = backend.requests.lock().unwrap().len();
    assert!(engine
        .run("let q = @@users where age > 1 offset 1; @(q) last")
        .is_err());
    assert_eq!(backend.requests.lock().unwrap().len(), count);

    // Mistakes surface when the relation is built, before any read.
    for script in [
        "@@users where missing > 1",
        "@@users::all order missing",
        "@@users::all order age, age",
        "@@users::all offset -1",
        "@@missing where age > 1",
        "@@users where true",
    ] {
        assert!(engine.run(script).is_err(), "{script}");
    }
    assert_eq!(backend.requests.lock().unwrap().len(), count);
}

#[test]
fn lazy_relations_work_in_read_only_registrations_and_rerun() {
    let mut engine = Engine::new();
    let backend = Arc::new(TestBackend::default());
    db::register_read_only(&mut engine, backend.clone()).unwrap();
    engine
        .run("let q = @@users where age > 1; @(q); @(q) where active; @(q)")
        .unwrap();
    assert_eq!(backend.requests.lock().unwrap().len(), 3);
    assert!(engine.run("@users::all do delete").is_err());
    assert!(backend.mutations.lock().unwrap().is_empty());
}

#[test]
fn key_forms_leave_following_access_to_rhai() {
    let (engine, backend) = setup();
    assert_eq!(
        engine.eval::<String>("@users.alice.email").unwrap(),
        "matched"
    );
    assert_eq!(
        engine.eval::<String>("@users[42].email").unwrap(),
        "matched"
    );
    assert_eq!(
        engine
            .eval::<String>("@orders[\"acme\", 42].status")
            .unwrap(),
        "ready"
    );
    let requests = backend.requests.lock().unwrap();
    let Read::Key(key) = &requests[0].1 else {
        panic!("expected key")
    };
    assert_eq!(key[0].clone_cast::<String>(), "alice");
    let Read::Key(key) = &requests[2].1 else {
        panic!("expected key")
    };
    assert_eq!(key[0].clone_cast::<String>(), "acme");
    assert_eq!(key[1].as_int().unwrap(), 42);
}

#[test]
fn invalid_keys_and_malformed_syntax_do_not_reach_backend() {
    let (engine, backend) = setup();
    for script in [
        "@orders.acme[42].status",
        "@orders[\"acme\"]",
        "@orders[42, \"acme\"]",
        "@users[42, 43]",
        "@users[42,]",
        "@users",
    ] {
        assert!(engine.eval::<Dynamic>(script).is_err(), "{script}");
    }
    assert!(backend.requests.lock().unwrap().is_empty());
}

#[test]
fn invalid_mutation_keys_and_key_collisions_do_not_reach_backend() {
    let (engine, backend) = setup();
    for (script, message) in [
        ("@users[()] do update age = 1", "key cannot be null"),
        ("@users[()] do delete", "key cannot be null"),
        ("@users[()] do insert age = 1", "key cannot be null"),
        (
            "@users[42] do insert id = 42",
            "key field `id` is supplied more than once",
        ),
        (
            "@orders[\"acme\", 42] do insert => #{ account: \"other\" }",
            "key field `account` is supplied more than once",
        ),
    ] {
        let error = engine.run(script).unwrap_err().to_string();
        assert!(error.contains(message), "{script}: {error}");
    }
    assert!(backend.mutations.lock().unwrap().is_empty());
}

#[test]
fn key_grammar_and_runtime_metadata_support_unbounded_key_counts() {
    let (engine, backend) = setup();
    let keys = ["1"; 20].join(", ");
    let _ = engine.eval::<Dynamic>(&format!("@wide[{keys}]")).unwrap();
    let Read::Key(key) = &backend.requests.lock().unwrap()[0].1 else {
        panic!("expected key");
    };
    assert_eq!(key.len(), 20);
}

#[test]
fn backend_errors_are_returned_to_the_script() {
    let (engine, backend) = setup();
    let error = engine.eval::<Dynamic>("@users[999]").unwrap_err();
    assert!(error.to_string().contains("backend unavailable"));
    assert!(backend.requests.lock().unwrap().is_empty());
}

#[test]
fn mismatched_backend_result_shapes_are_errors() {
    // A buggy adapter must not leak the wrong Rhai result shape to scripts.
    struct WrongShape;

    impl Backend for WrongShape {
        fn model(&self, name: &str) -> Result<Model, Box<EvalAltResult>> {
            TestBackend::default().model(name)
        }

        fn read(
            &self,
            _model: &str,
            read: Read,
            _max_rows: usize,
        ) -> Result<ReadResult, Box<EvalAltResult>> {
            Ok(match read {
                Read::Key(_) => ReadResult::Records(Vec::new()),
                Read::Filter(_) | Read::Selection(_) | Read::Count(_) | Read::With { .. } => {
                    ReadResult::Record(Map::new())
                }
            })
        }

        fn mutate(
            &self,
            _model: &str,
            mutation: Mutation,
        ) -> Result<MutationResult, Box<EvalAltResult>> {
            Ok(match mutation {
                Mutation::Insert { .. } => MutationResult::Count(1),
                Mutation::Update { .. } | Mutation::Delete { .. } => {
                    MutationResult::Record(Map::new())
                }
            })
        }
    }

    let mut engine = Engine::new();
    db::register(&mut engine, Arc::new(WrongShape)).unwrap();
    assert!(engine
        .eval::<Dynamic>("@users[42]")
        .unwrap_err()
        .to_string()
        .contains("array for a keyed read"));
    assert!(engine
        .eval::<Dynamic>("@users where active")
        .unwrap_err()
        .to_string()
        .contains("record for a filtered read"));
    for (script, message) in [
        ("@users where active count", "unexpected result for a count"),
        ("@users where active exists", "unexpected result for exists"),
        (
            "@users[42] do insert age = 10",
            "unexpected result for an insert",
        ),
        (
            "@users[42] do update age = 10",
            "unexpected result for a mutation",
        ),
        ("@users[42] do delete", "unexpected result for a mutation"),
    ] {
        let error = engine.eval::<Dynamic>(script).unwrap_err().to_string();
        assert!(error.contains(message), "{script}: {error}");
    }
}

#[test]
fn filters_capture_variables_and_preserve_expression_structure() {
    let (engine, backend) = setup();
    let mut scope = Scope::new();
    scope.push("minimum", 18_i64);
    let _ = engine
        .eval_with_scope::<Dynamic>(&mut scope, "@users where active && age > minimum")
        .unwrap();
    let requests = backend.requests.lock().unwrap();
    let Read::Filter(Condition::Binary {
        op: Operator::And,
        left,
        right,
    }) = &requests[0].1
    else {
        panic!("expected conjunction");
    };
    assert!(matches!(&**left, Condition::Field(name) if name == "active"));
    let Condition::Binary {
        op: Operator::Gt,
        left,
        right,
    } = &**right
    else {
        panic!("expected comparison");
    };
    assert!(matches!(&**left, Condition::Field(name) if name == "age"));
    assert!(matches!(&**right, Condition::Value(value) if value.as_int().unwrap() == 18));
}

#[test]
fn field_collisions_and_unsupported_filters_fail_before_reading() {
    let (mut engine, backend) = setup();
    let mut globals = Module::new();
    globals.set_var("active", true);
    engine.register_global_module(globals.into());
    for script in [
        "let age = 30; @users where age > 18",
        "@users where active",
        "@users where missing > 0",
    ] {
        assert!(engine.eval::<Dynamic>(script).is_err(), "{script}");
    }
    assert!(backend.requests.lock().unwrap().is_empty());
}

#[test]
fn explicit_fields_and_values_resolve_collisions() {
    let (engine, backend) = setup();
    for script in [
        "let age = 30; @users where @{age} == {{age}}",
        "let age = 30; @users where @{age} == {{if age > 10 { age + 1 } else { 0 }}}",
        "@users where {if active { age } else { 0 }} == 30",
        "let active = false; @users where @{active}",
    ] {
        let _ = engine
            .eval::<Dynamic>(script)
            .unwrap_or_else(|error| panic!("{script}: {error}"));
    }

    let requests = backend.requests.lock().unwrap();
    assert!(matches!(&requests[0].1, Read::Filter(Condition::Binary {
        op: Operator::Eq, left, right
    }) if matches!(&**left, Condition::Field(name) if name == "age")
        && matches!(&**right, Condition::Value(value) if value.as_int().unwrap() == 30)));
    assert!(matches!(&requests[1].1, Read::Filter(Condition::Binary {
        right, ..
    }) if matches!(&**right, Condition::Value(value) if value.as_int().unwrap() == 31)));
    assert!(matches!(&requests[2].1, Read::Filter(Condition::Binary {
        left, ..
    }) if matches!(&**left, Condition::Case { .. })));
    assert!(matches!(&requests[3].1, Read::Filter(Condition::Field(name)) if name == "active"));
}

#[test]
fn explicit_values_are_captured_once_for_lazy_queries_and_writes() {
    let (mut engine, backend) = setup();
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let called = calls.clone();
    engine.register_fn("increment", move |value: i64| {
        called.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        value + 1
    });
    engine
        .run(
            "let age = 30; let q = @@users where @{age} == {{increment(age)}}; \
             @(q); @(q); @users[42] do update age = @{age} + {{increment(age)}}",
        )
        .unwrap();
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
    let requests = backend.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    for (_, request) in requests.iter() {
        assert!(
            matches!(request, Read::Filter(Condition::Binary { right, .. })
            if matches!(&**right, Condition::Value(value) if value.as_int().unwrap() == 31))
        );
    }
    let mutations = backend.mutations.lock().unwrap();
    assert!(matches!(&mutations[0], Mutation::Update { assignments, .. }
        if matches!(&assignments[0].value, Condition::Binary { left, right, .. }
            if matches!(&**left, Condition::Field(name) if name == "age")
            && matches!(&**right, Condition::Value(value) if value.as_int().unwrap() == 31))));
}

#[test]
fn explicit_syntax_reports_errors_and_checks_brace_adjacency() {
    let (engine, backend) = setup();
    let collision = engine
        .run("let age = 30; @users where age == 30")
        .unwrap_err()
        .to_string();
    assert!(collision.contains("@{age}"), "{collision}");
    assert!(collision.contains("{{ age }}"), "{collision}");
    for (script, message) in [
        ("@users where @{missing} == 1", "unknown field `@{missing}`"),
        ("@{age}", "only valid inside a database expression"),
        ("let age = true; @users where {{age}}", "standalone filter"),
        ("@users where @{age} == {{missing}}", "missing"),
        (
            "@users where @{age} == {{@{age}}}",
            "only valid inside a database expression",
        ),
    ] {
        let error = engine.run(script).unwrap_err().to_string();
        assert!(error.contains(message), "{script}: {error}");
    }
    if rhai_db_interop::rhai::Position::new(1, 1).line().is_some() {
        for script in [
            "let age = 30; @users where @{age} == { {age}}",
            "let age = 30; @users where @{age} == {{age} }",
        ] {
            assert!(engine.run(script).is_err(), "{script}");
        }
    } else {
        engine
            .run("let age = 30; @users where @{age} == { {age} }")
            .unwrap();
    }
    let expected_requests =
        usize::from(rhai_db_interop::rhai::Position::new(1, 1).line().is_none());
    assert_eq!(backend.requests.lock().unwrap().len(), expected_requests);
}

#[test]
fn column_free_subexpressions_are_evaluated_once() {
    let (mut engine, backend) = setup();
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let called = calls.clone();
    engine.register_fn("threshold", move |n: i64| {
        called.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        n * 2
    });
    let _ = engine
        .eval::<Dynamic>("let n = 9; @users where age > threshold(n) + 1")
        .unwrap();
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    let requests = backend.requests.lock().unwrap();
    assert!(matches!(&requests[0].1, Read::Filter(Condition::Binary {
        op: Operator::Gt, right, ..
    }) if matches!(&**right, Condition::Value(value) if value.as_int().unwrap() == 19)));
}

#[test]
fn unsafe_standalone_filters_are_rejected_before_backend_read() {
    let (engine, backend) = setup();
    for (script, message) in [
        ("@users where true", "literal `where true` is not allowed"),
        (
            "@users where (true) count",
            "literal `where true` is not allowed",
        ),
        (
            "let cond = true; @users where cond",
            "standalone filter `cond` must be a database field",
        ),
        (
            "let cond = false; @users where (cond)",
            "standalone filter `cond` must be a database field",
        ),
        (
            "const cond = true; @users where cond",
            "standalone filter `cond` must be a database field",
        ),
        (
            "@users where activ",
            "standalone filter `activ` must be a database field",
        ),
    ] {
        let error = engine.eval::<Dynamic>(script).unwrap_err().to_string();
        assert!(error.contains(message), "{script}: {error}");
    }
    assert!(backend.requests.lock().unwrap().is_empty());

    for script in [
        "@users where active",
        "@users where false",
        "@users where true && active",
        "let minimum = 18; @users where age > minimum",
    ] {
        let _ = engine
            .eval::<Dynamic>(script)
            .unwrap_or_else(|error| panic!("{script}: {error}"));
    }
    assert_eq!(backend.requests.lock().unwrap().len(), 4);
}

#[test]
fn literal_null_and_strings_are_distinct_from_variables() {
    let (engine, backend) = setup();
    let _ = engine.eval::<Dynamic>("@users where age == ()").unwrap();
    let _ = engine
        .eval::<Dynamic>("@users where age == \"age\"")
        .unwrap();
    let _ = engine
        .eval::<Dynamic>("let value = (); @users where age == value")
        .unwrap();
    let requests = backend.requests.lock().unwrap();
    assert!(matches!(&requests[0].1, Read::Filter(Condition::IsNull(_))));
    assert!(matches!(&requests[1].1, Read::Filter(Condition::Binary {
        op: Operator::Eq, right, ..
    }) if matches!(&**right, Condition::Value(value) if value.clone_cast::<String>() == "age")));
    assert!(matches!(&requests[2].1, Read::Filter(Condition::Binary {
        op: Operator::Eq, right, ..
    }) if matches!(&**right, Condition::Value(value) if value.is_unit())));
}

#[test]
fn length_methods_and_properties_translate_without_evaluating_fields() {
    let (engine, backend) = setup();
    for script in ["@users where name.len() > 5", "@users where name.len > 5"] {
        let _ = engine.eval::<Dynamic>(script).unwrap();
    }
    let requests = backend.requests.lock().unwrap();
    for (_, request) in requests.iter() {
        assert!(matches!(request, Read::Filter(Condition::Binary {
            op: Operator::Gt, left, ..
        }) if matches!(&**left, Condition::Function {
            function: Function::Length, arguments
        } if matches!(&arguments[..], [Condition::Field(name)] if name == "name"))));
    }
}

#[test]
fn coalescing_translates_to_database_function() {
    let (engine, backend) = setup();
    let _ = engine
        .eval::<Dynamic>("@users where (name ?? \"unknown\") == \"Ann\"")
        .unwrap();
    let requests = backend.requests.lock().unwrap();
    assert!(matches!(&requests[0].1, Read::Filter(Condition::Binary {
        op: Operator::Eq, left, ..
    }) if matches!(&**left, Condition::Function {
        function: Function::Coalesce, arguments
    } if matches!(&arguments[..], [Condition::Field(name), Condition::Value(value)]
        if name == "name" && value.clone_cast::<String>() == "unknown"))));
}

#[test]
fn common_sql_functions_preserve_their_arguments() {
    let (engine, backend) = setup();
    let cases = [
        (
            "@users where name.concat(\"!\") == \"Ann!\"",
            Function::Concat,
        ),
        ("@users where name.upper == \"ANN\"", Function::Upper),
        ("@users where lower(name) == \"ann\"", Function::Lower),
        ("@users where name.trim == \"Ann\"", Function::Trim),
        (
            "@users where name.substring(1, 2) == \"An\"",
            Function::Substring,
        ),
        (
            "@users where name.replace(\"A\", \"B\") == \"Bnn\"",
            Function::Replace,
        ),
        ("@users where age.round(2) > 1", Function::Round),
        ("@users where age.floor > 1", Function::Floor),
        ("@users where age.ceil > 1", Function::Ceil),
        ("@users where age.abs > 1", Function::Abs),
        ("@users where sign(age) > 0", Function::Sign),
    ];
    for (script, _) in cases {
        let _ = engine.eval::<Dynamic>(script).unwrap();
    }
    let requests = backend.requests.lock().unwrap();
    for ((_, expected), (_, request)) in cases.iter().zip(requests.iter()) {
        assert!(
            matches!(request, Read::Filter(Condition::Binary { left, .. })
            if matches!(&**left, Condition::Function { function, arguments }
                if function == expected && matches!(arguments.first(), Some(Condition::Field(_)))))
        );
    }
    let Read::Filter(Condition::Binary { left, .. }) = &requests[5].1 else {
        panic!("expected comparison");
    };
    let Condition::Function { arguments, .. } = &**left else {
        panic!("expected function");
    };
    assert!(matches!(&arguments[..], [
        Condition::Field(name), Condition::Value(find), Condition::Value(replacement)
    ] if name == "name"
        && find.clone_cast::<String>() == "A"
        && replacement.clone_cast::<String>() == "B"));
}

#[test]
fn nested_method_arguments_are_translated() {
    let (engine, backend) = setup();
    let _ = engine
        .eval::<Dynamic>("@users where name.replace(upper(name), \"x\") == \"x\"")
        .unwrap();
    let requests = backend.requests.lock().unwrap();
    assert!(
        matches!(&requests[0].1, Read::Filter(Condition::Binary { left, .. })
        if matches!(&**left, Condition::Function { function: Function::Replace, arguments }
            if matches!(&arguments[..], [
                Condition::Field(_),
                Condition::Function { function: Function::Upper, .. },
                Condition::Value(_)
            ])))
    );
}

#[test]
fn nested_method_calls_walk_all_arguments() {
    let (engine, backend) = setup();
    let _ = engine
        .eval::<Dynamic>("@users where name.replace(name.concat(\"!\"), \"x\") == \"x\"")
        .unwrap();
    let requests = backend.requests.lock().unwrap();
    assert!(
        matches!(&requests[0].1, Read::Filter(Condition::Binary { left, .. })
        if matches!(&**left, Condition::Function { function: Function::Replace, arguments }
            if matches!(&arguments[..], [
                Condition::Field(name),
                Condition::Function { function: Function::Concat, arguments: nested },
                Condition::Value(replacement)
            ] if name == "name"
                && matches!(&nested[..], [Condition::Field(_), Condition::Value(value)]
                    if value.clone_cast::<String>() == "!")
                && replacement.clone_cast::<String>() == "x")))
    );
}

#[test]
fn chained_methods_preserve_receiver_and_arguments() {
    let (engine, backend) = setup();
    let _ = engine
        .eval::<Dynamic>("@users where name.replace(\"A\", \"B\").upper().len == 3")
        .unwrap();
    assert!(engine
        .eval::<Dynamic>("@users where name.missing().upper == \"ANN\"")
        .is_err());
    let requests = backend.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    let Read::Filter(Condition::Binary { left, .. }) = &requests[0].1 else {
        panic!("expected comparison");
    };
    let Condition::Function {
        function: Function::Length,
        arguments,
    } = &**left
    else {
        panic!("expected length");
    };
    let [Condition::Function {
        function: Function::Upper,
        arguments,
    }] = &arguments[..]
    else {
        panic!("expected uppercase");
    };
    let [Condition::Function {
        function: Function::Replace,
        arguments,
    }] = &arguments[..]
    else {
        panic!("expected replacement");
    };
    assert!(
        matches!(&arguments[..], [Condition::Field(name), Condition::Value(find), Condition::Value(replacement)]
        if name == "name" && find.clone_cast::<String>() == "A"
            && replacement.clone_cast::<String>() == "B")
    );
}

#[test]
fn containment_operators_and_method_preserve_argument_order() {
    let (engine, backend) = setup();
    for script in [
        "@users where \"nn\" in name",
        "@users where name.contains(\"nn\")",
        "@users where \"nn\" !in name",
    ] {
        let _ = engine.eval::<Dynamic>(script).unwrap();
    }
    let requests = backend.requests.lock().unwrap();
    for (index, (_, request)) in requests.iter().enumerate() {
        let Read::Filter(condition) = request else {
            panic!("expected filter");
        };
        let condition = match (index, condition) {
            (2, Condition::Not(inner)) => &**inner,
            (2, _) => panic!("expected negated containment"),
            (_, condition) => condition,
        };
        assert!(matches!(condition, Condition::Function {
            function: Function::Contains, arguments
        } if matches!(&arguments[..], [
            Condition::Field(name), Condition::Value(needle)
        ] if name == "name" && needle.clone_cast::<String>() == "nn")));
    }
}

#[test]
fn like_preserves_raw_pattern_and_binds_more_tightly_than_and() {
    let (engine, backend) = setup();
    let _ = engine
        .eval::<Dynamic>("let pattern = \"A%_\"; @users where name like pattern && active")
        .unwrap();
    let requests = backend.requests.lock().unwrap();
    let Read::Filter(Condition::Binary {
        op: Operator::And,
        left,
        right,
    }) = &requests[0].1
    else {
        panic!("expected conjunction");
    };
    assert!(matches!(&**left, Condition::Function {
        function: Function::Like, arguments
    } if matches!(&arguments[..], [
        Condition::Field(name), Condition::Value(pattern)
    ] if name == "name" && pattern.clone_cast::<String>() == "A%_")));
    assert!(matches!(&**right, Condition::Field(name) if name == "active"));
    drop(requests);

    assert!(engine
        .eval::<Dynamic>("let name = \"Ann\"; @users where name like \"A%\"")
        .is_err());
    assert_eq!(backend.requests.lock().unwrap().len(), 1);
}

#[test]
fn date_functions_are_preserved_for_backend_translation() {
    let (engine, backend) = setup();
    let cases = [
        (
            "@users where created_at.year == 2026",
            Function::DatePart(DateUnit::Year),
        ),
        (
            "@users where created_at.add_months(1) > created_at",
            Function::DateAdd(DateUnit::Month),
        ),
        (
            "@users where created_at.sub_days(2) < created_at",
            Function::DateSubtract(DateUnit::Day),
        ),
        (
            "@users where created_at.diff_hours(created_at) == 0",
            Function::DateDifference(DateUnit::Hour),
        ),
        (
            "@users where created_at.truncate(\"day\") == created_at",
            Function::DateTruncate,
        ),
        (
            "@users where created_at.format(\"%Y-%m-%d\") == \"2026-12-18\"",
            Function::DateFormat,
        ),
        (
            "@users where date(\"2026-12-18\") == created_at",
            Function::ParseDate,
        ),
        (
            "@users where datetime(\"2026-12-18T00:00:00Z\") == created_at",
            Function::ParseDateTime,
        ),
        ("@users where today() == created_at", Function::CurrentDate),
        ("@users where now() > created_at", Function::CurrentDateTime),
    ];
    for (script, _) in cases {
        let _ = engine.eval::<Dynamic>(script).unwrap();
    }
    let requests = backend.requests.lock().unwrap();
    for ((_, expected), (_, request)) in cases.iter().zip(requests.iter()) {
        assert!(
            matches!(request, Read::Filter(Condition::Binary { left, .. })
            if matches!(&**left, Condition::Function { function, .. } if function == expected))
        );
    }
}

#[test]
fn date_comparison_preserves_field_and_iso_parameter_for_backend() {
    let (engine, backend) = setup();
    let _ = engine
        .eval::<Dynamic>("@users where created_at >= \"2026-12-18T10:00:00Z\"")
        .unwrap();
    let requests = backend.requests.lock().unwrap();
    assert!(matches!(&requests[0].1, Read::Filter(Condition::Binary {
        op: Operator::Ge, left, right
    }) if matches!(&**left, Condition::Field(name) if name == "created_at")
        && matches!(&**right, Condition::Value(value)
            if value.clone_cast::<String>() == "2026-12-18T10:00:00Z")));
}

#[test]
fn unsupported_or_ambiguous_methods_do_not_reach_backend() {
    let (engine, backend) = setup();
    for script in [
        "@users where name.capitalize() == \"x\"",
        "@users where name.replace(\"x\") == \"x\"",
        "@users where name?.len() > 5",
        "let name = \"x\"; @users where name.len() > 5",
    ] {
        assert!(engine.eval::<Dynamic>(script).is_err(), "{script}");
    }
    assert!(backend.requests.lock().unwrap().is_empty());
}

#[test]
fn engine_runs_database_syntax_in_scripts() {
    let backend = Arc::new(TestBackend::default());
    let mut script = tempfile::Builder::new().suffix(".rhai").tempfile().unwrap();
    writeln!(
        script,
        "if @users[42].email != \"matched\" {{ throw \"lookup failed\"; }}"
    )
    .unwrap();
    writeln!(
        script,
        "if (@users where age > 18)[0].status != \"ready\" {{ throw \"filter failed\"; }}"
    )
    .unwrap();
    let mut engine = Engine::new();
    db::register(&mut engine, backend.clone()).unwrap();
    engine.run_file(script.path().to_owned()).unwrap();
    assert_eq!(backend.requests.lock().unwrap().len(), 2);
}

#[test]
fn repl_evaluates_lines_in_one_scope_and_handles_commands() {
    #[derive(Default)]
    struct Models(TestBackend);
    impl Backend for Models {
        fn model_names(&self) -> Result<Vec<String>, Box<EvalAltResult>> {
            Ok(vec!["users".into(), "orders".into()])
        }
        fn model(&self, name: &str) -> Result<Model, Box<EvalAltResult>> {
            self.0.model(name)
        }
        fn read(&self, m: &str, r: Read, n: usize) -> Result<ReadResult, Box<EvalAltResult>> {
            self.0.read(m, r, n)
        }
        fn mutate(&self, m: &str, x: Mutation) -> Result<MutationResult, Box<EvalAltResult>> {
            self.0.mutate(m, x)
        }
    }
    let backend = Arc::new(Models::default());
    let mut engine = Engine::new();
    db::register(&mut engine, backend.clone()).unwrap();
    let cleaned = Arc::new(Mutex::new(0));
    let flag = cleaned.clone();
    let mut output = Vec::new();
    db::console::Repl::new(&engine, backend)
        .prompt("")
        .command("ping", "reply", |args| {
            Ok(format!("pong {}", args.join(",")))
        })
        .on_exit(move || {
            *flag.lock().unwrap() += 1;
            Ok(false)
        })
        .run(
            "let x = 40\n\nx + 2\n@users.alice.email\nlet y = 1 + \\\n2\ny\n\
             nonsense(\n:models o\n:fields users ac\n:ping a b\n:bogus\n:readonly on\n\
             :help\n:syntax\n:quit\n999\n"
                .as_bytes(),
            &mut output,
        )
        .unwrap();
    let out = String::from_utf8(output).unwrap();
    let lines: Vec<&str> = out.lines().collect();
    assert_eq!(lines[..3], ["42", "matched", "3"], "{out}");
    assert!(lines[3].starts_with("error: Syntax error"), "{out}");
    assert_eq!(lines[4..7], ["orders", "active", "account"], "{out}");
    assert_eq!(lines[7], "pong a,b", "{out}");
    assert!(lines[8].contains("unknown command `:bogus`"), "{out}");
    assert!(lines[9].contains("unknown command `:readonly`"), "{out}");
    assert!(
        out.contains(":ping") && out.contains(":syntax") && out.contains(":quit"),
        "{out}"
    );
    assert!(out.contains(db::console::syntax_help()), "{out}");
    // `:quit` ends the session before later lines, and cleanup still ran once.
    assert!(!out.contains("999"), "{out}");
    assert_eq!(*cleaned.lock().unwrap(), 1);
}

#[test]
fn read_only_mode_toggles_and_confirmation_declines_before_backend() {
    let backend = Arc::new(TestBackend::default());
    let mode = db::console::ReadOnlyMode::new(true);
    let mut engine = Engine::new();
    db::register(&mut engine, db::console::read_only(backend.clone(), &mode)).unwrap();
    engine.run("@users[42]").unwrap();
    let error = engine.run("@users::all do delete").unwrap_err().to_string();
    assert!(error.contains("read-only mode"), "{error}");
    assert!(backend.mutations.lock().unwrap().is_empty());
    mode.set(false);
    engine.run("@users::all do delete").unwrap();
    assert_eq!(backend.mutations.lock().unwrap().len(), 1);

    let backend = Arc::new(TestBackend::default());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = seen.clone();
    let confirmed = db::console::confirm_mutations(backend.clone(), move |model, mutation| {
        log.lock()
            .unwrap()
            .push(db::console::describe_mutation(model, mutation));
        !db::console::is_broad_mutation(mutation)
    });
    let mut engine = Engine::new();
    db::register(&mut engine, confirmed).unwrap();
    engine.run("@users[1] do update age = 2").unwrap();
    let error = engine.run("@users::all do delete").unwrap_err().to_string();
    assert!(error.contains("declined"), "{error}");
    assert_eq!(backend.mutations.lock().unwrap().len(), 1);
    assert_eq!(
        *seen.lock().unwrap(),
        [
            "update `users` set `age` by key",
            "delete from `users` on  on ALL rows"
        ]
    );
}

struct Named(TestBackend);

impl Backend for Named {
    fn model_names(&self) -> Result<Vec<String>, Box<EvalAltResult>> {
        Ok(vec!["users".into(), "orders".into()])
    }

    fn model(&self, name: &str) -> Result<Model, Box<EvalAltResult>> {
        self.0.model(name)
    }

    fn read(
        &self,
        model: &str,
        read: Read,
        max_rows: usize,
    ) -> Result<ReadResult, Box<EvalAltResult>> {
        self.0.read(model, read, max_rows)
    }
}

#[test]
fn completion_and_formatting() {
    assert!(db::console::complete_models(&TestBackend::default(), "").is_empty());
    let backend = Named(TestBackend::default());
    assert_eq!(db::console::complete_models(&backend, "o"), ["orders"]);
    assert_eq!(
        db::console::complete_fields(&backend, "users", "a"),
        ["age", "active", "account", "asc"]
    );
    assert!(db::console::complete_fields(&backend, "nope", "").is_empty());

    let (engine, _) = setup();
    let rows = engine
        .eval::<Dynamic>("[#{id: 1, name: \"a\"}, #{id: 22, name: ()}]")
        .unwrap();
    assert_eq!(
        db::console::format_result(&rows),
        "id | name\n---+-----\n1  | a\n22 | NULL"
    );
    let record = engine.eval::<Dynamic>("#{id: 1}").unwrap();
    assert_eq!(
        db::console::format_result(&record),
        "Field | Value\n------+------\nid    | 1"
    );
    assert_eq!(db::console::format_records(&[]), "(no rows)");
}

#[test]
fn ilike_is_a_case_insensitive_like_operator() {
    let (engine, backend) = setup();
    let _ = engine
        .eval::<Dynamic>("@users where name ilike \"a%\"")
        .unwrap();
    let requests = backend.requests.lock().unwrap();
    for (_, read) in requests.iter() {
        assert!(matches!(read, Read::Filter(Condition::Function {
            function: Function::ILike, arguments
        }) if matches!(&arguments[..], [Condition::Field(name), Condition::Value(p)]
            if name == "name" && p.clone_cast::<String>() == "a%")));
    }
}

#[test]
fn errors_carry_script_positions() {
    let backend = Arc::new(TestBackend::default());
    let mut engine = Engine::new();
    db::register_read_only(&mut engine, backend).unwrap();
    for script in [
        "let x = 1;\n  @users[42] do update age = 1",
        "let x = 1;\n  @nosuchmodel[1]",
        "let x = 1;\n  @users[1, 2]",
        "let x = 1;\n  @users where nosuchfield == 1",
        "let x = 1;\n  @users::all do update nosuchfield = 1",
    ] {
        let error = engine.run(script).unwrap_err();
        assert_eq!(error.position().line(), Some(2), "{script}: {error}");
    }
}

#[test]
fn errors_point_at_the_offending_expression() {
    let backend = Arc::new(TestBackend::default());
    let mut engine = Engine::new();
    db::register(&mut engine, backend).unwrap();
    for (script, position) in [
        ("@users::all do update nosuchfield = 1", 23),
        ("@users where nosuchfield == 1", 14),
        ("@users::all do update age = 1, age = 2", 32),
        ("@users where age in [1, ()]", 18),
    ] {
        let error = engine.run(script).unwrap_err();
        assert_eq!(
            error.position().position(),
            Some(position),
            "{script}: {error}"
        );
    }
}
