use serde_json::{Value, json};
use temporal_state_engine::Model;

fn schema() -> Value {
    serde_json::from_str(&Model::delayed(5).unwrap().to_json()).unwrap()
}

#[test]
fn model_roundtrips_in_dependency_order() {
    let model = Model::from_json(&schema().to_string()).unwrap();
    assert_eq!(model.order(), ["A", "B", "C", "D"]);
    assert_eq!(
        serde_json::from_str::<Value>(&model.to_json()).unwrap(),
        schema()
    );
}

#[test]
fn newly_ready_machine_precedes_larger_ready_names() {
    let mut data = schema();
    let machines = &mut data["machines"];
    machines["B"] = machines["D"].clone();
    machines["A"]["sources"] = json!(["B"]);
    machines["A"]["links"] = json!(["B"]);
    machines["C"]["links"] = json!(["A", "D"]);

    // Спочатку готові B і D. Щойно оброблено B, маємо вибрати A перед D.
    let model = Model::from_json(&data.to_string()).unwrap();
    assert_eq!(model.order(), ["B", "A", "D", "C"]);
    let restored = Model::from_json(&model.to_json()).unwrap();
    assert_eq!(restored.order(), model.order());
}

#[test]
fn validation_precedes_unknown_sources_and_cycles() {
    let mut data = schema();
    data["machines"]["A"]["links"] = json!(["A", "missing"]);
    data["machines"]["D"]["initial"] = json!("invalid");
    let diagnostic = |data: &Value| Model::from_json(&data.to_string()).unwrap_err();
    assert_eq!(
        diagnostic(&data),
        "Перевірте назву сутності, множину станів і неактивний початковий стан"
    );
    data["machines"]["D"]["initial"] = json!("off");
    assert_eq!(diagnostic(&data), "Невідоме джерело даних");
    data["machines"]["A"]["links"] = json!(["A"]);
    assert_eq!(diagnostic(&data), "Циклічна залежність між сутностями");
}

#[test]
fn rejects_invalid_rules_and_dependencies() {
    for (pointer, invalid) in [
        ("/version", json!(2)),
        ("/decimal/precision", json!(19)),
        ("/machines/A/links", json!(["C"])),
        ("/machines/A/sources", json!(["A"])),
        ("/machines/A/sources", json!(["E"])),
        (
            "/machines/A/rules/0/when",
            json!({"add": ["input", {"literal": 1}]}),
        ),
        ("/machines/A/rules/0/when", json!({"active": "D"})),
        ("/machines/A/rules/0/when", json!("any_linked")),
        ("/machines/A/rules/0/when", json!({"parameter": "x"})),
        ("/machines/A/rules/0/to", json!("unknown")),
        ("/machines/B/rules/0/timer", json!({"after": 0})),
    ] {
        let mut data = schema();
        *data.pointer_mut(pointer).unwrap() = invalid;
        assert!(Model::from_json(&data.to_string()).is_err(), "{pointer}");
    }
    let mut data = schema();
    let rules = data["machines"]["B"]["rules"].as_array_mut().unwrap();
    rules.push(rules[0].clone());
    assert!(Model::from_json(&data.to_string()).is_err());
}
