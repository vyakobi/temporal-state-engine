//! Читання правил із текстового стовпця Arrow без втрати повторних полів.

use serde::de::{self, Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Value};
use std::fmt;

pub(super) fn parse(text: &str) -> Result<Value, String> {
    serde_json::from_str::<RuleValue>(text)
        .map(|parsed| parsed.0)
        .map_err(|error| {
            format!(
                "Перевірте формат правил Arrow та унікальність назв полів (рядок {}, стовпець {})",
                error.line(),
                error.column()
            )
        })
}

// Звичайний розбір у Value залишив би тільки останнє значення поля.
// Читаємо пари до вставлення в словник. Ті самі перевірки діють і для
// вкладених умов. Типи виразів та допустимість переходів перевіряє рушій.
struct RuleValue(Value);
struct RuleVisitor;

impl<'de> Deserialize<'de> for RuleValue {
    fn deserialize<D: Deserializer<'de>>(input: D) -> Result<Self, D::Error> {
        input.deserialize_any(RuleVisitor).map(Self)
    }
}

impl<'de> Visitor<'de> for RuleVisitor {
    type Value = Value;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("значення в описі правила переходу")
    }

    fn visit_map<M: MapAccess<'de>>(self, mut fields: M) -> Result<Value, M::Error> {
        let mut object = Map::new();
        while let Some(key) = fields.next_key::<String>()? {
            if object.contains_key(&key) {
                return Err(de::Error::custom("Назва поля повторюється"));
            }
            object.insert(key, fields.next_value::<RuleValue>()?.0);
        }
        Ok(Value::Object(object))
    }

    fn visit_seq<S: SeqAccess<'de>>(self, mut items: S) -> Result<Value, S::Error> {
        let mut array = Vec::new();
        while let Some(item) = items.next_element::<RuleValue>()? {
            array.push(item.0);
        }
        Ok(Value::Array(array))
    }

    fn visit_unit<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_bool<E>(self, value: bool) -> Result<Value, E> {
        Ok(value.into())
    }

    fn visit_i64<E>(self, value: i64) -> Result<Value, E> {
        Ok(value.into())
    }

    fn visit_u64<E>(self, value: u64) -> Result<Value, E> {
        Ok(value.into())
    }

    fn visit_str<E>(self, value: &str) -> Result<Value, E> {
        Ok(value.into())
    }
}
