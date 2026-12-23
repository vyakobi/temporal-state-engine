use crate::model::Machine;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Kind {
    Bool,
    Decimal,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(untagged)]
pub(crate) enum Value {
    Bool(bool),
    Number(i64),
}

impl Value {
    pub fn kind(self) -> Kind {
        match self {
            Self::Bool(_) => Kind::Bool,
            Self::Number(_) => Kind::Decimal,
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Missing {
    Error,
    False,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Rounding {
    HalfEven,
    TowardZero,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Decimal {
    precision: u32,
    scale: u32,
    rounding: Rounding,
}

impl Default for Decimal {
    fn default() -> Self {
        Self {
            precision: 18,
            scale: 0,
            rounding: Rounding::HalfEven,
        }
    }
}

impl Decimal {
    pub fn validate(self) -> Result<(), &'static str> {
        if !(1..=18).contains(&self.precision) || self.scale > self.precision {
            return Err(
                "Задайте від 1 до 18 цифр і не більше дробових розрядів, ніж загальна кількість цифр",
            );
        }
        Ok(())
    }

    pub fn check(self, value: Value) -> Result<(), &'static str> {
        if let Value::Number(n) = value {
            self.number(i128::from(n))?;
        }
        Ok(())
    }

    fn number(self, n: i128) -> Result<Value, &'static str> {
        if n.abs() >= 10_i128.pow(self.precision) {
            return Err("Результат перевищує задану точність десяткового числа");
        }
        Ok(Value::Number(n as i64))
    }

    fn unit(self) -> i128 {
        10_i128.pow(self.scale)
    }

    // Добуток двох 18-цифрових чисел уміщується в i128. Округлюємо
    // один раз за остачею від ділення, зокрема й для від’ємних чисел.
    fn ratio(self, n: i128, d: i128) -> Result<Value, &'static str> {
        if d == 0 {
            return Err("Ділити на нуль не можна");
        }
        let q = n / d;
        let twice = 2 * (n % d).abs();
        let round = matches!(self.rounding, Rounding::HalfEven)
            && (twice > d.abs() || twice == d.abs() && q % 2 != 0);
        self.number(if round {
            q + n.signum() * d.signum()
        } else {
            q
        })
    }
}

type Pair = Box<[Expr; 2]>;

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Expr {
    Input,
    Due,
    Literal(Value),
    Parameter(String),
    Active(String),
    AnyLinked,
    AllLinked,
    CountActive,
    IsMissing(Box<Expr>),
    Not(Box<Expr>),
    And(Pair),
    Or(Pair),
    Eq(Pair),
    Lt(Pair),
    Le(Pair),
    Add(Pair),
    Sub(Pair),
    Mul(Pair),
    Div(Pair),
}

pub(crate) struct Context<'a> {
    pub input: Option<Value>,
    pub due: bool,
    pub parameters: &'a BTreeMap<String, Value>,
    pub sources: &'a BTreeMap<String, bool>,
    pub linked: &'a BTreeMap<String, bool>,
    pub decimal: Decimal,
}

const TYPE_ERROR: &str = "Несумісні типи операндів у виразі";

impl Expr {
    pub fn kind(&self, machine: &Machine, decimal: Decimal) -> Result<Kind, &'static str> {
        use Expr::*;
        let kind = |expr: &Expr| expr.kind(machine, decimal);
        match self {
            Input => machine.input.ok_or("Для цієї сутності не оголошено вхід"),
            Due => Ok(Kind::Bool),
            Literal(value) => {
                decimal.check(*value)?;
                Ok(value.kind())
            }
            Parameter(key) => machine
                .parameters
                .get(key)
                .map(|v| v.kind())
                .ok_or("Невідомий параметр"),
            Active(name) if machine.sources.contains(name) => Ok(Kind::Bool),
            Active(_) => Err("Джерело не оголошено в переліку залежностей"),
            AnyLinked | AllLinked | CountActive if machine.links.is_empty() => {
                Err("Для агрегування потрібно оголосити можливі джерела зв’язків")
            }
            AnyLinked | AllLinked => Ok(Kind::Bool),
            CountActive => Ok(Kind::Decimal),
            IsMissing(expr) => {
                kind(expr)?;
                Ok(Kind::Bool)
            }
            Not(expr) if kind(expr)? == Kind::Bool => Ok(Kind::Bool),
            Not(_) => Err(TYPE_ERROR),
            And(pair) | Or(pair) | Eq(pair) | Lt(pair) | Le(pair) | Add(pair) | Sub(pair)
            | Mul(pair) | Div(pair) => {
                let left = kind(&pair[0])?;
                if kind(&pair[1])? != left {
                    return Err(TYPE_ERROR);
                }
                match self {
                    Eq(_) => Ok(Kind::Bool),
                    And(_) | Or(_) if left == Kind::Bool => Ok(Kind::Bool),
                    Lt(_) | Le(_) if left == Kind::Decimal => Ok(Kind::Bool),
                    Add(_) | Sub(_) | Mul(_) | Div(_) if left == Kind::Decimal => Ok(Kind::Decimal),
                    _ => Err(TYPE_ERROR),
                }
            }
        }
    }

    pub fn matches(&self, ctx: &Context, policy: Missing) -> Result<bool, &'static str> {
        match self.eval(ctx)? {
            Some(Value::Bool(answer)) => Ok(answer),
            None if matches!(policy, Missing::False) => Ok(false),
            None => Err("В умові переходу бракує значення"),
            _ => Err(TYPE_ERROR),
        }
    }

    fn eval(&self, ctx: &Context) -> Result<Option<Value>, &'static str> {
        use Expr::*;
        use Value::{Bool, Number};
        let decimal = ctx.decimal;
        let value = match self {
            Input => return Ok(ctx.input),
            Due => Bool(ctx.due),
            Literal(value) => *value,
            Parameter(name) => ctx.parameters[name],
            Active(source) => Bool(ctx.sources[source]),
            AnyLinked => Bool(ctx.linked.values().any(|&v| v)),
            AllLinked => Bool(ctx.linked.values().all(|&v| v)),
            CountActive => decimal
                .number(ctx.linked.values().filter(|&&v| v).count() as i128 * decimal.unit())?,
            IsMissing(expr) => Bool(expr.eval(ctx)?.is_none()),
            Not(expr) => match expr.eval(ctx)? {
                Some(Bool(b)) => Bool(!b),
                None => return Ok(None),
                _ => return Err(TYPE_ERROR),
            },
            And(pair) | Or(pair) | Eq(pair) | Lt(pair) | Le(pair) | Add(pair) | Sub(pair)
            | Mul(pair) | Div(pair) => {
                let Some(left) = pair[0].eval(ctx)? else {
                    return Ok(None);
                };
                // Коротке замикання дає змогу перевірити наявність значення
                // або ненульовий дільник перед обчисленням правої частини.
                if matches!((self, left), (And(_), Bool(false)) | (Or(_), Bool(true))) {
                    return Ok(Some(left));
                }
                let Some(right) = pair[1].eval(ctx)? else {
                    return Ok(None);
                };
                match (self, left, right) {
                    (And(_) | Or(_), _, _) => right,
                    (Eq(_), a, b) => Bool(a == b),
                    (Lt(_), Number(a), Number(b)) => Bool(a < b),
                    (Le(_), Number(a), Number(b)) => Bool(a <= b),
                    (_, Number(a), Number(b)) => {
                        let (a, b) = (i128::from(a), i128::from(b));
                        match self {
                            Add(_) => decimal.number(a + b)?,
                            Sub(_) => decimal.number(a - b)?,
                            Mul(_) => decimal.ratio(a * b, decimal.unit())?,
                            Div(_) => decimal.ratio(a * decimal.unit(), b)?,
                            _ => return Err(TYPE_ERROR),
                        }
                    }
                    _ => return Err(TYPE_ERROR),
                }
            }
        };
        Ok(Some(value))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rounds_signed_ties_and_checks_precision() {
        let d = Decimal {
            precision: 2,
            scale: 1,
            rounding: Rounding::HalfEven,
        };
        for (n, expected) in [(5, 2), (7, 4), (-5, -2), (-7, -4)] {
            assert_eq!(d.ratio(n, 2), Ok(Value::Number(expected)));
            assert_eq!(d.ratio(-n, -2), Ok(Value::Number(expected)));
        }
        assert!(d.ratio(199, 2).is_err());
        assert!(d.ratio(1, 0).is_err());
    }
}
