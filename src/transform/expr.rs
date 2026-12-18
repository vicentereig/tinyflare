use std::cmp::Ordering;

use anyhow::{Context, Result, bail, ensure};
use serde_json::Value;
use sqlparser::ast::{
    BinaryOperator as Op, CastKind, CeilFloorKind, DateTimeField, Expr, Function, FunctionArg,
    FunctionArgExpr, FunctionArguments, Subscript, TrimWhereField, UnaryOperator, Value as Literal,
};

use super::{Eval, Scope, name, scalar, types};

pub(super) fn arguments(f: &Function, scope: Scope<'_>) -> Result<Vec<Eval>> {
    ensure!(
        f.filter.is_none()
            && f.over.is_none()
            && f.within_group.is_empty()
            && !f.uses_odbc_syntax
            && f.null_treatment.is_none()
            && matches!(f.parameters, FunctionArguments::None),
        "unsupported function modifier"
    );
    if matches!(f.args, FunctionArguments::None)
        && name(&f.name)?.eq_ignore_ascii_case("current_timestamp")
    {
        return Ok(vec![]);
    }
    let FunctionArguments::List(list) = &f.args else {
        bail!("expected function argument list")
    };
    ensure!(
        list.duplicate_treatment.is_none() && list.clauses.is_empty(),
        "unsupported argument modifier"
    );
    list.args
        .iter()
        .map(|arg| match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => compile(expr, scope),
            _ => bail!("expected scalar argument"),
        })
        .collect()
}

fn constant(value: Value) -> Eval {
    Box::new(move |_| Ok(value.clone()))
}

pub(super) fn compile(e: &Expr, scope: Scope<'_>) -> Result<Eval> {
    let sub = |expr: &Expr| compile(expr, scope);
    let list = |items: &[Expr]| items.iter().map(sub).collect::<Result<Vec<_>>>();
    Ok(match e {
        Expr::Nested(inner) => sub(inner)?,
        Expr::Identifier(id) => {
            let key = id.value.clone();
            Box::new(move |row| Ok(row[&key].clone()))
        }
        Expr::CompoundIdentifier(ids) => {
            let start = usize::from(ids[0].value == scope.name);
            let path: Vec<_> = ids[start..].iter().map(|id| id.value.clone()).collect();
            Box::new(move |row| Ok(path.iter().fold(row, |value, k| &value[k]).clone()))
        }
        Expr::Value(literal) => constant(match literal {
            Literal::HexStringLiteral(s) => scalar::bytes(&hex::decode(s)?),
            Literal::Boolean(b) => (*b).into(),
            Literal::Number(n, _) => n.parse::<serde_json::Number>()?.into(),
            Literal::SingleQuotedString(s) | Literal::EscapedStringLiteral(s) => s.clone().into(),
            Literal::Null => Value::Null,
            _ => bail!("unsupported literal {literal}"),
        }),
        Expr::Function(f) => {
            let key = scalar::canonical(name(&f.name)?);
            let args = arguments(f, scope)?;
            let first = types::arguments(f)?
                .first()
                .and_then(|arg| types::infer(arg, scope).ok());
            let mut call = scalar::typed_call(&key, args, first.as_ref())?;
            if matches!(key.as_str(), "now" | "current_timestamp")
                && let Some(at) = scope.now
            {
                call = constant(super::time::format(
                    chrono::DateTime::from_timestamp_millis(at).context("invalid clock")?,
                ));
            }
            if key == "arrow_typeof"
                && let Some(Expr::Function(inner)) = types::arguments(f)?.first()
                && name(&inner.name)?.eq_ignore_ascii_case("arrow_cast")
                && let Ok(target) = types::literal(types::arguments(inner)?[1])
            {
                types::arrow_type(target)?;
                call = constant(target.into());
            }
            call
        }
        Expr::Overlay {
            expr,
            overlay_what,
            overlay_from,
            overlay_for,
        } => {
            let mut args = vec![sub(expr)?, sub(overlay_what)?, sub(overlay_from)?];
            if let Some(count) = overlay_for {
                args.push(sub(count)?);
            }
            scalar::call("overlay", args)?
        }
        Expr::IsDistinctFrom(a, b) | Expr::IsNotDistinctFrom(a, b) => {
            let (left, right, different) =
                (sub(a)?, sub(b)?, matches!(e, Expr::IsDistinctFrom(..)));
            Box::new(move |row| {
                let (x, y) = (left(row)?, right(row)?);
                let equal = if x.is_null() || y.is_null() {
                    x == y
                } else {
                    compare(&x, &y)?.is_eq()
                };
                Ok((equal ^ different).into())
            })
        }
        Expr::Struct { values, fields } if fields.is_empty() => {
            scalar::call("struct", list(values)?)?
        }
        Expr::Array(a) => {
            let args = list(&a.elem)?;
            Box::new(move |row| {
                args.iter()
                    .map(|f| f(row))
                    .collect::<Result<Vec<_>>>()
                    .map(Value::Array)
            })
        }
        Expr::Subscript { expr, subscript } => match subscript.as_ref() {
            Subscript::Index { index } => {
                scalar::call("array_element", vec![sub(expr)?, sub(index)?])?
            }
            Subscript::Slice {
                lower_bound,
                upper_bound,
                stride,
            } => {
                let bound = |e: &Option<Expr>, n: i64| -> Result<Eval> {
                    Ok(e.as_ref()
                        .map(sub)
                        .transpose()?
                        .unwrap_or_else(|| constant(n.into())))
                };
                scalar::call(
                    "array_slice",
                    vec![
                        sub(expr)?,
                        bound(lower_bound, 1)?,
                        bound(upper_bound, -1)?,
                        bound(stride, 1)?,
                    ],
                )?
            }
        },
        Expr::Cast {
            expr,
            data_type,
            kind,
            format: None,
        } => {
            let cast = scalar::cast(&data_type.to_string())?;
            let arg = sub(expr)?;
            let nullable = matches!(kind, CastKind::TryCast | CastKind::SafeCast);
            Box::new(move |row| {
                let v = arg(row)?;
                if v.is_null() {
                    return Ok(v);
                }
                let result = cast(&v);
                if nullable {
                    Ok(result.unwrap_or(Value::Null))
                } else {
                    result
                }
            })
        }
        Expr::TypedString { data_type, value } => constant(scalar::cast(&data_type.to_string())?(
            &value.clone().into(),
        )?),
        Expr::Interval(i)
            if i.last_field.is_none()
                && i.fractional_seconds_precision.is_none()
                && i.leading_precision.is_none() =>
        {
            let value = sub(&i.value)?;
            if let Some(unit) = &i.leading_field {
                let unit = unit.to_string();
                Box::new(move |row| Ok(format!("{} {unit}", scalar::text(&value(row)?)).into()))
            } else {
                value
            }
        }
        Expr::Extract { field, expr, .. } => scalar::call(
            "date_part",
            vec![constant(field.to_string().into()), sub(expr)?],
        )?,
        Expr::Position { expr, r#in } => scalar::call("strpos", vec![sub(r#in)?, sub(expr)?])?,
        Expr::Ceil { expr, field } | Expr::Floor { expr, field } => {
            ensure!(
                matches!(
                    field,
                    CeilFloorKind::DateTimeField(DateTimeField::NoDateTime)
                ),
                "unsupported rounding precision"
            );
            scalar::call(
                if matches!(e, Expr::Floor { .. }) {
                    "floor"
                } else {
                    "ceil"
                },
                vec![sub(expr)?],
            )?
        }
        Expr::Substring {
            expr,
            substring_from,
            substring_for,
            ..
        } => {
            let mut args = vec![
                sub(expr)?,
                substring_from
                    .as_deref()
                    .map(sub)
                    .transpose()?
                    .unwrap_or_else(|| constant(1.into())),
            ];
            if let Some(len) = substring_for {
                args.push(sub(len)?);
            }
            scalar::call("substr", args)?
        }
        Expr::Trim {
            expr,
            trim_where,
            trim_what,
            trim_characters,
        } => {
            let operation = match trim_where {
                Some(TrimWhereField::Leading) => "ltrim",
                Some(TrimWhereField::Trailing) => "rtrim",
                _ => "btrim",
            };
            let mut args = vec![sub(expr)?];
            if let Some(chars) = trim_what {
                args.push(sub(chars)?);
            }
            if let Some(chars) = trim_characters {
                args.extend(list(chars)?);
            }
            scalar::call(operation, args)?
        }
        Expr::UnaryOp { op, expr } => {
            let arg = sub(expr)?;
            match op {
                UnaryOperator::Not => {
                    Box::new(move |row| Ok(truth(&arg(row)?)?.map(|v| !v).into()))
                }
                UnaryOperator::Minus => {
                    Box::new(move |row| arithmetic(&Op::Minus, &0.into(), &arg(row)?))
                }
                UnaryOperator::Plus => {
                    Box::new(move |row| arithmetic(&Op::Plus, &0.into(), &arg(row)?))
                }
                _ => bail!("unsupported unary operator {op}"),
            }
        }
        Expr::IsNull(expr)
        | Expr::IsNotNull(expr)
        | Expr::IsTrue(expr)
        | Expr::IsNotTrue(expr)
        | Expr::IsFalse(expr)
        | Expr::IsNotFalse(expr)
        | Expr::IsUnknown(expr)
        | Expr::IsNotUnknown(expr) => {
            let arg = sub(expr)?;
            let neg = matches!(
                e,
                Expr::IsNotNull(_)
                    | Expr::IsNotTrue(_)
                    | Expr::IsNotFalse(_)
                    | Expr::IsNotUnknown(_)
            );
            let expected = match e {
                Expr::IsTrue(_) | Expr::IsNotTrue(_) => Value::Bool(true),
                Expr::IsFalse(_) | Expr::IsNotFalse(_) => Value::Bool(false),
                _ => Value::Null,
            };
            Box::new(move |row| Ok(((arg(row)? == expected) ^ neg).into()))
        }
        Expr::BinaryOp { op, left, right } => {
            ensure!(
                matches!(
                    op,
                    Op::Plus
                        | Op::Minus
                        | Op::Multiply
                        | Op::Divide
                        | Op::Modulo
                        | Op::StringConcat
                        | Op::And
                        | Op::Or
                        | Op::Gt
                        | Op::GtEq
                        | Op::Lt
                        | Op::LtEq
                        | Op::Eq
                        | Op::NotEq
                        | Op::Arrow
                        | Op::LongArrow
                        | Op::Question
                ),
                "unsupported binary operator {op}"
            );
            let (left, right, op) = (sub(left)?, sub(right)?, op.clone());
            Box::new(move |row| {
                let a = left(row)?;
                if matches!(op, Op::And | Op::Or) {
                    let decisive = op == Op::Or;
                    let first = truth(&a)?;
                    if first == Some(decisive) {
                        return Ok(a);
                    }
                    let b = truth(&right(row)?)?;
                    return Ok(if b == Some(decisive) {
                        decisive.into()
                    } else {
                        first.and(b).into()
                    });
                }
                let b = right(row)?;
                if a.is_null() || b.is_null() {
                    return Ok(Value::Null);
                }
                Ok(match op {
                    Op::Arrow | Op::LongArrow | Op::Question => scalar::json(
                        match op {
                            Op::Question => "json_contains",
                            Op::LongArrow => "json_as_text",
                            _ => "json_get",
                        },
                        &[a, b],
                    )?,
                    Op::StringConcat => (scalar::text(&a) + &scalar::text(&b)).into(),
                    Op::Eq => compare(&a, &b)?.is_eq().into(),
                    Op::NotEq => compare(&a, &b)?.is_ne().into(),
                    Op::Gt => compare(&a, &b)?.is_gt().into(),
                    Op::GtEq => compare(&a, &b)?.is_ge().into(),
                    Op::Lt => compare(&a, &b)?.is_lt().into(),
                    Op::LtEq => compare(&a, &b)?.is_le().into(),
                    _ => arithmetic(&op, &a, &b)?,
                })
            })
        }
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => {
            let (arg, low, high, negated) = (sub(expr)?, sub(low)?, sub(high)?, *negated);
            Box::new(move |row| {
                let (v, lo, hi) = (arg(row)?, low(row)?, high(row)?);
                if v.is_null() {
                    return Ok(Value::Null);
                }
                if (!lo.is_null() && compare(&v, &lo)?.is_lt())
                    || (!hi.is_null() && compare(&v, &hi)?.is_gt())
                {
                    Ok(negated.into())
                } else if lo.is_null() || hi.is_null() {
                    Ok(Value::Null)
                } else {
                    Ok((!negated).into())
                }
            })
        }
        Expr::InList {
            expr,
            list: items,
            negated,
        } => {
            let (arg, items, negated) = (sub(expr)?, list(items)?, *negated);
            Box::new(move |row| {
                let v = arg(row)?;
                if v.is_null() {
                    return Ok(v);
                }
                let mut missing = false;
                for item in &items {
                    let current = item(row)?;
                    if current.is_null() {
                        missing = true
                    } else if compare(&v, &current)?.is_eq() {
                        return Ok((!negated).into());
                    }
                }
                Ok(if missing { Value::Null } else { negated.into() })
            })
        }
        Expr::Like {
            expr,
            pattern,
            negated,
            any: false,
            escape_char: None,
        }
        | Expr::ILike {
            expr,
            pattern,
            negated,
            any: false,
            escape_char: None,
        } => {
            let (arg, pattern, negated) = (sub(expr)?, sub(pattern)?, *negated);
            let prefix = if matches!(e, Expr::ILike { .. }) {
                "(?is)^"
            } else {
                "(?s)^"
            };
            Box::new(move |row| {
                let (v, p) = (arg(row)?, pattern(row)?);
                if v.is_null() || p.is_null() {
                    return Ok(Value::Null);
                }
                let re = regex::escape(scalar::string(&p)?)
                    .replace('%', ".*")
                    .replace('_', ".");
                Ok(
                    (regex::Regex::new(&format!("{prefix}{re}$"))?.is_match(scalar::string(&v)?)
                        ^ negated)
                        .into(),
                )
            })
        }
        Expr::Case {
            operand,
            conditions,
            results,
            else_result,
        } => {
            let base = operand.as_deref().map(sub).transpose()?;
            let (conditions, results) = (list(conditions)?, list(results)?);
            let fallback = else_result.as_deref().map(sub).transpose()?;
            Box::new(move |row| {
                let value = base.as_ref().map(|f| f(row)).transpose()?;
                for (test, output) in conditions.iter().zip(&results) {
                    let candidate = test(row)?;
                    let hit = match &value {
                        Some(v) => {
                            !candidate.is_null() && !v.is_null() && compare(&candidate, v)?.is_eq()
                        }
                        None => truth(&candidate)? == Some(true),
                    };
                    if hit {
                        return output(row);
                    }
                }
                fallback.as_ref().map_or(Ok(Value::Null), |f| f(row))
            })
        }
        _ => bail!("unsupported SQL expression {e}"),
    })
}

fn truth(v: &Value) -> Result<Option<bool>> {
    match v {
        Value::Bool(v) => Ok(Some(*v)),
        Value::Null => Ok(None),
        _ => bail!("expected boolean"),
    }
}

pub(super) fn compare(a: &Value, b: &Value) -> Result<Ordering> {
    if let (Some(x), Some(y)) = (a.as_i64(), b.as_i64()) {
        return Ok(x.cmp(&y));
    }
    if let (Some(x), Some(y)) = (a.as_u64(), b.as_u64()) {
        return Ok(x.cmp(&y));
    }
    match (a, b) {
        (Value::String(x), Value::String(y)) => Ok(x.cmp(y)),
        (Value::Bool(x), Value::Bool(y)) => Ok(x.cmp(y)),
        (Value::Number(x), Value::Number(y)) => x
            .as_f64()
            .and_then(|x| x.partial_cmp(&y.as_f64()?))
            .context("invalid comparison"),
        _ => bail!("incompatible comparison operands"),
    }
}

fn arithmetic(op: &Op, a: &Value, b: &Value) -> Result<Value> {
    if a.is_null() || b.is_null() {
        return Ok(Value::Null);
    }
    if let (Some(x), Some(y)) = (a.as_i64(), b.as_i64()) {
        return Ok(match op {
            Op::Plus => x.checked_add(y),
            Op::Minus => x.checked_sub(y),
            Op::Multiply => x.checked_mul(y),
            Op::Divide => x.checked_div(y),
            Op::Modulo => x.checked_rem(y),
            _ => None,
        }
        .context("integer overflow or division by zero")?
        .into());
    }
    let (x, y) = (scalar::number(a)?, scalar::number(b)?);
    scalar::finite(match op {
        Op::Plus => x + y,
        Op::Minus => x - y,
        Op::Multiply => x * y,
        Op::Divide => x / y,
        Op::Modulo => x % y,
        _ => bail!("invalid arithmetic operator"),
    })
}
