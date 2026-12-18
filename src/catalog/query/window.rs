//! Compile only inline window clauses. Identifiers, sort keys and bounds all
//! pass through the same checks as the surrounding SELECT.
use super::{
    expr::{Scope, Term},
    plan::{number, sort},
};
use anyhow::{Result, bail, ensure};
use sqlparser::ast::{
    Expr, FunctionArg, FunctionArgExpr, WindowFrameBound as Bound, WindowFrameUnits, WindowType,
};

pub(super) fn check_position(name: &str, args: &[FunctionArg]) -> Result<()> {
    let (index, min) = match name {
        "ntile" => (0, 1),
        "nth_value" => (1, 1),
        "lag" | "lead" if args.len() > 1 => (1, 0),
        _ => return Ok(()),
    };
    let Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(expr))) = args.get(index) else {
        bail!("Missing position for {name}");
    };
    ensure!(number(expr)? >= min, "Invalid position for {name}");
    Ok(())
}

fn bound(value: &Bound) -> Result<(String, i128)> {
    Ok(match value {
        Bound::CurrentRow => ("CURRENT ROW".into(), 0),
        Bound::Preceding(None) => ("UNBOUNDED PRECEDING".into(), i128::MIN),
        Bound::Following(None) => ("UNBOUNDED FOLLOWING".into(), i128::MAX),
        Bound::Preceding(Some(n)) => {
            let n = number(n)?;
            (format!("{n} PRECEDING"), -i128::from(n))
        }
        Bound::Following(Some(n)) => {
            let n = number(n)?;
            (format!("{n} FOLLOWING"), i128::from(n))
        }
    })
}

impl Scope {
    pub(super) fn window(
        &self,
        over: &WindowType,
        parts: &mut Vec<Term>,
        depth: usize,
    ) -> Result<String> {
        let WindowType::WindowSpec(spec) = over else {
            bail!("Named windows are unsupported")
        };
        ensure!(spec.window_name.is_none(), "Named windows are unsupported");
        let mut key = |expr: &Expr| -> Result<String> {
            let term = self.expression(expr, false, depth)?;
            ensure!(!term.window && !term.kind.nested(), "Invalid window key");
            let sql = term.sql.clone();
            parts.push(term);
            Ok(sql)
        };
        let mut clauses = Vec::new();
        if !spec.partition_by.is_empty() {
            let keys = spec
                .partition_by
                .iter()
                .map(&mut key)
                .collect::<Result<Vec<_>>>()?;
            clauses.push(format!("PARTITION BY {}", keys.join(", ")));
        }
        if !spec.order_by.is_empty() {
            let keys = spec
                .order_by
                .iter()
                .map(|item| sort(&key(&item.expr)?, item))
                .collect::<Result<Vec<_>>>()?;
            clauses.push(format!("ORDER BY {}", keys.join(", ")));
        }
        if let Some(frame) = &spec.window_frame {
            let (start, a) = bound(&frame.start_bound)?;
            let (end, b) = bound(frame.end_bound.as_ref().unwrap_or(&Bound::CurrentRow))?;
            ensure!(
                a <= b && a != i128::MAX && b != i128::MIN,
                "Invalid window frame"
            );
            let offset = |value: &Bound| {
                matches!(value, Bound::Preceding(Some(_)) | Bound::Following(Some(_)))
            };
            if frame.units == WindowFrameUnits::Range
                && (offset(&frame.start_bound) || frame.end_bound.as_ref().is_some_and(offset))
            {
                ensure!(
                    spec.order_by.len() == 1 && parts.last().is_some_and(|t| t.kind.numeric()),
                    "RANGE offsets require one numeric sort key"
                );
            }
            clauses.push(format!("{} BETWEEN {start} AND {end}", frame.units));
        }
        Ok(format!(" OVER ({})", clauses.join(" ")))
    }
}
