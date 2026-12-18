//! Expand grouping sets to a bounded UNION ALL over the same materialized
//! relations. Omitted keys become NULL outside aggregate arguments.
use anyhow::{Result, bail, ensure};
use sqlparser::ast::{Expr, GroupByExpr, Select, SelectItem, Value};

use super::{expr::Scope, plan::number};

const MAX_SETS: usize = 32;

pub(super) fn expand(select: &Select, scope: &Scope) -> Result<Vec<Vec<String>>> {
    let GroupByExpr::Expressions(groups, modifiers) = &select.group_by else {
        bail!("Expected GROUP BY expressions")
    };
    ensure!(modifiers.is_empty(), "Unsupported GROUP BY modifiers");
    let key = |group: &Expr| -> Result<String> {
        let expr = match group {
            Expr::Identifier(id) => select
                .projection
                .iter()
                .find_map(|p| match p {
                    SelectItem::ExprWithAlias { expr, alias }
                        if alias.value.eq_ignore_ascii_case(&id.value) =>
                    {
                        Some(expr)
                    }
                    _ => None,
                })
                .unwrap_or(group),
            Expr::Value(Value::Number(..)) => match select
                .projection
                .get((number(group)? - 1) as usize)
            {
                Some(SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. }) => e,
                _ => bail!("Invalid GROUP BY position"),
            },
            _ => group,
        };
        let term = scope.compile(expr)?;
        ensure!(
            !term.aggregate && !term.window,
            "Aggregate or window in GROUP BY"
        );
        Ok(term.sql)
    };
    let mut sets = vec![Vec::new()];
    for group in groups {
        let alternatives = match group {
            Expr::GroupingSets(items) => items
                .iter()
                .map(|set| set.iter().map(key).collect())
                .collect::<Result<Vec<Vec<_>>>>()?,
            Expr::Rollup(items) | Expr::Cube(items) => {
                let mut choices = vec![Vec::new()];
                for item in items {
                    let terms = item.iter().map(key).collect::<Result<Vec<_>>>()?;
                    let first = if matches!(group, Expr::Cube(_)) {
                        0
                    } else {
                        choices.len() - 1
                    };
                    for i in first..choices.len() {
                        ensure!(choices.len() < MAX_SETS, "Too many grouping sets");
                        let mut next = choices[i].clone();
                        next.extend_from_slice(&terms);
                        choices.push(next);
                    }
                }
                choices
            }
            Expr::Tuple(exprs) if exprs.is_empty() => vec![vec![]],
            _ => vec![vec![key(group)?]],
        };
        ensure!(
            sets.len() * alternatives.len() <= MAX_SETS,
            "Too many grouping sets"
        );
        sets = sets
            .iter()
            .flat_map(|base| {
                alternatives
                    .iter()
                    .map(move |extra| base.iter().chain(extra).cloned().collect())
            })
            .collect();
    }
    Ok(sets)
}
