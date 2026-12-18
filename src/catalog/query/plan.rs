use std::collections::HashMap;

use anyhow::{Context, Result, bail, ensure};
use rusqlite::Connection;
use sqlparser::ast::{
    Distinct, Expr, JoinConstraint, JoinOperator as Join, OrderBy, OrderByExpr, Query, Select,
    SelectItem, SetExpr, SetOperator, SetQuantifier, TableFactor, Value,
};

use super::super::Table;
use super::{
    Column, Kind,
    expr::{Scope, Term},
    snapshot::{self, Metrics},
};

pub(super) struct Planner<'a> {
    db: &'a Connection,
    warehouse: &'a str,
    bucket: &'a str,
    memory: &'a Connection,
    sources: usize,
    ctes: HashMap<String, (String, Vec<Column>)>,
    pub metrics: Metrics,
}

pub(super) fn number(expr: &Expr) -> Result<i64> {
    let Expr::Value(Value::Number(n, false)) = expr else {
        bail!("Expected a non-negative integer")
    };
    n.parse::<i64>().context("Expected a non-negative integer")
}

fn label(expr: &Expr) -> String {
    match expr {
        Expr::Identifier(id) => id.value.clone(),
        Expr::CompoundIdentifier(ids) => ids.last().unwrap().value.clone(),
        _ if expr.to_string().eq_ignore_ascii_case("count(*)") => "count(*)".to_owned(),
        _ => expr.to_string(),
    }
}

impl<'a> Planner<'a> {
    pub fn new(
        db: &'a Connection,
        warehouse: &'a str,
        bucket: &'a str,
        memory: &'a Connection,
    ) -> Self {
        Self {
            db,
            warehouse,
            bucket,
            memory,
            sources: 0,
            ctes: HashMap::new(),
            metrics: Metrics::default(),
        }
    }

    fn source(&mut self, relation: &TableFactor, scope: &mut Scope) -> Result<String> {
        self.sources += 1;
        ensure!(self.sources <= 16, "Too many table references");
        let (target, columns, alias, default) = match relation {
            TableFactor::Table {
                name,
                alias,
                args: None,
                with_hints,
                version,
                partitions,
                with_ordinality: false,
                json_path: None,
            } if with_hints.is_empty() && partitions.is_empty() => {
                let (target, columns) = match name.0.as_slice() {
                    [ns, table] => {
                        let input = Table {
                            db: self.db,
                            warehouse: self.warehouse.into(),
                            bucket: self.bucket,
                            namespace: &ns.value,
                            name: &table.value,
                        };
                        let target = format!("t{}", self.sources);
                        let columns = snapshot::materialize(
                            &input,
                            version.as_ref(),
                            self.memory,
                            &target,
                            &mut self.metrics,
                        )?;
                        (target, columns)
                    }
                    [cte] if version.is_none() => self
                        .ctes
                        .get(&cte.value.to_ascii_lowercase())
                        .context("Expected namespace.table")?
                        .clone(),
                    _ => bail!("Expected namespace.table"),
                };
                (
                    target,
                    columns,
                    alias,
                    name.0.last().unwrap().value.as_str(),
                )
            }
            TableFactor::Derived {
                lateral: false,
                subquery,
                alias,
            } => {
                let (sql, columns) = self.compile(subquery, false)?;
                (format!("({sql})"), columns, alias, "")
            }
            _ => bail!("Expected a catalog table or SELECT"),
        };
        let qualifier = if let Some(alias) = alias {
            ensure!(alias.columns.is_empty(), "Unsupported table alias columns");
            alias.name.value.as_str()
        } else {
            default
        };
        ensure!(
            qualifier.is_empty()
                || !scope
                    .tables
                    .iter()
                    .any(|(q, _)| q.eq_ignore_ascii_case(qualifier)),
            "Duplicate table alias"
        );
        let index = scope.tables.len();
        scope.tables.push((qualifier.into(), columns));
        Ok(format!("{target} AS r{index}"))
    }

    fn compile_sources(&mut self, select: &Select, scope: &mut Scope) -> Result<String> {
        ensure!(
            !select.from.is_empty(),
            "expected exactly 1 table in FROM clause"
        );
        let mut sources = Vec::new();
        for from in &select.from {
            let mut sql = self.source(&from.relation, scope)?;
            for join in &from.joins {
                ensure!(!join.global, "Unsupported GLOBAL join");
                let (kind, on) = match &join.join_operator {
                    Join::Inner(c) => ("INNER", Some(c)),
                    Join::LeftOuter(c) => ("LEFT", Some(c)),
                    Join::RightOuter(c) => ("RIGHT", Some(c)),
                    Join::FullOuter(c) => ("FULL", Some(c)),
                    Join::CrossJoin => ("CROSS", None),
                    _ => bail!("Unsupported JOIN"),
                };
                let right = self.source(&join.relation, scope)?;
                sql.push_str(&format!(" {kind} JOIN {right}"));
                if let Some(constraint) = on {
                    let JoinConstraint::On(expr) = constraint else {
                        bail!("JOIN requires ON")
                    };
                    let predicate = scope.predicate(expr, false)?;
                    sql.push_str(&format!(" ON {}", predicate.sql));
                }
            }
            sources.push(sql);
        }
        Ok(sources.join(", "))
    }

    pub fn compile(&mut self, query: &Query, outer: bool) -> Result<(String, Vec<Column>)> {
        ensure!(
            query.fetch.is_none()
                && query.locks.is_empty()
                && query.for_clause.is_none()
                && query.limit_by.is_empty()
                && query.settings.is_none()
                && query.format_clause.is_none(),
            "Unsupported query clause"
        );
        let limit = query
            .limit
            .as_ref()
            .map(number)
            .transpose()?
            .unwrap_or(if outer { 500 } else { -1 });
        ensure!(limit != 0, "minimum LIMIT is 1");
        ensure!(limit <= 10000, "maximum LIMIT is 10000");
        ensure!(
            query.offset.is_none() || query.limit.is_some(),
            "OFFSET requires LIMIT"
        );
        let offset = query
            .offset
            .as_ref()
            .map(|o| number(&o.value))
            .transpose()?
            .unwrap_or(0);
        let mut sql = String::new();
        if let Some(with) = &query.with {
            ensure!(
                outer && !with.recursive,
                "Unsupported recursive or nested WITH"
            );
            let mut terms = Vec::new();
            for cte in &with.cte_tables {
                ensure!(
                    cte.from.is_none()
                        && cte.materialized.is_none()
                        && cte.alias.columns.is_empty(),
                    "Unsupported CTE options"
                );
                let (part, columns) = self.compile(&cte.query, false)?;
                let target = format!("w{}", terms.len());
                terms.push(format!("{target} AS ({part})"));
                ensure!(
                    self.ctes
                        .insert(cte.alias.name.value.to_ascii_lowercase(), (target, columns))
                        .is_none(),
                    "Duplicate CTE"
                );
            }
            sql.push_str(&format!("WITH {} ", terms.join(", ")));
        }
        let (body, schema) = self.set(&query.body, query.order_by.as_ref(), 0)?;
        sql.push_str(&body);
        ensure!(sql.len() <= 1 << 20, "Query expansion budget exceeded");
        if limit > 0 {
            sql.push_str(&format!(" LIMIT {limit} OFFSET {offset}"));
        }
        Ok((sql, schema))
    }

    fn set(
        &mut self,
        body: &SetExpr,
        order: Option<&OrderBy>,
        depth: usize,
    ) -> Result<(String, Vec<Column>)> {
        ensure!(depth < 32, "Set operation nesting limit exceeded");
        let (mut sql, schema) = match body {
            SetExpr::Select(select) => return self.selection(select, order),
            SetExpr::Query(q) => {
                let (inner, columns) = self.compile(q, false)?;
                (format!("SELECT * FROM ({inner})"), columns)
            }
            SetExpr::SetOperation {
                op,
                set_quantifier,
                left,
                right,
            } => {
                let operator = match (op, set_quantifier) {
                    (SetOperator::Union, SetQuantifier::All) => "UNION ALL",
                    (SetOperator::Union, SetQuantifier::None | SetQuantifier::Distinct) => "UNION",
                    (SetOperator::Intersect, SetQuantifier::None | SetQuantifier::Distinct) => {
                        "INTERSECT"
                    }
                    (SetOperator::Except, SetQuantifier::None | SetQuantifier::Distinct) => {
                        "EXCEPT"
                    }
                    _ => bail!("Unsupported set operation quantifier"),
                };
                let (a, mut columns) = self.set(left, None, depth + 1)?;
                let (b, other) = self.set(right, None, depth + 1)?;
                ensure!(
                    columns.len() == other.len(),
                    "Set operands require the same number of columns"
                );
                let mut fields = Vec::new();
                for (i, (col, rhs)) in columns.iter_mut().zip(other).enumerate() {
                    col.kind = col.kind.common(rhs.kind)?;
                    ensure!(!col.kind.nested(), "Set operations require scalar columns");
                    // Widen before comparison. Otherwise two distinct SQLite
                    // integers can decode to the same Float64 after UNION.
                    fields.push(if col.kind == Kind::Float64 {
                        format!("CAST(c{i} AS REAL) AS c{i}")
                    } else {
                        format!("c{i}")
                    });
                }
                let projection = fields.join(", ");
                // SQLite gives all operators the same precedence. Preserve the
                // AST, including branch-local sorts, limits and grouping sets.
                (
                    format!(
                        "SELECT {projection} FROM ({a}) {operator} SELECT {projection} FROM ({b})"
                    ),
                    columns,
                )
            }
            _ => bail!("Expected a read-only SELECT"),
        };
        if let Some(order) = order {
            ensure!(order.interpolate.is_none(), "Unsupported ORDER BY");
            let mut keys = Vec::new();
            for item in &order.exprs {
                let index = match &item.expr {
                    Expr::Identifier(id) => schema
                        .iter()
                        .position(|c| c.name.eq_ignore_ascii_case(&id.value))
                        .context("Unknown set output column")?,
                    expr => {
                        let n = number(expr)?;
                        ensure!(
                            (1..=schema.len() as i64).contains(&n),
                            "Invalid ORDER BY position"
                        );
                        n as usize - 1
                    }
                };
                ensure!(!schema[index].kind.nested(), "Cannot sort nested values");
                keys.push(sort(&(index + 1).to_string(), item)?);
            }
            sql.push_str(&format!(" ORDER BY {}", keys.join(", ")));
        }
        Ok((sql, schema))
    }

    fn selection(
        &mut self,
        select: &Select,
        order: Option<&OrderBy>,
    ) -> Result<(String, Vec<Column>)> {
        let mut sql = String::new();
        ensure!(select.into.is_none(), "only read-only queries are allowed");
        ensure!(
            select.named_window.is_empty(),
            "unsupported feature: WINDOW clause is not supported"
        );
        ensure!(
            select.top.is_none()
                && select.lateral_views.is_empty()
                && select.prewhere.is_none()
                && select.cluster_by.is_empty()
                && select.distribute_by.is_empty()
                && select.sort_by.is_empty()
                && select.value_table_mode.is_none()
                && select.connect_by.is_none(),
            "Unsupported SELECT clause"
        );
        let distinct = match &select.distinct {
            None => "",
            Some(Distinct::Distinct) => "DISTINCT ",
            _ => bail!("Unsupported DISTINCT ON"),
        };
        let mut scope = Scope::default();
        let from = self.compile_sources(select, &mut scope)?;
        let filter = select
            .selection
            .as_ref()
            .map(|e| scope.predicate(e, false))
            .transpose()?;
        let sets = super::grouping::expand(select, &scope)?;
        let multiple = sets.len() > 1;
        ensure!(
            !multiple || distinct.is_empty(),
            "DISTINCT across grouping sets is unsupported"
        );
        let mut schema = Vec::new();
        let mut order_by = String::new();
        for (i, set) in sets.iter().enumerate() {
            if i > 0 {
                sql.push_str(" UNION ALL ");
            }
            scope.groups.clone_from(set);
            scope.omitted = sets
                .iter()
                .flatten()
                .filter(|key| !set.contains(key))
                .cloned()
                .collect();
            scope.aliases.clear();
            let (part, columns, sorts) =
                scope.select(order, select, &from, filter.as_ref(), distinct, multiple)?;
            ensure!(
                sql.len() + part.len() <= 1 << 20,
                "Query expansion budget exceeded"
            );
            sql.push_str(&part);
            schema = columns;
            order_by = sorts;
        }
        sql.push_str(&order_by);
        Ok((sql, schema))
    }
}

pub(super) fn sort(key: &str, item: &OrderByExpr) -> Result<String> {
    ensure!(item.with_fill.is_none(), "Unsupported WITH FILL");
    let direction = if item.asc == Some(false) {
        "DESC"
    } else {
        "ASC"
    };
    let nulls = if item.nulls_first.unwrap_or(false) {
        "FIRST"
    } else {
        "LAST"
    };
    Ok(format!("{key} {direction} NULLS {nulls}"))
}

impl Scope {
    fn select(
        &mut self,
        order: Option<&OrderBy>,
        select: &Select,
        from: &str,
        filter: Option<&Term>,
        distinct: &str,
        multiple: bool,
    ) -> Result<(String, Vec<Column>, String)> {
        let mut sql = String::new();
        let mut order_by = String::new();
        let mut outputs = Vec::new();
        for item in &select.projection {
            match item {
                SelectItem::UnnamedExpr(expr) => {
                    let term = self.compile(expr)?;
                    outputs.push((label(expr), term));
                }
                SelectItem::ExprWithAlias { expr, alias } => {
                    outputs.push((alias.value.clone(), self.compile(expr)?))
                }
                SelectItem::Wildcard(opts) | SelectItem::QualifiedWildcard(_, opts) => {
                    ensure!(
                        opts == &Default::default(),
                        "Unsupported wildcard modifiers"
                    );
                    let mut found = false;
                    for (i, (name, columns)) in self.tables.iter().enumerate() {
                        if let SelectItem::QualifiedWildcard(q, _) = item
                            && !(q.0.len() == 1 && q.0[0].value.eq_ignore_ascii_case(name))
                        {
                            continue;
                        }
                        found = true;
                        for (j, col) in columns.iter().enumerate() {
                            outputs.push((col.name.clone(), self.column(i, j, col.kind)));
                        }
                    }
                    ensure!(found, "Unknown table alias");
                }
            }
        }
        ensure!(!outputs.is_empty(), "Empty projection");
        let mut schema = Vec::new();
        let mut fields = Vec::new();
        for (i, (name, term)) in outputs.iter().enumerate() {
            ensure!(
                !name.is_empty()
                    && self
                        .aliases
                        .insert(name.to_ascii_lowercase(), term.clone())
                        .is_none(),
                "Duplicate or empty output name, use AS to disambiguate"
            );
            schema.push(Column {
                name: name.clone(),
                kind: term.kind,
            });
            fields.push(format!("{} AS c{i}", term.sql));
        }
        let mut clauses = format!(" FROM {from}");
        if let Some(filter) = filter {
            clauses.push_str(&format!(" WHERE {}", filter.sql));
        }
        if !self.groups.is_empty() {
            clauses.push_str(&format!(" GROUP BY {}", self.groups.join(", ")));
        }
        let mut terms: Vec<Term> = outputs.into_iter().map(|(_, t)| t).collect();
        if let Some(having) = &select.having {
            let term = self.predicate(having, true)?;
            clauses.push_str(&format!(" HAVING {}", term.sql));
            terms.push(term);
        }
        let qualify = select.qualify.is_some();
        if let Some(expr) = &select.qualify {
            let term = self.compile(expr)?;
            term.boolean()?;
            ensure!(
                term.window || terms.iter().any(|t| t.window),
                "QUALIFY requires a window function"
            );
            fields.push(format!("{} AS keep_row", term.sql));
            terms.push(term);
        }
        if let Some(order) = order {
            ensure!(order.interpolate.is_none(), "Unsupported ORDER BY");
            let mut sorts = Vec::new();
            for item in &order.exprs {
                let term = match &item.expr {
                    Expr::Value(Value::Number(..)) => {
                        let pos = number(&item.expr)?;
                        ensure!(
                            (1..=schema.len() as i64).contains(&pos),
                            "Invalid ORDER BY position"
                        );
                        terms[pos as usize - 1].clone()
                    }
                    e => self.compile(e)?,
                };
                ensure!(!term.kind.nested(), "Cannot sort nested values");
                let key = if multiple {
                    let index = terms[..schema.len()]
                        .iter()
                        .position(|t| t.sql == term.sql)
                        .context("ORDER BY across grouping sets requires a projected expression")?;
                    (index + 1).to_string()
                } else if qualify {
                    let key = format!("s{}", sorts.len());
                    fields.push(format!("{} AS {key}", term.sql));
                    key
                } else {
                    term.sql.clone()
                };
                sorts.push(sort(&key, item)?);
                terms.push(term);
            }
            order_by = format!(" ORDER BY {}", sorts.join(", "));
        }
        let grouped = !self.groups.is_empty() || terms.iter().any(|t| t.aggregate);
        ensure!(
            !multiple || grouped,
            "Empty grouping set requires an aggregate"
        );
        ensure!(
            grouped || select.having.is_none(),
            "HAVING requires grouping or an aggregate"
        );
        ensure!(
            !grouped || !terms.iter().any(|t| t.bare),
            "Column must appear in GROUP BY or an aggregate"
        );
        ensure!(
            !multiple || !terms.iter().any(|t| t.window),
            "Windows across grouping sets are unsupported"
        );
        let projection = fields.join(", ");
        if qualify {
            // QUALIFY runs after window evaluation and before DISTINCT, sort and limit.
            let visible = (0..schema.len())
                .map(|i| format!("c{i}"))
                .collect::<Vec<_>>()
                .join(", ");
            sql.push_str(&format!(
                "SELECT {distinct}{visible} FROM (SELECT {projection}{clauses}) WHERE keep_row"
            ));
        } else {
            sql.push_str(&format!("SELECT {distinct}{projection}{clauses}"));
        }
        Ok((sql, schema, order_by))
    }
}
