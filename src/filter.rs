//! Table and column filters: `source.include_tables`, `source.exclude_tables`
//! (`database.table` patterns) and `source.exclude_columns`
//! (`database.table.column` patterns). `*` matches any run of characters
//! within one name part; matching is exact otherwise (case-sensitive, like
//! MySQL table names on Linux).

use crate::{config::SourceConfig, event::ColumnSchema};
use anyhow::{Result, bail};

#[derive(Clone, Debug, Default)]
pub struct Filters {
    include_databases: Vec<String>,
    include_tables: Vec<Vec<String>>,
    exclude_tables: Vec<Vec<String>>,
    exclude_columns: Vec<Vec<String>>,
}

/// Which decoded columns a table emits, after `exclude_columns`.
pub struct ColumnSelection {
    /// `None` when every column is emitted.
    pub mask: Option<Vec<bool>>,
    /// Excluded patterns that matched a primary-key column and were ignored.
    pub kept_primary_keys: Vec<String>,
}

impl Filters {
    pub fn new(source: &SourceConfig) -> Result<Self> {
        Ok(Self {
            include_databases: source.include_databases.clone(),
            include_tables: parse_all(&source.include_tables, 2, "source.include_tables")?,
            exclude_tables: parse_all(&source.exclude_tables, 2, "source.exclude_tables")?,
            exclude_columns: parse_all(&source.exclude_columns, 3, "source.exclude_columns")?,
        })
    }

    /// Whether row events for this table are emitted.
    pub fn table_included(&self, database: &str, table: &str) -> bool {
        let names = [database, table];
        (self.include_databases.is_empty()
            || self.include_databases.iter().any(|db| db == database))
            && (self.include_tables.is_empty()
                || self.include_tables.iter().any(|p| matches(p, &names)))
            && !self.exclude_tables.iter().any(|p| matches(p, &names))
    }

    pub fn select_columns(
        &self,
        database: &str,
        table: &str,
        columns: &[ColumnSchema],
    ) -> ColumnSelection {
        if self.exclude_columns.is_empty() {
            return ColumnSelection {
                mask: None,
                kept_primary_keys: Vec::new(),
            };
        }
        let mut kept_primary_keys = Vec::new();
        let mask: Vec<bool> = columns
            .iter()
            .map(|column| {
                let excluded = self
                    .exclude_columns
                    .iter()
                    .any(|p| matches(p, &[database, table, &column.name]));
                if excluded && column.primary_key {
                    kept_primary_keys.push(column.name.clone());
                }
                !excluded || column.primary_key
            })
            .collect();
        ColumnSelection {
            mask: mask.iter().any(|keep| !keep).then_some(mask),
            kept_primary_keys,
        }
    }
}

fn parse_all(patterns: &[String], parts: usize, field: &str) -> Result<Vec<Vec<String>>> {
    patterns
        .iter()
        .map(|pattern| {
            let split: Vec<String> = pattern.split('.').map(str::to_owned).collect();
            if split.len() != parts || split.iter().any(String::is_empty) {
                let shape = if parts == 2 {
                    "database.table"
                } else {
                    "database.table.column"
                };
                bail!("{field} entry {pattern:?} must have the form {shape} (use * as a wildcard)");
            }
            Ok(split)
        })
        .collect()
}

fn matches(pattern: &[String], names: &[&str]) -> bool {
    pattern.len() == names.len() && pattern.iter().zip(names).all(|(p, n)| glob(p, n))
}

/// `*` matches any (possibly empty) run of characters.
fn glob(pattern: &str, name: &str) -> bool {
    let (p, n): (Vec<char>, Vec<char>) = (pattern.chars().collect(), name.chars().collect());
    let (mut pi, mut ni, mut star, mut mark) = (0, 0, None, 0);
    while ni < n.len() {
        if pi < p.len() && p[pi] != '*' && p[pi] == n[ni] {
            pi += 1;
            ni += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star = Some(pi);
            mark = ni;
            pi += 1;
        } else if let Some(s) = star {
            pi = s + 1;
            mark += 1;
            ni = mark;
        } else {
            return false;
        }
    }
    p[pi..].iter().all(|c| *c == '*')
}

#[cfg(test)]
mod tests {
    use super::*;

    fn source(
        include_tables: &[&str],
        exclude_tables: &[&str],
        exclude_columns: &[&str],
    ) -> SourceConfig {
        let own = |v: &[&str]| v.iter().map(|s| s.to_string()).collect();
        SourceConfig {
            include_databases: vec!["shop".into(), "billing".into()],
            include_tables: own(include_tables),
            exclude_tables: own(exclude_tables),
            exclude_columns: own(exclude_columns),
            ..SourceConfig::default()
        }
    }

    fn column(name: &str, primary_key: bool) -> ColumnSchema {
        ColumnSchema {
            name: name.into(),
            sql_type: "int".into(),
            unsigned: false,
            binary: false,
            primary_key,
        }
    }

    #[test]
    fn glob_matches_wildcards_within_a_name() {
        assert!(glob("*", "orders"));
        assert!(glob("ord*", "orders"));
        assert!(glob("*_tmp", "orders_tmp"));
        assert!(glob("o*r*s", "orders"));
        assert!(!glob("ord*", "users"));
        assert!(!glob("orders", "orders2"));
        assert!(glob("", "") && !glob("", "x"));
    }

    #[test]
    fn table_filters_combine_database_allowlist_include_and_exclude() {
        let f = Filters::new(&source(
            &["shop.*", "billing.invoices"],
            &["shop.*_tmp"],
            &[],
        ))
        .unwrap();
        assert!(f.table_included("shop", "orders"));
        assert!(
            !f.table_included("shop", "orders_tmp"),
            "exclude wins over include"
        );
        assert!(f.table_included("billing", "invoices"));
        assert!(
            !f.table_included("billing", "payments"),
            "not in include_tables"
        );
        assert!(
            !f.table_included("crm", "invoices"),
            "database not in include_databases"
        );
        let all = Filters::new(&source(&[], &[], &[])).unwrap();
        assert!(all.table_included("billing", "payments"));
    }

    #[test]
    fn column_exclusion_never_drops_primary_key_columns() {
        let f = Filters::new(&source(
            &[],
            &[],
            &["shop.users.*password*", "shop.users.id", "*.*.ssn"],
        ))
        .unwrap();
        let columns = [
            column("id", true),
            column("email", false),
            column("password_hash", false),
            column("ssn", false),
        ];
        let selection = f.select_columns("shop", "users", &columns);
        assert_eq!(selection.mask, Some(vec![true, true, false, false]));
        assert_eq!(selection.kept_primary_keys, vec!["id".to_string()]);
        assert!(
            f.select_columns(
                "shop",
                "orders",
                &[column("id", true), column("note", false)]
            )
            .mask
            .is_none()
        );
    }

    #[test]
    fn malformed_patterns_are_rejected() {
        assert!(Filters::new(&source(&["orders"], &[], &[])).is_err());
        assert!(Filters::new(&source(&[], &[], &["shop.users"])).is_err());
        assert!(Filters::new(&source(&[], &["shop..x"], &[])).is_err());
    }
}
