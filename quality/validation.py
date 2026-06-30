"""Reusable data-quality validation framework.

The core checks are *pure functions over pandas DataFrames* so they are
trivially unit-testable with small fixtures (see tests/). A ``QualityReport``
collects ``CheckResult``s, persists them to ``meta.dq_results``, logs them, and
-- crucially -- ``raise_if_failed()`` raises on any CRITICAL failure so the
calling Airflow task fails loudly instead of passing silently.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import List, Optional

import pandas as pd

CRITICAL = "CRITICAL"
WARNING = "WARNING"


class DataQualityError(Exception):
    """Raised when one or more CRITICAL data-quality checks fail."""


@dataclass
class CheckResult:
    check_name: str
    severity: str
    passed: bool
    observed: Optional[float] = None
    expected: Optional[str] = None
    detail: str = ""


# ─────────────────────── pure check primitives ──────────────────────────
def check_not_null(df: pd.DataFrame, column: str, severity: str = CRITICAL) -> CheckResult:
    if column not in df.columns:
        return CheckResult(f"not_null[{column}]", severity, False,
                           expected="column present", detail="column missing")
    n_null = int(df[column].isna().sum())
    return CheckResult(f"not_null[{column}]", severity, n_null == 0,
                       observed=n_null, expected="0 nulls",
                       detail=f"{n_null} null values in {column}")


def check_unique(df: pd.DataFrame, column: str, severity: str = CRITICAL) -> CheckResult:
    if column not in df.columns:
        return CheckResult(f"unique[{column}]", severity, False,
                           expected="column present", detail="column missing")
    n_dupes = int(df[column].duplicated().sum())
    return CheckResult(f"unique[{column}]", severity, n_dupes == 0,
                       observed=n_dupes, expected="0 duplicate keys",
                       detail=f"{n_dupes} duplicate values in {column}")


def check_referential(child: pd.DataFrame, child_col: str,
                      parent: pd.DataFrame, parent_col: str,
                      severity: str = CRITICAL) -> CheckResult:
    name = f"referential[{child_col}->{parent_col}]"
    if child_col not in child.columns or parent_col not in parent.columns:
        return CheckResult(name, severity, False, detail="key column missing")
    valid = set(parent[parent_col].dropna())
    present = child[child_col].dropna()
    orphans = int((~present.isin(valid)).sum())
    return CheckResult(name, severity, orphans == 0, observed=orphans,
                       expected="0 orphans",
                       detail=f"{orphans} {child_col} values not found in {parent_col}")


def check_row_count(df: pd.DataFrame, min_rows: int = 1,
                    max_rows: Optional[int] = None, label: str = "table",
                    severity: str = CRITICAL) -> CheckResult:
    n = len(df)
    ok = n >= min_rows and (max_rows is None or n <= max_rows)
    return CheckResult(f"row_count[{label}]", severity, ok, observed=n,
                       expected=f">= {min_rows}" + (f", <= {max_rows}" if max_rows else ""),
                       detail=f"{n} rows")


def check_range(df: pd.DataFrame, column: str, lo: float, hi: float,
                severity: str = WARNING, allow_null: bool = True) -> CheckResult:
    name = f"range[{column} in [{lo},{hi}]]"
    if column not in df.columns:
        return CheckResult(name, severity, False, detail="column missing")
    s = df[column]
    candidates = s.dropna() if allow_null else s
    n_out = int(((candidates < lo) | (candidates > hi)).sum())
    return CheckResult(name, severity, n_out == 0, observed=n_out,
                       expected=f"all in [{lo}, {hi}]",
                       detail=f"{n_out} values outside [{lo}, {hi}] in {column}")


# ───────────────────────────── report ───────────────────────────────────
@dataclass
class QualityReport:
    stage: str
    results: List[CheckResult] = field(default_factory=list)

    def add(self, result: CheckResult) -> "QualityReport":
        self.results.append(result)
        return self

    def extend(self, results: List[CheckResult]) -> "QualityReport":
        self.results.extend(results)
        return self

    @property
    def failed(self) -> List[CheckResult]:
        return [r for r in self.results if not r.passed]

    @property
    def critical_failures(self) -> List[CheckResult]:
        return [r for r in self.failed if r.severity == CRITICAL]

    @property
    def passed(self) -> bool:
        return len(self.critical_failures) == 0

    def raise_if_failed(self) -> None:
        crit = self.critical_failures
        if crit:
            lines = "; ".join(f"{r.check_name}: {r.detail}" for r in crit)
            raise DataQualityError(
                f"{len(crit)} CRITICAL data-quality check(s) failed in "
                f"stage '{self.stage}': {lines}"
            )
