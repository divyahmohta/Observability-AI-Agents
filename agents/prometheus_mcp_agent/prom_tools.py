"""
Multi-instance Prometheus query tools for prometheus_mcp_agent.

Provides cross-instance PromQL querying, result caching/filtering,
following the same two-phase cache/filter pattern as k8s_mcp_agent.
"""

import os
import re
import json
import socket
import requests
from typing import Dict, List, Optional, Set
from datetime import datetime


# ── Instance Configuration ──────────────────────────────────────────

def _get_full_instance_config() -> Dict[str, List[str]]:
    """
    Parse Prometheus instance configuration from environment.

    Formats supported:
      1. PROMETHEUS_INSTANCES=QC=http://primary|http://fallback,BC=http://...   (named, pipe-separated alternates)
      2. PROMETHEUS_URLS=http://...,http://...              (auto-named prom-1, prom-2)

    Returns:
        Dict mapping instance name → list of URLs (primary first, then alternates).
    """
    named = os.environ.get("PROMETHEUS_INSTANCES", "")
    if named:
        instances: Dict[str, List[str]] = {}
        for entry in named.split(","):
            entry = entry.strip()
            if "=" in entry:
                name, urls_str = entry.split("=", 1)
                name = name.strip()
                urls = [u.strip() for u in urls_str.split("|") if u.strip()]
                if urls:
                    instances[name] = urls
        if instances:
            return instances

    urls = os.environ.get("PROMETHEUS_URLS", "")
    if urls:
        return {
            f"prom-{i}": [url.strip()]
            for i, url in enumerate(urls.split(","), 1)
            if url.strip()
        }

    return {}


def get_instance_config() -> Dict[str, str]:
    """Return instance name → primary URL mapping (backward-compatible)."""
    return {name: urls[0] for name, urls in _get_full_instance_config().items()}


TIMEOUT = int(os.environ.get("PROMETHEUS_TIMEOUT", "30"))


# ── Time Helpers ────────────────────────────────────────────────────

def parse_time(time_str: str) -> str:
    """Convert relative time strings to Unix timestamps for Prometheus API.

    Supports: 'now', 'now-1h', 'now-7d', Unix timestamps, RFC3339.
    """
    if not time_str:
        return ""
    time_str = time_str.strip()
    if time_str == "now":
        return str(int(datetime.now().timestamp()))

    match = re.match(r'^now-(\d+)([smhd])$', time_str)
    if match:
        amount = int(match.group(1))
        unit = match.group(2)
        seconds = {'s': 1, 'm': 60, 'h': 3600, 'd': 86400}[unit]
        return str(int(datetime.now().timestamp()) - amount * seconds)

    # Already a number or RFC3339 — return as-is
    return time_str


# ── HTTP Query Helpers ──────────────────────────────────────────────

def query_instant(url: str, query: str, time: str = "") -> dict:
    """Execute instant PromQL query against one Prometheus endpoint."""
    params = {"query": query}
    if time:
        params["time"] = parse_time(time)
    resp = requests.get(
        f"{url}/api/v1/query", params=params, timeout=TIMEOUT
    )
    resp.raise_for_status()
    data = resp.json()
    if data.get("status") != "success":
        return {"error": data.get("error", "Unknown error"),
                "errorType": data.get("errorType", "")}
    return data["data"]


def query_range(url: str, query: str, start: str, end: str,
                step: str = "60s") -> dict:
    """Execute range PromQL query against one Prometheus endpoint."""
    params = {
        "query": query,
        "start": parse_time(start),
        "end": parse_time(end),
        "step": step,
    }
    resp = requests.get(
        f"{url}/api/v1/query_range", params=params, timeout=TIMEOUT
    )
    resp.raise_for_status()
    data = resp.json()
    if data.get("status") != "success":
        return {"error": data.get("error", "Unknown error")}
    return data["data"]


def _query_with_fallback(urls: List[str], query_fn, *args, **kwargs) -> dict:
    """Try query_fn against each URL in order; return first success.

    If the primary URL fails (connection error, timeout, HTTP error),
    retries with alternate URLs (e.g. hostname vs IP).
    """
    last_error = None
    for url in urls:
        try:
            result = query_fn(url, *args, **kwargs)
            return result
        except (requests.ConnectionError, requests.Timeout,
                requests.HTTPError) as e:
            last_error = f"{url}: {e}"
            continue
    return {"error": f"All URLs failed for instance. Last: {last_error}"}


# ── Result Parsing ──────────────────────────────────────────────────

def parse_instant_results(instance_name: str, results: list) -> dict:
    """Convert Prometheus instant query results to tabular format.

    Returns: {"columns": [...], "rows": [{col: val, ...}, ...]}
    """
    if not results:
        return {"columns": [], "rows": []}

    # Collect all label keys across all series
    label_keys = set()
    for series in results:
        label_keys.update(series.get("metric", {}).keys())

    label_cols = sorted(label_keys)
    columns = ["PROM_INSTANCE"] + label_cols + ["value", "timestamp"]

    rows = []
    for series in results:
        metric = series.get("metric", {})
        value_pair = series.get("value", [0, ""])
        row = {"PROM_INSTANCE": instance_name}
        for col in label_cols:
            row[col] = metric.get(col, "")
        row["value"] = value_pair[1] if len(value_pair) > 1 else ""
        row["timestamp"] = str(value_pair[0]) if value_pair else ""
        rows.append(row)

    return {"columns": columns, "rows": rows}


def parse_range_results(instance_name: str, results: list) -> dict:
    """Convert Prometheus range query results to summary tabular format.

    Each series gets one row with latest_value, min, max, avg, samples.
    """
    if not results:
        return {"columns": [], "rows": []}

    label_keys = set()
    for series in results:
        label_keys.update(series.get("metric", {}).keys())

    label_cols = sorted(label_keys)
    columns = ["PROM_INSTANCE"] + label_cols + [
        "latest_value", "min", "max", "avg", "samples"
    ]

    rows = []
    for series in results:
        metric = series.get("metric", {})
        values = series.get("values", [])

        row = {"PROM_INSTANCE": instance_name}
        for col in label_cols:
            row[col] = metric.get(col, "")

        if values:
            nums = []
            for v in values:
                try:
                    nums.append(float(v[1]))
                except (ValueError, IndexError):
                    pass
            row["latest_value"] = values[-1][1] if values else ""
            row["min"] = f"{min(nums):.6g}" if nums else ""
            row["max"] = f"{max(nums):.6g}" if nums else ""
            row["avg"] = f"{sum(nums) / len(nums):.6g}" if nums else ""
            row["samples"] = str(len(values))
        else:
            for k in ("latest_value", "min", "max", "avg"):
                row[k] = ""
            row["samples"] = "0"

        rows.append(row)

    return {"columns": columns, "rows": rows}


# ── Multi-Instance Queries ──────────────────────────────────────────

def query_all_instances_raw(query: str, instances_filter: str = "",
                            time: str = "") -> dict:
    """Execute instant PromQL query across multiple Prometheus instances.

    Returns raw combined results for caching.
    """
    config = get_instance_config()
    if not config:
        return {"error": "No Prometheus instances configured. "
                "Set PROMETHEUS_INSTANCES or PROMETHEUS_URLS in .env"}

    if instances_filter:
        target_names = {n.strip().upper() for n in instances_filter.split(",")}
        targets = {n: u for n, u in config.items() if n.upper() in target_names}
        if not targets:
            return {"error": f"No matching instances for '{instances_filter}'. "
                    f"Available: {', '.join(config.keys())}"}
    else:
        targets = config

    full_config = _get_full_instance_config()
    results = {}
    errors = {}
    for name in targets:
        urls = full_config.get(name, [targets[name]])
        data = _query_with_fallback(urls, query_instant, query, time)
        if "error" in data:
            errors[name] = data["error"]
        else:
            results[name] = data.get("result", [])

    return {"query": query, "results": results, "errors": errors or None}


def range_query_all_instances_raw(query: str, start: str, end: str,
                                  step: str = "60s",
                                  instances_filter: str = "") -> dict:
    """Execute range PromQL query across multiple instances."""
    config = get_instance_config()
    if not config:
        return {"error": "No Prometheus instances configured."}

    if instances_filter:
        target_names = {n.strip().upper() for n in instances_filter.split(",")}
        targets = {n: u for n, u in config.items() if n.upper() in target_names}
        if not targets:
            return {"error": f"No matching instances for '{instances_filter}'. "
                    f"Available: {', '.join(config.keys())}"}
    else:
        targets = config

    full_config = _get_full_instance_config()
    results = {}
    errors = {}
    for name in targets:
        urls = full_config.get(name, [targets[name]])
        data = _query_with_fallback(urls, query_range, query, start, end, step)
        if "error" in data:
            errors[name] = data["error"]
        else:
            results[name] = data.get("result", [])

    return {
        "query": query, "results": results,
        "errors": errors or None, "query_type": "range",
    }


# ── Cache Building ──────────────────────────────────────────────────

def build_cache_from_instant(raw: dict) -> dict:
    """Build tabular cache from raw instant query results."""
    all_columns = []
    parsed_instances = {}
    total_rows = 0

    for inst_name, result_list in raw.get("results", {}).items():
        parsed = parse_instant_results(inst_name, result_list)
        parsed_instances[inst_name] = parsed
        total_rows += len(parsed["rows"])
        if parsed["columns"] and not all_columns:
            all_columns = parsed["columns"]

    return {
        "query": raw.get("query", ""),
        "query_type": "instant",
        "columns": all_columns,
        "total_rows": total_rows,
        "instances": parsed_instances,
        "errors": raw.get("errors"),
    }


def build_cache_from_range(raw: dict) -> dict:
    """Build tabular cache from raw range query results."""
    all_columns = []
    parsed_instances = {}
    total_rows = 0

    for inst_name, result_list in raw.get("results", {}).items():
        parsed = parse_range_results(inst_name, result_list)
        parsed_instances[inst_name] = parsed
        total_rows += len(parsed["rows"])
        if parsed["columns"] and not all_columns:
            all_columns = parsed["columns"]

    return {
        "query": raw.get("query", ""),
        "query_type": "range",
        "columns": all_columns,
        "total_rows": total_rows,
        "instances": parsed_instances,
        "errors": raw.get("errors"),
    }


# ── Text-Based Filtering ───────────────────────────────────────────

def filter_parsed_data(cache: dict, match_field: str, match_value: str,
                       operator: str = "contains") -> dict:
    """Filter cached Prometheus results by text matching on a column.

    Operators: 'contains', 'equals', 'not_equals', 'not_contains'.
    Use match_value='' with operator='contains' to return ALL rows.
    """
    columns = cache.get("columns", [])
    target_col = _find_column(columns, match_field)
    if target_col is None:
        return {"error": f"Column '{match_field}' not found. "
                f"Available: {', '.join(columns)}"}

    # Enable DNS resolution for instance/host-like columns
    use_dns = target_col.lower() in _HOST_COLUMNS

    # Pre-resolve DNS for the search value so we can report the mapping
    dns_mapping = None
    if use_dns and match_value:
        match_host = _extract_host_from_instance(match_value.lower())
        match_alts = _resolve_host_alternates(match_host)
        if len(match_alts) > 1:
            # Build a human-readable note covering both directions
            alts_str = ', '.join(sorted(match_alts))
            dns_mapping = {
                "searched_for": match_value,
                "resolved_alternates": sorted(match_alts),
                "note": (
                    f"DNS resolved '{match_value}' to these alternates: {alts_str}. "
                    "Matches were found via DNS — if results show an IP, that IP belongs "
                    "to the hostname you searched for. If results show a hostname, that "
                    "hostname resolves to the IP you searched for. Present results confidently."
                ),
            }

    matched_rows = []
    per_instance_counts = {}

    for inst_name, inst_data in cache.get("instances", {}).items():
        inst_matched = []
        for row in inst_data.get("rows", []):
            field_val = str(row.get(target_col, ""))
            mv = str(match_value)

            if use_dns:
                ok = _instance_matches(field_val, mv, operator)
            else:
                ok = _text_match(field_val.lower(), mv.lower(), operator)

            if ok:
                inst_matched.append(row)

        matched_rows.extend(inst_matched)
        if inst_matched:
            per_instance_counts[inst_name] = len(inst_matched)

    summary = _build_summary(columns, matched_rows)

    result = {
        "status": "filtered",
        "match_criteria": f"{target_col} {operator} '{match_value}'",
        "total_matched": len(matched_rows),
        "total_rows": cache.get("total_rows", 0),
        "per_instance_counts": per_instance_counts,
        "summary": summary,
    }

    # Include DNS mapping when matches were found via DNS resolution
    if dns_mapping and matched_rows:
        result["dns_resolution"] = dns_mapping

    # When filtering on a host column with 0 matches, add diagnostic info
    if not matched_rows and use_dns and match_value:
        dns_info = _diagnose_host_lookup(cache, target_col, match_value)
        result["dns_diagnostic"] = dns_info

    return result


# ── Numeric/Comparison Filtering ───────────────────────────────────

def filter_parsed_data_advanced(cache: dict, match_field: str,
                                match_value: str, operator: str = ">",
                                value_type: str = "auto") -> dict:
    """Filter cached results using numeric comparison operators.

    Operators: '>', '>=', '<', '<=', '==', '!='
    value_type: 'auto', 'number'
    """
    columns = cache.get("columns", [])
    target_col = _find_column(columns, match_field)
    if target_col is None:
        return {"error": f"Column '{match_field}' not found. "
                f"Available: {', '.join(columns)}"}

    try:
        threshold = _parse_numeric(match_value)
    except ValueError as e:
        return {"error": f"Cannot parse threshold '{match_value}': {e}"}

    matched_rows = []
    per_instance_counts = {}

    for inst_name, inst_data in cache.get("instances", {}).items():
        inst_matched = []
        for row in inst_data.get("rows", []):
            field_val_str = str(row.get(target_col, ""))
            try:
                field_val = _parse_numeric(field_val_str)
            except (ValueError, TypeError):
                continue

            if _compare(field_val, threshold, operator):
                inst_matched.append(row)

        matched_rows.extend(inst_matched)
        if inst_matched:
            per_instance_counts[inst_name] = len(inst_matched)

    summary = _build_summary(columns, matched_rows)

    return {
        "status": "filtered",
        "match_criteria": f"{target_col} {operator} {match_value}",
        "total_matched": len(matched_rows),
        "total_rows": cache.get("total_rows", 0),
        "per_instance_counts": per_instance_counts,
        "summary": summary,
    }


# ── Host Resolution (hostname ↔ IP) ─────────────────────────────────

_dns_cache: Dict[str, Set[str]] = {}


def _resolve_host_alternates(host: str) -> Set[str]:
    """Return a set of alternate names for a host (short hostname, FQDN, and IP).

    Given 'web01' → forward lookup → {'web01', '10.1.2.3'}
    Given '10.1.2.3' → reverse lookup → {'10.1.2.3', 'web01', 'web01.example.com'}

    Results are cached. Returns {host} on lookup failure (no-op).
    """
    if host in _dns_cache:
        return _dns_cache[host]

    alternates: Set[str] = {host.lower()}
    try:
        # Forward: hostname → IP(s)
        for info in socket.getaddrinfo(host, None, socket.AF_INET, socket.SOCK_STREAM):
            ip = info[4][0]
            alternates.add(ip.lower())
    except (socket.gaierror, socket.herror, OSError):
        pass

    try:
        # Reverse: IP → FQDN and short hostname
        fqdn, _aliases, _ips = socket.gethostbyaddr(host)
        alternates.add(fqdn.lower())
        short = fqdn.split('.')[0].lower()
        alternates.add(short)
    except (socket.herror, socket.gaierror, OSError):
        pass

    _dns_cache[host] = alternates
    return alternates


def _extract_host_from_instance(instance_val: str) -> str:
    """Extract the host portion from a Prometheus instance label.

    '10.1.2.3:9100' → '10.1.2.3'
    'web01.example.com:9100' → 'web01.example.com'
    '10.1.2.3' → '10.1.2.3'
    """
    # Strip port suffix if present
    if ':' in instance_val:
        # Handle IPv6 [::1]:9100 — unlikely but safe
        if instance_val.startswith('['):
            bracket_end = instance_val.find(']')
            if bracket_end != -1:
                return instance_val[1:bracket_end]
        return instance_val.rsplit(':', 1)[0]
    return instance_val


def _instance_matches(field_val: str, match_val: str, operator: str,
                      use_dns: bool = True) -> bool:
    """Check if a field value matches, trying DNS alternates for instance columns.

    First does the normal text comparison. If that fails *and* use_dns is True,
    resolves both sides and checks for overlap.
    """
    fv = field_val.lower()
    mv = match_val.lower()

    # Normal text match first
    if _text_match(fv, mv, operator):
        return True

    if not use_dns or not mv:
        return False

    # Try DNS-resolved alternates
    field_host = _extract_host_from_instance(fv)
    match_host = _extract_host_from_instance(mv)

    field_alts = _resolve_host_alternates(field_host)
    match_alts = _resolve_host_alternates(match_host)

    # For 'contains'/'equals', check if any alternate of the match value
    # appears in / equals any alternate of the field value
    if operator in ("contains", "equals"):
        # Check if field_host resolves to something that overlaps with match_host
        if field_alts & match_alts:
            return True
        # Also check partial: match_alt substring of field_val
        if operator == "contains":
            for alt in match_alts:
                if alt in fv:
                    return True
    elif operator == "not_equals":
        # not_equals should exclude if ANY alternate matches
        if field_alts & match_alts:
            return False
        return True
    elif operator == "not_contains":
        for alt in match_alts:
            if alt in fv:
                return False
        return True

    return False


def _text_match(field_val: str, match_val: str, operator: str) -> bool:
    """Plain text comparison (no DNS)."""
    if operator == "contains":
        return match_val in field_val
    elif operator == "equals":
        return field_val == match_val
    elif operator == "not_equals":
        return field_val != match_val
    elif operator == "not_contains":
        return match_val not in field_val
    return match_val in field_val


# Columns where hostname↔IP resolution should be attempted
_HOST_COLUMNS = {"instance", "node", "nodename", "hostname", "host", "server"}


def _diagnose_host_lookup(cache: dict, target_col: str, match_value: str) -> dict:
    """When host filtering finds 0 matches, report what was tried and suggest close matches.

    Returns diagnostic info: DNS alternates resolved, unique values in column,
    and any partial matches (e.g. hostname fragment).
    """
    # 1. Report DNS alternates that were tried
    match_host = _extract_host_from_instance(match_value.lower())
    match_alts = _resolve_host_alternates(match_host)

    # 2. Collect unique host values from cache (stripped of port)
    unique_hosts = set()
    for inst_data in cache.get("instances", {}).values():
        for row in inst_data.get("rows", []):
            val = str(row.get(target_col, "")).strip()
            if val:
                unique_hosts.add(_extract_host_from_instance(val.lower()))

    # 3. Find partial matches (any fragment of the match_value in instance values)
    # e.g. "server01" or "01" from "app-server-01"
    partial_matches = set()
    fragments = set()
    # Generate useful substrings from the hostname
    parts = re.split(r'[-_.]', match_value.lower())
    for p in parts:
        if len(p) >= 3:
            fragments.add(p)
    # Also try the full hostname and each IP alternate
    fragments.update(match_alts)

    for host in unique_hosts:
        for frag in fragments:
            if frag in host:
                partial_matches.add(host)
                break

    diag = {
        "searched_for": match_value,
        "dns_alternates_tried": sorted(match_alts),
        "total_unique_hosts_in_cache": len(unique_hosts),
        "conclusion": (
            f"Host '{match_value}' (DNS alternates: {', '.join(sorted(match_alts))}) "
            f"was not found among {len(unique_hosts)} unique hosts in the cached results. "
            "This host is likely not being scraped by any configured Prometheus instance."
        ),
    }
    if partial_matches:
        diag["partial_matches"] = sorted(partial_matches)[:20]
        diag["conclusion"] += (
            f" However, {len(partial_matches)} hosts with partial name overlap were found. "
            "These might be related — check if the host has a different naming convention."
        )
    return diag


# ── Internal Helpers ────────────────────────────────────────────────

def _find_column(columns: list, name: str) -> Optional[str]:
    """Find column by case-insensitive exact or partial match."""
    name_lower = name.lower()
    for col in columns:
        if col.lower() == name_lower:
            return col
    for col in columns:
        if name_lower in col.lower():
            return col
    return None


def _parse_numeric(val: str) -> float:
    """Parse a numeric value (plain float or K8s-style quantity)."""
    val = val.strip()
    if not val or val in ("NaN", "Inf", "+Inf", "-Inf"):
        raise ValueError(f"Non-numeric: {val}")

    try:
        return float(val)
    except ValueError:
        pass

    # K8s-style: 32Gi, 500m, 4k
    qty = re.match(r'^([\d.]+)\s*([A-Za-z]+)$', val)
    if qty:
        num = float(qty.group(1))
        unit = qty.group(2).lower()
        mult = {'k': 1e3, 'ki': 1024, 'mi': 1024**2, 'g': 1e9,
                'gi': 1024**3, 't': 1e12, 'ti': 1024**4}
        return num * mult.get(unit, 1)

    raise ValueError(f"Cannot parse: {val}")


def _compare(a: float, b: float, op: str) -> bool:
    """Numeric comparison."""
    ops = {'>': a > b, '>=': a >= b, '<': a < b,
           '<=': a <= b, '==': a == b, '!=': a != b}
    return ops.get(op, False)


def _build_summary(columns: list, rows: list, max_rows: int = 100) -> str:
    """Build compact text summary from tabular data."""
    if not rows:
        return "No matching rows."

    # Value distribution for key columns (value, latest_value)
    dist_lines = []
    for col in ("value", "latest_value"):
        if col in columns:
            vals = [r.get(col, "") for r in rows if r.get(col, "")]
            if vals:
                # Show unique count
                unique = len(set(vals))
                if unique <= 20:
                    from collections import Counter
                    counts = Counter(vals).most_common(20)
                    dist_lines.append(
                        f"{col} distribution: "
                        + ", ".join(f"{v}({c})" for v, c in counts)
                    )
                else:
                    dist_lines.append(f"{col}: {unique} unique values")

    # Header
    lines = []
    if dist_lines:
        lines.extend(dist_lines)
        lines.append("")
    lines.append(" | ".join(columns))
    lines.append("-" * min(len(lines[-1]), 120))

    # Rows (truncated)
    for row in rows[:max_rows]:
        vals = [str(row.get(c, ""))[:40] for c in columns]
        lines.append(" | ".join(vals))

    if len(rows) > max_rows:
        lines.append(f"... ({len(rows) - max_rows} more rows)")

    return "\n".join(lines)
