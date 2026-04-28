"""Tools for interacting with the synthetic monitoring system.

Provides tools to:
  - Fetch current open issues from monitoring web endpoints
  - Search historical monitoring logs via SSH to the monitoring webserver
  - Cache & filter results via a two-phase pipeline (like prometheus/grafana agents)
"""

import os
import re
import json
import requests
import urllib3
import paramiko
from typing import Optional
from collections import Counter

# Suppress InsecureRequestWarning for internal HTTPS endpoints
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

# ── Configuration from environment ──────────────────────────────────

_MONIT_URLS = [
    os.environ.get(
        "SYNTH_MONITOR_URL_1",
        "",
    ),
    os.environ.get(
        "SYNTH_MONITOR_URL_2",
        "",
    ),
    os.environ.get(
        "SYNTH_MONITOR_URL_3",
        "",
    ),
]
# Filter out unconfigured URLs
_MONIT_URLS = [u for u in _MONIT_URLS if u]

_SSH_HOST = os.environ.get("SYNTH_MONITOR_SSH_HOST", "")
_SSH_USER = os.environ.get("SYNTH_MONITOR_SSH_USER", "")
_SSH_PASSWORD = os.environ.get("SYNTH_MONITOR_SSH_PASSWORD", "")
_SSH_PORT = int(os.environ.get("SYNTH_MONITOR_SSH_PORT", "22"))
_SSH_TIMEOUT = int(os.environ.get("SYNTH_MONITOR_SSH_TIMEOUT", "30"))

_MONIT_LOG_BASE = "/var/www/html/monit/logs"
_HTTP_TIMEOUT = int(os.environ.get("SYNTH_MONITOR_HTTP_TIMEOUT", "30"))


# ── Result Cache (module-level, shared between tools) ───────────────

_issue_cache = {}   # {"columns": [...], "rows": [...], "tool_name": "..."}
_MAX_SUMMARY_CHARS = 7500


def _build_summary(rows: list, columns: list) -> str:
    """Build a self-compacting summary of cached issues.

    Returns a text summary with:
    - Aggregated counts by metric, status, and source
    - Top affected hostnames
    - As many individual rows as fit within the char budget
    """
    if not rows:
        return "No issues found."

    parts = []

    # Breakdown by status
    status_counts = Counter(r.get('status', '?') for r in rows)
    parts.append("STATUS BREAKDOWN: " + ", ".join(
        f"{s}: {c}" for s, c in status_counts.most_common()))

    # Breakdown by metric (top 20)
    metric_counts = Counter(r.get('metric', '?') for r in rows)
    top_metrics = metric_counts.most_common(20)
    parts.append("TOP METRICS: " + ", ".join(
        f"{m}: {c}" for m, c in top_metrics))

    # Breakdown by source (if available)
    source_counts = Counter(r.get('source', '?') for r in rows)
    if source_counts and not all(s == '?' for s in source_counts):
        parts.append("BY SOURCE: " + ", ".join(
            f"{s}: {c}" for s, c in source_counts.most_common()))

    # Top affected hostnames (top 15)
    host_counts = Counter(r.get('hostname', '?') for r in rows)
    top_hosts = host_counts.most_common(15)
    parts.append("TOP HOSTS: " + ", ".join(
        f"{h} ({c} issues)" for h, c in top_hosts))

    header = "\n".join(parts)
    budget = _MAX_SUMMARY_CHARS - len(header) - 100

    # Fill remaining budget with row data
    row_lines = []
    used = 0
    for r in rows:
        line = " | ".join(f"{r.get(c, '')}" for c in columns)
        if used + len(line) + 1 > budget:
            row_lines.append(f"... ({len(rows) - len(row_lines)} more rows, use filter tools)")
            break
        row_lines.append(line)
        used += len(line) + 1

    col_header = " | ".join(columns)
    return header + "\n\n" + col_header + "\n" + "\n".join(row_lines)


# ── Helpers ─────────────────────────────────────────────────────────

def _parse_monit_line(line: str) -> Optional[dict]:
    """Parse a monitoring log/issue line in format:
    <hostname>::<metric>::<status>(reason)::<first_seen>::<comment>

    Returns dict with fields or None if unparseable.
    """
    line = line.strip()
    if not line or line.startswith('#'):
        return None

    parts = line.split('::')
    if len(parts) < 3:
        return None

    entry = {
        'hostname': parts[0].strip(),
        'metric': parts[1].strip(),
        'status': parts[2].strip(),
    }
    # Extract reason from status if present: "FAIL(some reason)" -> status=FAIL, reason=some reason
    status_match = re.match(r'(\w+)\((.+?)\)', entry['status'])
    if status_match:
        entry['status'] = status_match.group(1)
        entry['reason'] = status_match.group(2)
    else:
        entry['reason'] = ''

    if len(parts) > 3:
        entry['first_seen'] = parts[3].strip()
    if len(parts) > 4:
        entry['comment'] = parts[4].strip()

    return entry


def _ssh_exec(command: str) -> dict:
    """Execute a command on the monit webserver via SSH.

    Returns dict with stdout, stderr, exit_code.
    """
    if not _SSH_PASSWORD:
        return {
            "error": "SYNTH_MONITOR_SSH_PASSWORD not configured in .env",
        }

    client = paramiko.SSHClient()
    client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    try:
        client.connect(
            hostname=_SSH_HOST,
            port=_SSH_PORT,
            username=_SSH_USER,
            password=_SSH_PASSWORD,
            timeout=_SSH_TIMEOUT,
            allow_agent=False,
            look_for_keys=False,
        )
        _, stdout, stderr = client.exec_command(command, timeout=_SSH_TIMEOUT)
        exit_code = stdout.channel.recv_exit_status()
        out = stdout.read().decode('utf-8', errors='replace')
        err = stderr.read().decode('utf-8', errors='replace')
        return {"stdout": out, "stderr": err, "exit_code": exit_code}
    except paramiko.AuthenticationException:
        return {"error": f"SSH authentication failed for {_SSH_USER}@{_SSH_HOST}"}
    except Exception as exc:
        return {"error": f"SSH connection failed: {exc}"}
    finally:
        client.close()


# ── Tool Functions ──────────────────────────────────────────────────

def get_open_issues(hostname: str = "") -> dict:
    """Fetch current open issues from the synthetic monitoring system.

    Checks configured monitoring known_issues endpoints.
    Results are cached for subsequent filtering with filter_cached_issues
    or filter_cached_advanced.

    Args:
        hostname: Optional hostname to filter results. If empty, returns all open issues.

    Returns:
        Dict with summary of issues (counts by metric, status, source, top hosts).
        Full data cached — use filter_cached_issues to drill down.
    """
    all_issues = []
    sources_checked = []
    errors = []

    for url in _MONIT_URLS:
        sources_checked.append(url)
        # Determine source label from URL
        if 'infra_monit' in url:
            source_label = 'infra_monit'
        elif '/monit/' in url:
            source_label = 'monit'
        else:
            source_label = url.split('/')[-2] if '/' in url else 'unknown'
        try:
            resp = requests.get(url, timeout=_HTTP_TIMEOUT, verify=False)
            resp.raise_for_status()
            text = resp.text
        except requests.RequestException as exc:
            errors.append(f"{url}: {exc}")
            continue

        for line in text.splitlines():
            entry = _parse_monit_line(line)
            if entry:
                entry['source'] = source_label
                all_issues.append(entry)

    # Filter by hostname if provided
    if hostname:
        hostname_lower = hostname.lower()
        filtered = [
            i for i in all_issues
            if hostname_lower in i['hostname'].lower()
        ]
    else:
        filtered = all_issues

    # Define columns
    columns = ['hostname', 'metric', 'status', 'reason', 'first_seen', 'comment', 'source']

    # Cache ALL results for subsequent filtering
    _issue_cache.clear()
    _issue_cache.update({
        "tool_name": "get_open_issues",
        "columns": columns,
        "rows": filtered,
        "total_rows": len(filtered),
    })

    # Build summary
    summary = _build_summary(filtered, columns)

    result = {
        "status": "cached",
        "total_issues": len(filtered),
        "sources_checked": sources_checked,
        "columns": columns,
        "summary": summary,
        "next_step": (
            "Results are cached. Use filter_cached_issues to drill down by "
            "hostname, metric, status, or any column. "
            "Use filter_cached_advanced for numeric comparisons. "
            f"Available columns: {', '.join(columns)}"
        ),
    }
    if errors:
        result["fetch_errors"] = errors

    return result


def search_historical_issues(
    hostname: str,
    metric: str = "",
    days_back: int = 7,
) -> dict:
    """Search historical monitoring logs on the monitoring webserver via SSH.

    Searches /var/www/html/monit/logs/<timestamp>/ folders for FAIL entries
    matching the given hostname. Results are in format:
    <hostname>::<metric>::<status>(reason)::<first_seen>::<comment>

    Args:
        hostname: Required. The server hostname to search for (e.g., "app-server-01").
        metric: Optional. If provided, also filter by this metric name to exclude
                unrelated failures.
        days_back: How many days of logs to search (default: 7, max: 30).

    Returns:
        Dict with:
        - issues: list of parsed historical issue entries
        - unique_metrics: list of distinct metrics seen for this host
        - search_params: what was searched
    """
    if not hostname:
        return {"error": "hostname is required"}

    days_back = min(max(days_back, 1), 30)

    # Use find + grep to search recent log directories
    # Sanitize inputs to prevent command injection
    safe_hostname = re.sub(r'[^a-zA-Z0-9._-]', '', hostname)
    if not safe_hostname:
        return {"error": "Invalid hostname after sanitization"}

    safe_metric = re.sub(r'[^a-zA-Z0-9._-]', '', metric) if metric else ''

    # Find recent directories and grep for FAIL + hostname
    cmd = (
        f"find {_MONIT_LOG_BASE} -maxdepth 1 -type d -mtime -{days_back} "
        f"| sort -r | head -50 "
        f"| while read dir; do "
        f"grep -rh 'FAIL' \"$dir\" 2>/dev/null "
        f"| grep -i '{safe_hostname}'; "
        f"done | sort -u | head -500"
    )

    result = _ssh_exec(cmd)
    if "error" in result:
        return result

    # Parse output
    raw_lines = result["stdout"].strip().splitlines() if result["stdout"] else []
    issues = []
    seen = set()
    for line in raw_lines:
        entry = _parse_monit_line(line)
        if not entry:
            continue
        # Deduplicate by (hostname, metric, status)
        dedup_key = (entry['hostname'], entry['metric'], entry['status'])
        if dedup_key in seen:
            continue
        seen.add(dedup_key)
        issues.append(entry)

    # Filter by metric if specified
    if safe_metric:
        metric_lower = safe_metric.lower()
        issues = [
            i for i in issues
            if metric_lower in i['metric'].lower()
        ]

    # Extract unique metrics for context
    unique_metrics = sorted(set(i['metric'] for i in issues))

    # Define columns
    columns = ['hostname', 'metric', 'status', 'reason', 'first_seen', 'comment']

    # Cache ALL results for subsequent filtering
    _issue_cache.clear()
    _issue_cache.update({
        "tool_name": "search_historical_issues",
        "columns": columns,
        "rows": issues,
        "total_rows": len(issues),
    })

    # Build summary
    summary = _build_summary(issues, columns)

    return {
        "status": "cached",
        "search_params": {
            "hostname": hostname,
            "metric_filter": metric or "(none — showing all)",
            "days_back": days_back,
            "ssh_host": _SSH_HOST,
        },
        "total_issues": len(issues),
        "unique_metrics": unique_metrics,
        "columns": columns,
        "summary": summary,
        "next_step": (
            "Results are cached. Use filter_cached_issues to drill down by "
            "hostname, metric, status, or any column. "
            f"Available columns: {', '.join(columns)}"
        ),
    }


# ── Filter Tools (operate on cached results) ───────────────────────

def filter_cached_issues(
    match_field: str = "hostname",
    match_value: str = "",
    operator: str = "contains",
) -> dict:
    """Filter cached monitoring issues by any column value.

    Use after get_open_issues or search_historical_issues to drill down into
    the cached results without re-fetching.

    Args:
        match_field: Column to filter on (hostname, metric, status, reason,
                     first_seen, comment, source).
        match_value: Value to match. Use '' with operator='contains' to return ALL rows.
        operator: One of 'contains', 'equals', 'not_contains', 'not_equals', 'regex'.

    Returns:
        Dict with matching rows and a self-compacting summary.
    """
    if not _issue_cache:
        return {"error": "No cached results. Run get_open_issues or search_historical_issues first."}

    rows = _issue_cache.get("rows", [])
    columns = _issue_cache.get("columns", [])

    if match_field not in columns:
        return {"error": f"Column '{match_field}' not found. Available: {', '.join(columns)}"}

    matched = []
    mv = match_value.lower()
    for row in rows:
        fv = str(row.get(match_field, '')).lower()
        if operator == "contains":
            if mv in fv:
                matched.append(row)
        elif operator == "equals":
            if fv == mv:
                matched.append(row)
        elif operator == "not_contains":
            if mv not in fv:
                matched.append(row)
        elif operator == "not_equals":
            if fv != mv:
                matched.append(row)
        elif operator == "regex":
            try:
                if re.search(match_value, str(row.get(match_field, '')), re.IGNORECASE):
                    matched.append(row)
            except re.error:
                pass

    summary = _build_summary(matched, columns)

    return {
        "status": "filtered",
        "match_criteria": f"{match_field} {operator} '{match_value}'",
        "total_matched": len(matched),
        "total_rows": len(rows),
        "columns": columns,
        "summary": summary,
    }


def filter_cached_advanced(
    match_field: str,
    conditions: str,
) -> dict:
    """Advanced multi-condition filter on cached monitoring results.

    Args:
        match_field: Ignored (kept for API compatibility). All conditions apply
                     to the fields specified in the conditions string.
        conditions: JSON string with filter conditions. Format:
            [{"field": "metric", "op": "contains", "value": "DISK"},
             {"field": "status", "op": "equals", "value": "FAIL"}]
            Each condition: field, op (contains/equals/not_contains/not_equals/regex),
            value. All conditions must match (AND logic).

    Returns:
        Dict with matching rows and summary.
    """
    if not _issue_cache:
        return {"error": "No cached results. Run get_open_issues or search_historical_issues first."}

    rows = _issue_cache.get("rows", [])
    columns = _issue_cache.get("columns", [])

    try:
        conds = json.loads(conditions) if isinstance(conditions, str) else conditions
    except (json.JSONDecodeError, TypeError):
        return {"error": f"Invalid conditions JSON: {conditions}"}

    if not isinstance(conds, list):
        return {"error": "conditions must be a JSON array of objects"}

    matched = []
    for row in rows:
        match_all = True
        for cond in conds:
            field = cond.get('field', '')
            op = cond.get('op', 'contains')
            val = cond.get('value', '')
            fv = str(row.get(field, '')).lower()
            mv = val.lower()
            if op == "contains" and mv not in fv:
                match_all = False
            elif op == "equals" and fv != mv:
                match_all = False
            elif op == "not_contains" and mv in fv:
                match_all = False
            elif op == "not_equals" and fv == mv:
                match_all = False
            elif op == "regex":
                try:
                    if not re.search(val, str(row.get(field, '')), re.IGNORECASE):
                        match_all = False
                except re.error:
                    match_all = False
            if not match_all:
                break
        if match_all:
            matched.append(row)

    summary = _build_summary(matched, columns)

    return {
        "status": "filtered",
        "conditions": conds,
        "total_matched": len(matched),
        "total_rows": len(rows),
        "columns": columns,
        "summary": summary,
    }
