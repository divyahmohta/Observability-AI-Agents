"""
Grafana MCP Agent — unified Grafana observability specialist.

Uses grafana/mcp-grafana for dashboards, Prometheus querying, Loki logs,
alerting, incidents, OnCall, annotations, and navigation through a single
MCP server connected to a Grafana instance.

Includes a two-phase cache/filter pipeline (like k8s_mcp_agent):
  1. after_tool_callback caches large MCP tool responses and returns schema only
  2. filter_cached_results / filter_cached_advanced let the LLM filter cached data
"""

from google.adk.agents.llm_agent import Agent
from google.adk.models.lite_llm import LiteLlm
from google.adk.models import LlmRequest
from google.adk.agents.callback_context import CallbackContext
from google.adk.tools.mcp_tool import McpToolset, StdioConnectionParams
from google.adk.tools.function_tool import FunctionTool
from mcp.client.stdio import StdioServerParameters
import os
import sys
import shutil
import json
import re

# Add project root to path for prompt_loader
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '..'))
from prompt_loader import load_prompt


# ── MCP Server Setup ────────────────────────────────────────────────

_grafana_url = os.environ.get("GRAFANA_URL", "http://localhost:3000")
_grafana_token = os.environ.get("GRAFANA_SERVICE_ACCOUNT_TOKEN", "")
_grafana_mcp_cmd = os.environ.get("GRAFANA_MCP_CMD", "uvx")

# Tool category flags — disable categories not needed for CloudOps
_mcp_args = ["mcp-grafana"]  # package name for uvx
_mcp_args += [
    "--transport", "stdio",
    "--tls-skip-verify",        # Skip TLS cert verification (corporate proxy)
    "--disable-write",          # Read-only mode for safety
    "--disable-admin",          # Admin/RBAC tools not needed
    "--disable-prometheus",     # Prometheus handled by prometheus_mcp_agent
    "--disable-cloudwatch",     # Not using AWS CloudWatch
    "--disable-elasticsearch",  # Not using Elasticsearch
    "--disable-clickhouse",     # Not using ClickHouse
    "--disable-pyroscope",      # Not using Pyroscope profiling
    "--disable-asserts",        # Not using Grafana Asserts
    "--disable-sift",           # Not using Sift investigations
]

# Conditionally create MCP toolset
_grafana_mcp_toolset = None
if shutil.which(_grafana_mcp_cmd) and _grafana_token:
    _server_params = StdioServerParameters(
        command=_grafana_mcp_cmd,
        args=_mcp_args,
        env={
            **os.environ,
            "GRAFANA_URL": _grafana_url,
            "GRAFANA_SERVICE_ACCOUNT_TOKEN": _grafana_token,
        },
    )
    _grafana_mcp_toolset = McpToolset(
        connection_params=StdioConnectionParams(
            server_params=_server_params,
            timeout=60.0,
        ),
    )


# ── Result Cache & Parsing ──────────────────────────────────────────

_query_result_cache = {}

# MCP tools whose responses should be cached when large
_CACHEABLE_TOOLS = {
    'query_loki_logs', 'list_loki_label_names', 'list_loki_label_values',
    'query_loki_stats', 'query_loki_patterns',
    'search_dashboards', 'get_dashboard_summary',
    'list_datasources', 'list_incidents',
    'alerting_manage_rules', 'alerting_manage_routing',
    'list_oncall_schedules', 'list_alert_groups',
    'get_annotations',
}

# Tools that produce log lines eligible for deduplication
_LOG_TOOLS = {'query_loki_logs'}


def _log_signature(line: str) -> str:
    """Normalize a log line into a signature for deduplication.

    Replaces variable parts (timestamps, IPs, UUIDs, hex strings, numbers,
    file paths with line numbers) with placeholders so structurally identical
    log lines map to the same signature.
    """
    s = line
    # ISO timestamps: 2026-04-01T07:45:54.123Z or similar
    s = re.sub(r'\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}[\.\d]*[Z]?', '<TS>', s)
    # Unix timestamps (10+ digits)
    s = re.sub(r'\b\d{10,13}\b', '<UNIX_TS>', s)
    # UUIDs
    s = re.sub(r'[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}', '<UUID>', s, flags=re.I)
    # Hex strings (8+ chars)
    s = re.sub(r'\b[0-9a-f]{8,}\b', '<HEX>', s, flags=re.I)
    # IP addresses (v4)
    s = re.sub(r'\b\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}(:\d+)?\b', '<IP>', s)
    # Port numbers after colons
    s = re.sub(r':\d{2,5}\b', ':<PORT>', s)
    # File paths with line numbers: /path/file.go:123
    s = re.sub(r'(/[\w./+-]+):\d+', r'\1:<LINE>', s)
    # Standalone numbers (but preserve words like "node1")
    s = re.sub(r'(?<![a-zA-Z])\d+(?![a-zA-Z])', '<N>', s)
    # Collapse multiple spaces
    s = re.sub(r'\s+', ' ', s).strip()
    return s


# Fields that may contain the hostname in Loki log rows
_HOST_FIELDS = ('hostname', 'host', 'host_name', 'instance', 'node_name', 'node', 'detected_host')


def _extract_host(row: dict) -> str:
    """Extract hostname from a log row, checking common label fields."""
    for field in _HOST_FIELDS:
        val = row.get(field, '')
        if val:
            # Strip port from instance field (e.g. "host:9090" → "host")
            return val.split(':')[0] if ':' in val else val
    return ''


def _dedup_log_rows(rows: list, columns: list) -> tuple:
    """Deduplicate log rows by signature, keeping first occurrence + count.

    Returns:
        (deduped_rows, dedup_stats) where:
        - deduped_rows: list of rows with added 'occurrences', 'example_hosts' columns
        - dedup_stats: dict with original_count, deduped_count, reduction_pct
    """
    if 'log' not in columns:
        return rows, None

    sig_groups = {}  # signature → {first_row, count, first_ts, last_ts, hosts}
    for row in rows:
        log_line = row.get('log', '')
        sig = _log_signature(log_line)
        host = _extract_host(row)

        if sig not in sig_groups:
            sig_groups[sig] = {
                'first_row': row,
                'count': 1,
                'first_ts': row.get('timestamp', ''),
                'last_ts': row.get('timestamp', ''),
                'hosts': {host} if host else set(),
            }
        else:
            sig_groups[sig]['count'] += 1
            ts = row.get('timestamp', '')
            if ts:
                sig_groups[sig]['last_ts'] = ts
            if host:
                sig_groups[sig]['hosts'].add(host)

    # Only dedup if it actually reduces the count
    if len(sig_groups) >= len(rows) * 0.9:
        return rows, None  # Less than 10% reduction — not worth deduplicating

    # Build deduped rows sorted by count (most frequent first)
    deduped = []
    for sig, group in sorted(sig_groups.items(), key=lambda x: -x[1]['count']):
        row = dict(group['first_row'])
        row['occurrences'] = str(group['count'])
        # Store up to 5 example hostnames
        hosts = sorted(group['hosts'])
        row['example_hosts'] = ', '.join(hosts[:5])
        if len(hosts) > 5:
            row['example_hosts'] += f' (+{len(hosts)-5} more)'
        if group['count'] > 1:
            row['time_range'] = f"{group['first_ts']} to {group['last_ts']}"
        deduped.append(row)

    original = len(rows)
    reduced = len(deduped)
    stats = {
        'original_log_lines': original,
        'unique_patterns': reduced,
        'duplicates_removed': original - reduced,
        'reduction_pct': round((1 - reduced / original) * 100, 1) if original > 0 else 0,
    }
    return deduped, stats


def _parse_response_to_table(raw_text: str) -> dict:
    """Parse JSON or text tool response into {columns, rows} for caching.

    Handles:
      - JSON array of objects: [{k:v, ...}, ...]
      - JSON object with 'data.result' (Prometheus): extract metric labels + value
      - JSON object with 'results' array (Loki): extract stream labels + log lines
      - Plain text table (like kubectl): header row + data rows
      - Newline-delimited values: one column 'value'

    Returns: {"columns": [...], "rows": [{col: val, ...}, ...]}
    """
    if not raw_text or not raw_text.strip():
        return {"columns": [], "rows": []}

    # Try JSON first
    try:
        data = json.loads(raw_text)

        # Array of objects — most common (list_datasources, search_dashboards, etc.)
        if isinstance(data, list) and data and isinstance(data[0], dict):
            columns = list(data[0].keys())
            rows = [{k: str(v) if not isinstance(v, str) else v for k, v in item.items()}
                    for item in data if isinstance(item, dict)]
            return {"columns": columns, "rows": rows}

        if isinstance(data, dict):
            inner_data = data.get('data', None)

            # mcp-grafana Loki format: {data: [{timestamp, line, labels: {...}, ...}, ...]}
            # The Go struct uses "line" for log content and "labels" as a nested map.
            # We normalize: "line" -> "log", flatten "labels" dict into top-level keys.
            if isinstance(inner_data, list) and inner_data and isinstance(inner_data[0], dict):
                rows = []
                for entry in inner_data:
                    row = {}
                    for k, v in entry.items():
                        if k == 'line':
                            # Normalize "line" to "log" for consistency
                            row['log'] = str(v) if not isinstance(v, str) else v
                        elif isinstance(v, dict):
                            # Flatten nested maps (labels, structuredMetadata, parsed)
                            for lk, lv in v.items():
                                row[lk] = str(lv) if not isinstance(lv, str) else lv
                        elif k in ('value', 'values', 'hints', 'metadata'):
                            continue  # Skip non-log fields
                        else:
                            row[k] = str(v) if not isinstance(v, str) else v
                    rows.append(row)
                if rows:
                    # Put 'log' column last for readability
                    all_keys = list(dict.fromkeys(k for r in rows for k in r))
                    if 'log' in all_keys:
                        all_keys.remove('log')
                        all_keys.append('log')
                    return {"columns": all_keys, "rows": rows}

            # Prometheus instant/range: {status, data: {resultType, result: [...]}}
            if isinstance(inner_data, dict):
                prom_result = inner_data.get('result', [])
                if isinstance(prom_result, list) and prom_result and 'metric' in prom_result[0]:
                    rows = []
                    label_keys = set()
                    for entry in prom_result:
                        metric = entry.get('metric', {})
                        label_keys.update(metric.keys())
                        # Instant: 'value' = [ts, val]; Range: 'values' = [[ts,val], ...]
                        val = entry.get('value', [None, None])
                        if isinstance(val, list) and len(val) >= 2:
                            row = {k: str(v) for k, v in metric.items()}
                            row['timestamp'] = str(val[0])
                            row['value'] = str(val[1])
                            rows.append(row)
                        else:
                            # Range query — take latest value
                            vals = entry.get('values', [])
                            if vals:
                                latest = vals[-1]
                                row = {k: str(v) for k, v in metric.items()}
                                row['timestamp'] = str(latest[0])
                                row['value'] = str(latest[1])
                                row['samples'] = str(len(vals))
                                rows.append(row)
                    if rows:
                        columns = sorted(label_keys) + ['timestamp', 'value']
                        if 'samples' in rows[0]:
                            columns.append('samples')
                        return {"columns": columns, "rows": rows}

                # Native Loki format: {data: {result: [{stream: {...}, values: [[ts, line], ...]}, ...]}}
                if isinstance(prom_result, list) and prom_result and 'stream' in prom_result[0]:
                    rows = []
                    for stream_entry in prom_result:
                        stream_labels = stream_entry.get('stream', {})
                        for ts_line in stream_entry.get('values', []):
                            if len(ts_line) >= 2:
                                row = {k: str(v) for k, v in stream_labels.items()}
                                row['timestamp'] = str(ts_line[0])
                                row['log'] = str(ts_line[1])
                                rows.append(row)
                    if rows:
                        label_keys = sorted(set(k for r in rows for k in r if k not in ('timestamp', 'log')))
                        columns = label_keys + ['timestamp', 'log']
                        return {"columns": columns, "rows": rows}

            # Generic object with 'items' array
            items = data.get('items', data.get('results', data.get('alerts', data.get('rules', []))))
            if isinstance(items, list) and items and isinstance(items[0], dict):
                columns = list(items[0].keys())
                rows = [{k: str(v) if not isinstance(v, str) else v for k, v in item.items()}
                        for item in items if isinstance(item, dict)]
                return {"columns": columns, "rows": rows}

            # Flat object — make a single-row table
            if data and all(not isinstance(v, (dict, list)) for v in data.values()):
                columns = list(data.keys())
                rows = [{k: str(v) for k, v in data.items()}]
                return {"columns": columns, "rows": rows}

    except (json.JSONDecodeError, ValueError, TypeError):
        pass

    # Plain text: try as whitespace-aligned table (like kubectl output)
    lines = raw_text.strip().splitlines()
    if len(lines) >= 2:
        header = lines[0]
        first_word = header.split()[0] if header.split() else ""
        if first_word and first_word[0].isalpha() and first_word == first_word.upper():
            # Column-aligned table
            matches = list(re.finditer(r'\S+', header))
            if matches:
                col_info = []
                cur_start = matches[0].start()
                cur_name = matches[0].group()
                for i in range(1, len(matches)):
                    gap = matches[i].start() - matches[i - 1].end()
                    if gap <= 1:
                        cur_name += " " + matches[i].group()
                    else:
                        col_info.append((cur_start, cur_name))
                        cur_start = matches[i].start()
                        cur_name = matches[i].group()
                col_info.append((cur_start, cur_name))
                columns = [n for _, n in col_info]
                starts = [p for p, _ in col_info]
                rows = []
                for line in lines[1:]:
                    if not line.strip():
                        continue
                    row = {}
                    for idx, col in enumerate(columns):
                        s = starts[idx]
                        e = starts[idx + 1] if idx + 1 < len(starts) else len(line)
                        row[col] = line[s:e].strip()
                    rows.append(row)
                if rows:
                    return {"columns": columns, "rows": rows}

    # Last resort: newline-delimited values
    vals = [l.strip() for l in lines if l.strip()]
    if vals:
        return {"columns": ["value"], "rows": [{"value": v} for v in vals]}

    return {"columns": [], "rows": []}


_MAX_SUMMARY_CHARS = 7500  # Summary char budget — self-manages row data within this


def _build_summary(columns, rows, match_criteria="", total_rows=0) -> str:
    """Build a self-compacting text summary: header + distributions + rows that fit.

    Structure:
    1. Compact header: columns, match criteria, counts
    2. Value distributions for low-cardinality columns (<= 100 unique)
    3. Full row data — as many rows as fit within _MAX_SUMMARY_CHARS

    Even if row data is truncated, the header and distributions give the
    LLM accurate aggregate information about the full result set.
    """
    if not rows or not columns:
        return "No data."

    _MAX_DIST_UNIQUE = 100
    total = total_rows or len(rows)

    # --- Part 1: Compact header ---
    header_lines = []
    header_lines.append("Columns: " + " | ".join(columns))
    if match_criteria:
        header_lines.append(f"Match: {match_criteria}")
    header_lines.append(f"Total: {len(rows)} matched of {total} rows")

    # --- Part 2: Value distributions ---
    dist_lines = []
    col_distributions = {}
    for col in columns:
        counts = {}
        for row in rows:
            val = str(row.get(col, "")).strip()
            if val:
                counts[val] = counts.get(val, 0) + 1
        if counts and len(counts) <= _MAX_DIST_UNIQUE:
            col_distributions[col] = counts

    if col_distributions:
        def _format_dist(counts, limit):
            sorted_vals = sorted(counts.items(), key=lambda x: -x[1])
            if len(sorted_vals) <= limit:
                return ", ".join(f"{v}({c})" for v, c in sorted_vals)
            text = ", ".join(f"{v}({c})" for v, c in sorted_vals[:limit])
            return text + f", ... ({len(sorted_vals) - limit} more unique)"

        dist_lines.append("")
        dist_lines.append("Value distributions:")
        for col, counts in col_distributions.items():
            dist_lines.append(f"  {col}: {_format_dist(counts, _MAX_DIST_UNIQUE)}")

    top_section = "\n".join(header_lines + dist_lines)

    # --- Part 3: Row data — fill remaining char budget ---
    remaining = _MAX_SUMMARY_CHARS - len(top_section) - 50  # 50 chars margin
    row_lines = []
    row_lines.append("")
    row_lines.append("--- Matched rows ---")
    row_lines.append(" | ".join(columns))
    row_lines.append("-" * min(len(row_lines[-1]), 120))
    current_len = sum(len(l) + 1 for l in row_lines)
    rows_included = 0

    for row in rows:
        vals = [row.get(c, "") for c in columns]
        line = " | ".join(vals)
        if current_len + len(line) + 1 > remaining:
            omitted = len(rows) - rows_included
            if omitted > 0:
                row_lines.append(f"... ({omitted} more rows — use filter tools to narrow)")
            break
        row_lines.append(line)
        current_len += len(line) + 1
        rows_included += 1

    return top_section + "\n" + "\n".join(row_lines)


def _text_match(field_val: str, match_value: str, operator: str) -> bool:
    """Apply text matching operator."""
    fv = field_val.lower()
    mv = match_value.lower()
    if operator == "contains":
        return mv in fv
    elif operator == "equals":
        return fv == mv
    elif operator == "not_equals":
        return fv != mv
    elif operator == "not_contains":
        return mv not in fv
    elif operator == "regex":
        try:
            return bool(re.search(match_value, field_val, re.IGNORECASE))
        except re.error:
            return False
    return mv in fv


def _numeric_compare(field_val: str, threshold: str, operator: str) -> bool:
    """Compare numeric values. Handles plain numbers and K8s quantities."""
    def _parse_num(s):
        s = s.strip()
        multipliers = {'Ki': 1024, 'Mi': 1024**2, 'Gi': 1024**3, 'Ti': 1024**4,
                       'k': 1000, 'M': 1000**2, 'G': 1000**3, 'T': 1000**4,
                       'm': 0.001, '%': 1}
        for suffix, mult in multipliers.items():
            if s.endswith(suffix):
                return float(s[:-len(suffix)]) * mult
        return float(s)

    try:
        a = _parse_num(field_val)
        b = _parse_num(threshold)
    except (ValueError, TypeError):
        return False

    ops = {'>': a > b, '>=': a >= b, '<': a < b, '<=': a <= b, '==': a == b, '!=': a != b}
    return ops.get(operator, False)


# ── after_tool_callback: cache large MCP responses ──────────────────

def cache_and_summarize(tool, args, tool_context, tool_response):
    """after_tool_callback: Cache large MCP tool responses and return schema
    only. The LLM then calls filter_cached_results to get matching rows."""

    tool_name = getattr(tool, 'name', '')

    # Only cache responses from known MCP query tools
    if tool_name not in _CACHEABLE_TOOLS:
        print(f"[GRAFANA_CACHE] SKIP tool={tool_name!r} (not in _CACHEABLE_TOOLS)", flush=True)
        return None

    try:
        # Extract text content from MCP tool response
        raw_text = ''
        if isinstance(tool_response, dict):
            content_list = tool_response.get('content', [])
            if isinstance(content_list, list):
                raw_text = '\n'.join(
                    item.get('text', '') for item in content_list
                    if isinstance(item, dict) and 'text' in item
                )
            if not raw_text:
                raw_text = json.dumps(tool_response, default=str)
        elif isinstance(tool_response, str):
            raw_text = tool_response

        print(f"[GRAFANA_CACHE] tool={tool_name!r} response_type={type(tool_response).__name__} "
              f"raw_len={len(raw_text)} first_200={raw_text[:200]!r}", flush=True)

        # Always cache log tool results (needed for iterative discovery workflow).
        # For other tools, only cache if response is large (more than 30 lines or 2KB).
        if tool_name not in _LOG_TOOLS:
            line_count = raw_text.count('\n') + 1
            if line_count < 30 and len(raw_text) < 2000:
                return None  # Small response — pass through

        parsed = _parse_response_to_table(raw_text)
        print(f"[GRAFANA_CACHE] tool={tool_name!r} parsed_rows={len(parsed['rows'])} "
              f"columns={parsed['columns']}", flush=True)
        if not parsed['rows']:
            return None

        # Deduplicate log lines by signature for Loki queries
        dedup_stats = None
        if tool_name in _LOG_TOOLS and 'log' in parsed.get('columns', []):
            deduped_rows, dedup_stats = _dedup_log_rows(parsed['rows'], parsed['columns'])
            if dedup_stats:
                # Add new columns for deduped data
                if 'occurrences' not in parsed['columns']:
                    parsed['columns'].append('occurrences')
                if 'example_hosts' not in parsed['columns']:
                    parsed['columns'].append('example_hosts')
                if 'time_range' not in parsed['columns']:
                    parsed['columns'].append('time_range')
                parsed['rows'] = deduped_rows

        # Store in cache
        _query_result_cache.clear()
        _query_result_cache.update({
            "tool_name": tool_name,
            "columns": parsed["columns"],
            "total_rows": len(parsed["rows"]),
            "data": parsed,
        })

        # Return schema-only to LLM
        schema = {
            "status": "cached",
            "tool_name": tool_name,
            "columns": parsed["columns"],
            "total_rows": len(parsed["rows"]),
            "sample_row": parsed["rows"][0] if parsed["rows"] else {},
            "next_step": (
                "Results are cached. Call filter_cached_results for text/regex matching "
                "or filter_cached_advanced for numeric comparisons. "
                "Use match_value='' with operator='contains' to return ALL rows. "
                "Use operator='regex' for pattern matching. "
                "Available columns: " + ", ".join(parsed["columns"])
            ),
        }
        if dedup_stats:
            schema["log_deduplication"] = dedup_stats
            schema["next_step"] = (
                f"Log results deduplicated: {dedup_stats['original_log_lines']} lines → "
                f"{dedup_stats['unique_patterns']} unique patterns "
                f"({dedup_stats['reduction_pct']}% reduction). "
                "Each row has 'example_hosts' (affected hosts) "
                "and 'time_range' (first to last occurrence). "
                "Call save_log_patterns_and_get_exclusions to save patterns and get "
                "exclusion filter for the next iteration. "
                "Available columns: " + ", ".join(parsed["columns"])
            )
        return schema
    except Exception as exc:
        import traceback
        print(f"[GRAFANA_CACHE] ERROR caching tool={tool_name!r}: {exc}", flush=True)
        traceback.print_exc()
        return None  # Parse failed — pass through raw


# ── FunctionTool wrappers ───────────────────────────────────────────

def filter_cached_results(
    match_field: str = "value",
    match_value: str = "",
    operator: str = "contains",
) -> dict:
    """Filter cached Grafana tool results by text or regex matching.

    Call this AFTER a Grafana MCP tool returns a cached schema.

    Args:
        match_field: Column to filter on (e.g. 'value', 'instance', 'job', 'name', 'log').
        match_value: Value to match. Use '' with operator='contains' to return ALL rows.
        operator: How to match. One of:
            'contains' (default) - field contains the value (case-insensitive)
            'equals' - exact match (case-insensitive)
            'not_equals' - field does not equal
            'not_contains' - field does not contain
            'regex' - Python regex pattern match (case-insensitive)

    Returns:
        Dict with matching rows, counts, and formatted summary.
    """
    if not _query_result_cache:
        return {"error": "No cached results. Run a Grafana query tool first."}

    data = _query_result_cache.get("data", {})
    columns = data.get("columns", [])
    rows = data.get("rows", [])

    if not rows:
        return {"error": "Cache is empty. Run a Grafana query tool first."}

    # Find matching column (case-insensitive)
    col_map = {c.lower(): c for c in columns}
    actual_col = col_map.get(match_field.lower(), match_field)

    matched = []
    for row in rows:
        field_val = row.get(actual_col, "")
        if _text_match(field_val, match_value, operator):
            matched.append(row)

    criteria = f"{actual_col} {operator} '{match_value}'"
    summary = _build_summary(columns, matched, match_criteria=criteria, total_rows=len(rows))
    return {
        "status": "filtered",
        "match_criteria": criteria,
        "total_matched": len(matched),
        "total_rows": len(rows),
        "columns": columns,
        "summary": summary,
    }


def filter_cached_advanced(
    match_field: str,
    match_value: str,
    operator: str = ">",
    value_type: str = "auto",
) -> dict:
    """Filter cached results using numeric comparison.

    Call this AFTER a Grafana MCP tool returns a cached schema.

    Args:
        match_field: Column to compare (e.g. 'value', 'samples', or any numeric column).
        match_value: Numeric threshold (e.g. '90', '0.5', '1024', '32Gi').
        operator: '>', '>=', '<', '<=', '==', '!='.
        value_type: 'auto' (default) or 'number'.

    Returns:
        Dict with matching rows, counts, and formatted summary.
    """
    if not _query_result_cache:
        return {"error": "No cached results. Run a Grafana query tool first."}

    data = _query_result_cache.get("data", {})
    columns = data.get("columns", [])
    rows = data.get("rows", [])

    if not rows:
        return {"error": "Cache is empty. Run a Grafana query tool first."}

    col_map = {c.lower(): c for c in columns}
    actual_col = col_map.get(match_field.lower(), match_field)

    matched = []
    for row in rows:
        field_val = row.get(actual_col, "")
        if _numeric_compare(field_val, match_value, operator):
            matched.append(row)

    criteria = f"{actual_col} {operator} {match_value}"
    summary = _build_summary(columns, matched, match_criteria=criteria, total_rows=len(rows))
    return {
        "status": "filtered",
        "match_criteria": criteria,
        "total_matched": len(matched),
        "total_rows": len(rows),
        "columns": columns,
        "summary": summary,
    }


def filter_alerts_by_state(
    state: str = "firing",
    match_field: str = "",
    match_value: str = "",
) -> dict:
    """Filter cached alert results by alert state and optionally by a text field.

    Call this AFTER alerting_manage_rules returns a cached schema.

    Args:
        state: Alert state to filter on. One of:
            'firing' - currently firing alerts
            'pending' - alerts in pending/evaluation state
            'normal' - alerts in normal/OK state
            'nodata' - alerts with no data
            'error' - alerts in error state
            'all' - return all alerts (no state filter)
        match_field: Optional additional column to filter on (e.g. 'name', 'labels', 'folder').
        match_value: Value to match in match_field (text contains, case-insensitive).

    Returns:
        Dict with matching alerts, counts, and formatted summary grouped by state.
    """
    if not _query_result_cache:
        return {"error": "No cached results. Call alerting_manage_rules first."}

    data = _query_result_cache.get("data", {})
    columns = data.get("columns", [])
    rows = data.get("rows", [])

    if not rows:
        return {"error": "Cache is empty. Call alerting_manage_rules first."}

    # Find the state column (could be 'state', 'status', 'health', 'State', etc.)
    col_lower = {c.lower(): c for c in columns}
    state_col = (col_lower.get('state') or col_lower.get('status')
                 or col_lower.get('health') or col_lower.get('activestate')
                 or col_lower.get('evalstatus') or None)

    state_norm = state.strip().lower()

    matched = []
    for row in rows:
        # State filter
        if state_norm != 'all' and state_col:
            row_state = row.get(state_col, "").strip().lower()
            if state_norm not in row_state:
                continue
        elif state_norm != 'all' and not state_col:
            # No state column found — check ALL columns for state keyword
            row_text = " ".join(str(v) for v in row.values()).lower()
            if state_norm not in row_text:
                continue

        # Optional additional text filter
        if match_field and match_value:
            actual_col = col_lower.get(match_field.lower(), match_field)
            field_val = row.get(actual_col, "")
            if match_value.lower() not in field_val.lower():
                continue

        matched.append(row)

    # Build state distribution from ALL rows
    state_dist = {}
    if state_col:
        for row in rows:
            s = row.get(state_col, "unknown").strip().lower()
            state_dist[s] = state_dist.get(s, 0) + 1

    criteria = f"state={state}"
    if match_field and match_value:
        criteria += f", {match_field} contains '{match_value}'"
    summary = _build_summary(columns, matched, match_criteria=criteria, total_rows=len(rows))
    result = {
        "status": "filtered",
        "filter": criteria,
        "total_matched": len(matched),
        "total_rows": len(rows),
        "columns": columns,
        "summary": summary,
    }
    if state_dist:
        result["state_distribution"] = state_dist
    return result


# ── Iterative Log Discovery ─────────────────────────────────────────

_accumulated_patterns = []  # Accumulated across iterations


def save_log_patterns_and_get_exclusions(
    top_n: int = 10,
    reset: bool = False,
) -> dict:
    """Save top log patterns from current cache and return exclusion filters.

    Call this AFTER query_loki_logs + filter_cached_results to capture discovered
    patterns, then use the returned exclusion filters in your NEXT query_loki_logs
    call to find NEW patterns.

    Args:
        top_n: Number of top patterns (by occurrence count) to save. Default 10.
        reset: If True, clear all accumulated patterns and start fresh.

    Returns:
        Dict with:
        - saved_patterns: patterns saved this iteration (with occurrences)
        - total_accumulated: total unique patterns found across all iterations
        - exclusion_filter: LogQL exclusion string to append to your next query
          e.g. '!= "keyword1" != "keyword2"' to exclude already-found patterns
        - iteration: which iteration this is (1, 2, 3, ...)
    """
    if reset:
        _accumulated_patterns.clear()
        return {
            "status": "reset",
            "total_accumulated": 0,
            "message": "Pattern accumulator cleared. Start fresh queries.",
        }

    if not _query_result_cache:
        return {"error": "No cached results. Run query_loki_logs first."}

    data = _query_result_cache.get("data", {})
    rows = data.get("rows", [])

    if not rows:
        return {"error": "Cache is empty. Run query_loki_logs first."}

    # Extract patterns with example hosts
    patterns_with_hosts = []
    for row in rows:
        log_line = row.get('log', '')
        if not log_line:
            continue
        example_hosts = row.get('example_hosts', '')
        # Also try extracting host directly from this row if not deduped
        if not example_hosts:
            host = _extract_host(row)
            example_hosts = host if host else ''
        patterns_with_hosts.append({
            'log_sample': log_line[:200],  # Truncate long lines
            'example_hosts': example_hosts,
            'signature': _log_signature(log_line),
        })

    # Sort by number of affected hosts descending, then alphabetically
    def _sort_key(p):
        hosts = [h.strip() for h in p['example_hosts'].split(',') if h.strip()]
        return (-len(hosts), p['log_sample'])
    patterns_with_hosts.sort(key=_sort_key)
    top_patterns = patterns_with_hosts[:top_n]

    # Save to accumulator (dedup by signature)
    existing_sigs = {p['signature'] for p in _accumulated_patterns}
    new_patterns = []
    for p in top_patterns:
        if p['signature'] not in existing_sigs:
            _accumulated_patterns.append(p)
            existing_sigs.add(p['signature'])
            new_patterns.append(p)

    # Build exclusion filter from ALL accumulated patterns
    # Extract the most distinctive keyword from each log sample for exclusion
    exclude_keywords = set()
    for p in _accumulated_patterns:
        keyword = _extract_exclusion_keyword(p['log_sample'])
        if keyword:
            exclude_keywords.add(keyword)

    # Build LogQL exclusion string
    if exclude_keywords:
        exclusion_parts = [f'!= "{kw}"' for kw in sorted(exclude_keywords)]
        exclusion_filter = " ".join(exclusion_parts)
    else:
        exclusion_filter = ""

    iteration = len(set(p['signature'] for p in _accumulated_patterns)) // max(top_n, 1) + 1

    return {
        "status": "saved",
        "iteration": iteration,
        "new_patterns_saved": len(new_patterns),
        "saved_patterns": [
            {"sample": p['log_sample'][:150], "example_hosts": p['example_hosts']}
            for p in new_patterns
        ],
        "total_accumulated": len(_accumulated_patterns),
        "exclusion_filter": exclusion_filter,
        "next_step": (
            f"Append this to your next query_loki_logs LogQL query: {exclusion_filter}\n"
            "Example: {support_group=\"CLOUDOPS_SUPPORT\"} " + exclusion_filter + "\n"
            "This excludes already-discovered patterns to find NEW issues.\n"
            "After querying, call save_log_patterns_and_get_exclusions again."
            if exclusion_filter else
            "No exclusion keywords extracted. Try filter_cached_results first."
        ),
    }


def get_accumulated_findings() -> dict:
    """Return all log patterns discovered across all iterations.

    Call this after multiple rounds of iterative log discovery to get a
    consolidated summary of all unique patterns found.

    Returns:
        Dict with all accumulated patterns sorted by occurrence count.
    """
    if not _accumulated_patterns:
        return {
            "status": "empty",
            "message": "No patterns accumulated yet. Run query_loki_logs and "
                       "save_log_patterns_and_get_exclusions first.",
        }

    # Sort by number of affected hosts descending
    def _sort_key(p):
        hosts = [h.strip() for h in p.get('example_hosts', '').split(',') if h.strip()]
        return (-len(hosts), p['log_sample'])
    sorted_patterns = sorted(_accumulated_patterns, key=_sort_key)

    return {
        "status": "ok",
        "total_unique_patterns": len(sorted_patterns),
        "patterns": [
            {
                "rank": i + 1,
                "sample": p['log_sample'][:200],
                "example_hosts": p.get('example_hosts', ''),
            }
            for i, p in enumerate(sorted_patterns)
        ],
    }


def _extract_exclusion_keyword(log_line: str) -> str:
    """Extract the most distinctive keyword from a log line for exclusion.

    Picks the longest non-generic word that's likely unique to this pattern.
    Avoids common log words like 'error', 'warning', timestamps, etc.
    """
    _GENERIC_WORDS = {
        'error', 'err', 'warning', 'warn', 'info', 'debug', 'trace',
        'fatal', 'critical', 'notice', 'the', 'and', 'for', 'not',
        'was', 'with', 'from', 'that', 'this', 'but', 'are', 'has',
        'had', 'have', 'been', 'will', 'can', 'could', 'would',
        'null', 'none', 'true', 'false', 'failed', 'success',
        'request', 'response', 'status', 'code', 'message', 'log',
        'time', 'date', 'level', 'source', 'host', 'port',
    }
    # Extract words (3+ chars, alphanumeric with hyphens/underscores)
    words = re.findall(r'[a-zA-Z][a-zA-Z0-9_-]{2,}', log_line)
    candidates = []
    for w in words:
        wl = w.lower()
        if wl in _GENERIC_WORDS:
            continue
        if len(wl) < 4:
            continue
        # Prefer specific identifiers (contain hyphens, underscores, or mixed case)
        specificity = len(wl)
        if '-' in w or '_' in w:
            specificity += 10
        if any(c.isupper() for c in w[1:]):
            specificity += 5
        candidates.append((specificity, w))

    if not candidates:
        return ""

    # Return the most specific keyword
    candidates.sort(key=lambda x: -x[0])
    return candidates[0][1]


filter_cached_results_tool = FunctionTool(filter_cached_results)
filter_cached_advanced_tool = FunctionTool(filter_cached_advanced)
filter_alerts_by_state_tool = FunctionTool(filter_alerts_by_state)
save_log_patterns_tool = FunctionTool(save_log_patterns_and_get_exclusions)
get_accumulated_findings_tool = FunctionTool(get_accumulated_findings)


# ── Callbacks ───────────────────────────────────────────────────────

def rewrite_meta_instruction(
    callback_context: CallbackContext, llm_request: LlmRequest
):
    """Inject tool results as plain text so the model can see and present them.

    Workaround for LiteLlm/OpenAI format models that can't parse
    function_response parts natively.
    """
    from google.genai import types as genai_types

    # 1. Find the most recent real user query
    original_query = None
    for content in reversed(llm_request.contents):
        if content.role == "user" and content.parts:
            for part in content.parts:
                if (hasattr(part, 'text') and part.text
                        and "Handle the requests" not in part.text
                        and "Latest tool call results" not in part.text
                        and "Here are the tool call results" not in part.text):
                    original_query = part.text
                    break
        if original_query:
            break

    # 2. Collect latest tool results (since last model function_call)
    latest_tool_results = []
    for content in reversed(llm_request.contents):
        if content.parts:
            for part in content.parts:
                if hasattr(part, 'function_response') and part.function_response:
                    fr = part.function_response
                    tool_name = fr.name if hasattr(fr, 'name') else 'unknown'
                    response_data = fr.response if hasattr(fr, 'response') else None
                    if response_data:
                        result_text = _extract_response_text(response_data)
                        if len(result_text) > 12000:
                            result_text = result_text[:12000] + "\n... (truncated)"
                        latest_tool_results.append(
                            f"[{tool_name}] returned:\n{result_text}"
                        )
                elif hasattr(part, 'function_call') and part.function_call:
                    break
        if content.parts and any(
            hasattr(p, 'function_call') and p.function_call
            for p in content.parts
        ):
            break

    if not latest_tool_results:
        return None

    latest_tool_results.reverse()
    results_text = "\n\n".join(latest_tool_results)

    # 3. Build injection
    query_reminder = (f'Original user request: "{original_query}"\n\n'
                      if original_query else "")
    inject_text = (
        f"{query_reminder}"
        f"Latest tool call results:\n\n{results_text}\n\n"
        "If you have all the information needed to answer the original request, "
        "present the results clearly (tables, lists). "
        "If you still need more tool calls, continue. "
        "Do NOT say you have no results."
    )

    # 4. Inject into the appropriate user message
    for content in reversed(llm_request.contents):
        if content.role == "user" and content.parts:
            for part in content.parts:
                if part.text and (
                    "Handle the requests as specified" in part.text
                    or "Latest tool call results" in part.text
                ):
                    part.text = inject_text
                    return None
            if any(hasattr(p, 'text') and p.text
                   and "Handle the requests" not in p.text
                   and "Latest tool call results" not in p.text
                   for p in content.parts):
                break

    for content in reversed(llm_request.contents):
        if content.role == "user":
            parts = content.parts or []
            if not any(hasattr(p, 'text') and p.text for p in parts):
                if not content.parts:
                    content.parts = []
                content.parts.append(
                    genai_types.Part.from_text(text=inject_text)
                )
                return None
            break

    llm_request.contents.append(
        genai_types.Content(
            role="user",
            parts=[genai_types.Part.from_text(text=inject_text)],
        )
    )
    return None


def _extract_response_text(response_data) -> str:
    """Extract readable text from a tool response."""
    if isinstance(response_data, dict):
        # Filter results have a pre-built summary — use directly
        summary = response_data.get('summary')
        if summary and isinstance(summary, str):
            header_parts = []
            for key in ('status', 'match_criteria', 'total_matched', 'total_rows'):
                val = response_data.get(key)
                if val is not None:
                    header_parts.append(f"{key}: {val}")
            if header_parts:
                return '\n'.join(header_parts) + '\n\n' + summary
            return summary
        content_list = response_data.get('content', [])
        if isinstance(content_list, list):
            texts = [item['text'] for item in content_list
                     if isinstance(item, dict) and 'text' in item]
            if texts:
                return '\n'.join(texts)
        return json.dumps(response_data, indent=2, default=str)
    elif isinstance(response_data, str):
        return response_data
    return str(response_data)


# ── Agent Definition ────────────────────────────────────────────────

_tools = [
    filter_cached_results_tool,
    filter_cached_advanced_tool,
    filter_alerts_by_state_tool,
    save_log_patterns_tool,
    get_accumulated_findings_tool,
]
if _grafana_mcp_toolset:
    _tools.append(_grafana_mcp_toolset)

grafana_mcp_agent = Agent(
    name="grafana_mcp_agent",
    description=(
        "Grafana observability specialist — dashboards, Loki log queries, "
        "alerting rules and notifications, incidents, OnCall schedules, and "
        "annotations. For Prometheus/PromQL queries, delegate to prometheus_mcp_agent. "
        "Large query results are cached automatically; use filter_cached_results "
        "or filter_cached_advanced to search, regex-match, or threshold-filter."
    ),
    instruction=load_prompt("grafana_mcp_agent"),
    model=LiteLlm(
        api_base=os.environ.get("LITELLM_API_BASE", "http://localhost:7555/v1"),
        model=os.environ.get("ADK_MODEL", "openai/qwen3.5:9b"),
        api_key="dummy",
    ),
    tools=_tools,
    before_model_callback=rewrite_meta_instruction,
    after_tool_callback=cache_and_summarize,
)

# ADK's `adk web` requires root_agent
root_agent = grafana_mcp_agent
