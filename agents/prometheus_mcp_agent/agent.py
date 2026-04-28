"""
Prometheus MCP Agent — multi-instance Prometheus monitoring specialist.

Custom FunctionTools for cross-instance PromQL queries with caching
and a two-phase cache/filter pipeline for large result sets.

For single-instance Prometheus queries, Loki logs, dashboards, and
alerts, use grafana_mcp_agent instead.
"""

from google.adk.agents.llm_agent import Agent
from google.adk.models.lite_llm import LiteLlm
from google.adk.models import LlmRequest
from google.adk.agents.callback_context import CallbackContext
from google.adk.tools.function_tool import FunctionTool
import os
import sys
import json

# Add project root to path for prompt_loader
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '..'))
from prompt_loader import load_prompt

from .prom_tools import (
    get_instance_config,
    _get_full_instance_config,
    query_all_instances_raw,
    range_query_all_instances_raw,
    build_cache_from_instant,
    build_cache_from_range,
    filter_parsed_data,
    filter_parsed_data_advanced,
)


# ── Instance Config ──────────────────────────────────────────────────

_instances = get_instance_config()
_primary_name = os.environ.get("PROMETHEUS_PRIMARY_INSTANCE", "")
if _primary_name and _primary_name in _instances:
    _primary_url = _instances[_primary_name]
elif _instances:
    _primary_name = next(iter(_instances))
    _primary_url = _instances[_primary_name]
else:
    _primary_name = "default"
    _primary_url = "http://localhost:9090"


# ── Cache (module-level, shared between tools and callback) ─────────

_query_result_cache = {}


# ── FunctionTool Wrappers ───────────────────────────────────────────

def list_instances() -> dict:
    """List all configured Prometheus instances with their names, URLs, and alternate URLs."""
    full_config = _get_full_instance_config()
    if not full_config:
        return {"error": "No Prometheus instances configured. "
                "Set PROMETHEUS_INSTANCES or PROMETHEUS_URLS in .env"}
    instances_info = {}
    for name, urls in full_config.items():
        instances_info[name] = {
            "primary_url": urls[0],
            "alternate_urls": urls[1:] if len(urls) > 1 else [],
        }
    return {
        "instances": instances_info,
        "count": len(full_config),
        "primary": _primary_name,
    }


def query_all_instances(
    query: str,
    instances: str = "",
    time: str = "",
) -> dict:
    """Execute an instant PromQL query across all (or specified) Prometheus instances.

    Returns a schema summary with column names and per-instance result counts.
    Full results are cached — call filter_cached_results or filter_cached_advanced
    to retrieve matching rows.

    Args:
        query: PromQL expression (e.g. 'up', 'node_cpu_seconds_total', rate(...)).
        instances: Optional comma-separated instance names to query (e.g. 'QC' or 'QC,BC').
                   Leave empty to query ALL configured instances.
        time: Optional evaluation time. Accepts: 'now', 'now-1h', 'now-6h',
              Unix timestamp, or RFC3339. Defaults to current time.

    Returns:
        Schema with columns, per-instance counts, and next_step instructions.
    """
    raw = query_all_instances_raw(query, instances, time)
    if "error" in raw:
        return raw

    cache = build_cache_from_instant(raw)
    _query_result_cache.clear()
    _query_result_cache.update(cache)

    per_instance_counts = {
        n: len(d["rows"]) for n, d in cache["instances"].items()
    }

    return {
        "status": "cached",
        "query": query,
        "columns": cache["columns"],
        "total_rows": cache["total_rows"],
        "per_instance_counts": per_instance_counts,
        "errors": cache.get("errors"),
        "next_step": (
            "Results are cached. Call filter_cached_results for text matching "
            "or filter_cached_advanced for numeric comparisons. "
            "Use match_value='' with operator='contains' to return ALL rows. "
            "Available columns: " + ", ".join(cache["columns"])
        ),
    }


def range_query_all_instances(
    query: str,
    start: str,
    end: str,
    step: str = "60s",
    instances: str = "",
) -> dict:
    """Execute a range PromQL query across all (or specified) Prometheus instances.

    Results are summarized per-series with latest_value, min, max, avg, and samples.
    Full results cached for filtering.

    Args:
        query: PromQL expression.
        start: Range start time ('now-1h', 'now-6h', 'now-1d', Unix timestamp, RFC3339).
        end: Range end time ('now', Unix timestamp, RFC3339).
        step: Query resolution step (default '60s'). Examples: '15s', '60s', '5m'.
        instances: Optional comma-separated instance names. Empty = all.

    Returns:
        Schema with columns (including min/max/avg), per-instance counts.
    """
    raw = range_query_all_instances_raw(query, start, end, step, instances)
    if "error" in raw:
        return raw

    cache = build_cache_from_range(raw)
    _query_result_cache.clear()
    _query_result_cache.update(cache)

    per_instance_counts = {
        n: len(d["rows"]) for n, d in cache["instances"].items()
    }

    return {
        "status": "cached",
        "query": query,
        "query_type": "range",
        "columns": cache["columns"],
        "total_rows": cache["total_rows"],
        "per_instance_counts": per_instance_counts,
        "errors": cache.get("errors"),
        "next_step": (
            "Range results cached (with min/max/avg per series). "
            "Call filter_cached_results or filter_cached_advanced to filter. "
            "Available columns: " + ", ".join(cache["columns"])
        ),
    }


def filter_cached_results(
    match_field: str = "value",
    match_value: str = "",
    operator: str = "contains",
) -> dict:
    """Filter cached Prometheus query results by text matching.

    Call AFTER query_all_instances or range_query_all_instances.

    Args:
        match_field: Column to filter on (e.g. 'job', 'instance', 'value', 'PROM_INSTANCE').
        match_value: Value to match. Use '' with operator='contains' to return ALL rows.
        operator: 'contains' (default), 'equals', 'not_equals', 'not_contains'.

    Returns:
        Per-instance matching rows with formatted summary.
    """
    if not _query_result_cache:
        return {"error": "No cached results. Call query_all_instances first."}
    try:
        return filter_parsed_data(
            _query_result_cache, match_field, match_value, operator
        )
    except Exception:
        return {"error": "Filter failed. Try query_all_instances again."}


def filter_cached_advanced(
    match_field: str,
    match_value: str,
    operator: str = ">",
    value_type: str = "auto",
) -> dict:
    """Filter cached results using numeric comparison.

    Call AFTER query_all_instances or range_query_all_instances.

    Args:
        match_field: Column to compare (e.g. 'value', 'latest_value', 'avg', 'max').
        match_value: Numeric threshold (e.g. '90', '0.5', '1024').
        operator: '>', '>=', '<', '<=', '==', '!='.
        value_type: 'auto' (default) or 'number'.

    Returns:
        Per-instance matching rows with formatted summary.
    """
    if not _query_result_cache:
        return {"error": "No cached results. Call query_all_instances first."}
    try:
        return filter_parsed_data_advanced(
            _query_result_cache, match_field, match_value, operator, value_type
        )
    except Exception:
        return {"error": "Advanced filter failed. Try query_all_instances again."}


# ── FunctionTool Registration ───────────────────────────────────────

list_instances_tool = FunctionTool(list_instances)
query_all_instances_tool = FunctionTool(query_all_instances)
range_query_all_instances_tool = FunctionTool(range_query_all_instances)
filter_cached_results_tool = FunctionTool(filter_cached_results)
filter_cached_advanced_tool = FunctionTool(filter_cached_advanced)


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
        "present the results clearly (tables, lists). Include instance names. "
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

# Build tool list
_tools = [
    list_instances_tool,
    query_all_instances_tool,
    range_query_all_instances_tool,
    filter_cached_results_tool,
    filter_cached_advanced_tool,
]

prometheus_mcp_agent = Agent(
    name="prometheus_mcp_agent",
    description=(
        "Multi-instance Prometheus monitoring specialist that queries and "
        "analyzes metrics across multiple Prometheus/VictoriaMetrics instances "
        "simultaneously. Supports cross-instance PromQL, caching, and filtering. "
        "For single-instance queries, dashboards, alerts, or Loki logs, use "
        "grafana_mcp_agent instead."
    ),
    instruction=load_prompt("prometheus_mcp_agent"),
    model=LiteLlm(
        api_base=os.environ.get("LITELLM_API_BASE", "http://localhost:7555/v1"),
        model=os.environ.get("ADK_MODEL", "openai/qwen3.5:9b"),
        api_key="dummy",
    ),
    tools=_tools,
    before_model_callback=rewrite_meta_instruction,
)

# ADK's `adk web` requires root_agent
root_agent = prometheus_mcp_agent
