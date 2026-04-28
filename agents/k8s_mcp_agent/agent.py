from google.adk.agents.llm_agent import Agent
from google.adk.models.lite_llm import LiteLlm
from google.adk.models import LlmRequest
from google.adk.agents.callback_context import CallbackContext
from google.adk.tools.mcp_tool import McpToolset, StdioConnectionParams
from google.adk.tools.function_tool import FunctionTool
from mcp.client.stdio import StdioServerParameters
import os
import sys

# Add project root to path for prompt_loader
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '..'))
from prompt_loader import load_prompt

# Import cluster identification tools
from .cluster_tools import (
    identify_cluster_from_prompt,
    list_available_clusters,
    set_cluster_context,
    search_object_across_clusters,
    extract_k8s_object_name,
    get_resource_all_clusters,
    parse_kubectl_table,
    filter_parsed_data,
    filter_parsed_data_advanced,
)

tiktoken_cache_dir = os.environ.get("TIKTOKEN_CACHE_DIR", "")
if tiktoken_cache_dir:
    os.environ["TIKTOKEN_CACHE_DIR"] = tiktoken_cache_dir

# Use consolidated kubeconfig with all clusters
# Set via environment variable or use default path
CONSOLIDATED_KUBECONFIG = os.environ.get(
    "KUBECONFIG",
    os.path.join(os.path.dirname(__file__), '..', '..', 'kubeconfigs', 'all-clusters.yaml')
)

# Initialize the Kubernetes MCP server toolset with multi-cluster support
server_params = StdioServerParameters(
    command="npx",
    args=["-y", "mcp-server-kubernetes"],
    env={
        "KUBECONFIG": CONSOLIDATED_KUBECONFIG,  # Consolidated multi-cluster config
        "ALLOW_ONLY_NON_DESTRUCTIVE_TOOLS": "true",
        "KUBECTL_REQUEST_TIMEOUT": "10s",
        "SPAWN_MAX_BUFFER": "65536000",  # Max buffer for kubectl spawnSync (~64MB)
    }
)

connection_params = StdioConnectionParams(
    server_params=server_params,
    timeout=60.0  # Longer timeout for large cluster operations
)

k8s_mcp_toolset = McpToolset(
    connection_params=connection_params,
    tool_name_prefix="k8s_"
)

# Create cluster management function tools
def identify_cluster(prompt_text: str) -> dict:
    """Identify which Kubernetes cluster to query based on user prompt or description."""
    return identify_cluster_from_prompt(prompt_text, CONSOLIDATED_KUBECONFIG)

def list_clusters() -> dict:
    """List all available Kubernetes clusters."""
    return list_available_clusters(CONSOLIDATED_KUBECONFIG)

def set_context(cluster_name: str) -> dict:
    """Set the Kubernetes context to a specific cluster."""
    return set_cluster_context(cluster_name, CONSOLIDATED_KUBECONFIG)

def search_all_clusters(object_name: str) -> dict:
    """
    Search for a Kubernetes object across all clusters.
    Use this when cluster is not specified in the prompt.
    Automatically finds which cluster(s) contain the object.
    """
    return search_object_across_clusters(object_name, CONSOLIDATED_KUBECONFIG)

def query_all_clusters(resource_type: str, namespace: str = "", label_selector: str = "", output_format: str = "", custom_columns: str = "", clusters: str = "") -> dict:
    """
    Get a Kubernetes resource from one, some, or ALL clusters in one call. Returns combined results.
    Use this for any query that says 'all clusters', 'each cluster', 'across clusters', or 'any cluster'.
    Also use for single-cluster queries that need custom-columns for precise data the MCP server cannot provide.

    Args:
        resource_type: K8s resource (e.g. 'nodes', 'pods', 'deployments', 'services')
        namespace: Optional namespace. Leave empty for cluster-scoped resources or to search all namespaces.
        label_selector: Optional label filter (e.g. 'app=nginx', 'node-role.kubernetes.io/master')
        output_format: Optional output flag (e.g. '-o wide', '-o name'). Leave empty for default table with STATUS column. Ignored when custom_columns is set.
        custom_columns: Optional. Kubectl custom-columns spec for precise field extraction.
            Format: 'HEADER1:.json.path1,HEADER2:.json.path2'
            Examples:
              Nodes with CPU and memory: 'NAME:.metadata.name,CPU:.status.capacity.cpu,MEMORY:.status.capacity.memory'
              Pods with IP: 'NAME:.metadata.name,NAMESPACE:.metadata.namespace,IP:.status.podIP,NODE:.spec.nodeName'
              Nodes with labels: 'NAME:.metadata.name,LABELS:.metadata.labels'
            When set, output_format is ignored.
        clusters: Optional. Comma-separated cluster names to query (e.g. 'QC1' or 'QC1,QC2').
            Leave empty to query ALL clusters. Use this to target specific clusters.

    Returns:
        Dict with 'results' mapping cluster_name -> kubectl output text, and 'errors' if any.
    """
    return get_resource_all_clusters(
        resource_type, CONSOLIDATED_KUBECONFIG,
        namespace=namespace, label_selector=label_selector,
        output_format=output_format,
        custom_columns=custom_columns,
        clusters=clusters,
    )


# --- Two-phase query result processing ---
# Cache stores parsed results from the last multi-cluster query.
# Modified in-place so both the callback and tool can access it.
_query_result_cache = {}

def cache_and_summarize(tool, args, tool_context, tool_response):
    """after_tool_callback: For query_all_clusters, cache the full parsed
    results and return only the schema (columns + per-cluster counts) to the LLM.
    The LLM then calls filter_cached_results() with specific match criteria.
    Filter tools self-compact their output (compact header + distributions + max rows
    that fit) so no stripping is needed here."""

    tool_name = getattr(tool, 'name', '')

    # --- Intercept MCP tools (k8s__kubectl_get only) for large responses ---
    # Skip logs, describe, etc. — only cache tabular "get" output
    if tool_name.startswith('k8s__') and 'get' in tool_name:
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
            elif isinstance(tool_response, str):
                raw_text = tool_response

            # Only cache if response is large (more than 40 lines or 3KB)
            line_count = raw_text.count('\n') + 1
            if line_count < 40 and len(raw_text) < 3000:
                return None  # Small response — pass through

            # Try to parse as JSON first (MCP often returns JSON arrays/objects)
            import json
            parsed = None
            try:
                json_data = json.loads(raw_text)
                # Handle JSON array of objects (e.g. [{name, namespace, status, ...}, ...])
                if isinstance(json_data, list) and json_data and isinstance(json_data[0], dict):
                    columns = list(json_data[0].keys())
                    rows = [{k: str(v) for k, v in item.items()} for item in json_data if isinstance(item, dict)]
                    parsed = {"columns": columns, "rows": rows}
                # Handle JSON object with "items" array (kubectl JSON output)
                elif isinstance(json_data, dict) and 'items' in json_data and isinstance(json_data['items'], list):
                    items = json_data['items']
                    if items and isinstance(items[0], dict):
                        # Extract flat key-value pairs from each item
                        def _flatten_item(item):
                            flat = {}
                            metadata = item.get('metadata', {})
                            status = item.get('status', {})
                            spec = item.get('spec', {})
                            flat['name'] = metadata.get('name', '')
                            flat['namespace'] = metadata.get('namespace', '')
                            flat['kind'] = item.get('kind', '')
                            flat['status'] = status.get('phase', '')
                            flat['createdAt'] = metadata.get('creationTimestamp', '')
                            return flat
                        rows = [_flatten_item(i) for i in items]
                        columns = list(rows[0].keys()) if rows else []
                        parsed = {"columns": columns, "rows": rows}
            except (json.JSONDecodeError, ValueError, TypeError):
                pass

            # Fall back to kubectl table parsing
            if not parsed:
                parsed = parse_kubectl_table(raw_text)
            if not parsed['rows']:
                return None

            resource_type = ''
            if isinstance(args, dict):
                resource_type = args.get('resourceType', args.get('resource_type', ''))

            _query_result_cache.clear()
            _query_result_cache.update({
                "resource_type": resource_type,
                "columns": parsed["columns"],
                "total_rows": len(parsed["rows"]),
                "clusters": {"_single": parsed},
                "errors": None,
            })

            all_columns = parsed["columns"]
            schema = {
                "status": "cached",
                "resource_type": resource_type,
                "columns": all_columns,
                "total_rows": len(parsed["rows"]),
                "per_cluster_counts": {"_single": len(parsed["rows"])},
                "errors": None,
                "next_step": (
                    "Results are cached. Call filter_cached_results for text matching "
                    "or filter_cached_advanced for numeric/age/version comparisons. "
                    "filter_cached_results(match_field='STATUS', match_value='NotReady'). "
                    "filter_cached_advanced(match_field='AGE', match_value='30d', operator='<', value_type='age'). "
                    "Use match_value='' with operator='contains' to return ALL rows. "
                    "Available columns: " + ", ".join(all_columns)
                ),
            }
            return schema
        except Exception:
            return None  # Parsing failed — pass through raw

    # --- Intercept query_all_clusters ---
    if tool_name != 'query_all_clusters':
        return None  # Pass through all other tools unchanged

    # For -o name output, results are already compact — pass through
    try:
        output_format = args.get('output_format', '') if isinstance(args, dict) else ''
    except Exception:
        output_format = ''
    if output_format and '-o name' in output_format:
        return None

    try:
        raw_results = tool_response.get('results', {}) if isinstance(tool_response, dict) else {}
        resource_type = tool_response.get('resource_type', args.get('resource_type', '') if isinstance(args, dict) else '')
        errors = tool_response.get('errors') if isinstance(tool_response, dict) else None

        parsed_clusters = {}
        all_columns = []
        total_rows = 0
        per_cluster_counts = {}

        for cluster, raw_output in raw_results.items():
            if isinstance(raw_output, str):
                parsed = parse_kubectl_table(raw_output)
            else:
                parsed = {"columns": [], "rows": []}
            parsed_clusters[cluster] = parsed
            count = len(parsed["rows"])
            total_rows += count
            per_cluster_counts[cluster] = count
            if parsed["columns"] and not all_columns:
                all_columns = parsed["columns"]

        # Store full parsed data in cache (modify in-place)
        _query_result_cache.clear()
        _query_result_cache.update({
            "resource_type": resource_type,
            "columns": all_columns,
            "total_rows": total_rows,
            "clusters": parsed_clusters,
            "errors": errors,
        })

        # Return schema-only response to LLM
        schema = {
            "status": "cached",
            "resource_type": resource_type,
            "columns": all_columns,
            "total_rows": total_rows,
            "per_cluster_counts": per_cluster_counts,
            "errors": errors,
            "next_step": (
                "Results are cached. Call filter_cached_results for text matching "
                "or filter_cached_advanced for numeric/age/version comparisons. "
                "filter_cached_results(match_field='STATUS', match_value='NotReady'). "
                "filter_cached_advanced(match_field='AGE', match_value='30d', operator='<', value_type='age'). "
                "Available columns: " + ", ".join(all_columns)
            ),
        }
        return schema
    except Exception:
        # Parsing/caching failed — let the raw tool_response pass through to the LLM
        return None


def filter_cached_results(
    match_field: str = "STATUS",
    match_value: str = "",
    operator: str = "contains",
) -> dict:
    """Filter the cached multi-cluster query results by field criteria.

    Call this AFTER query_all_clusters returns a schema. The full results
    are already cached — this filters and returns only matching rows.

    Args:
        match_field: Column to filter on. Common: STATUS, NAME, NAMESPACE, ROLES, AGE.
        match_value: Value to match. Examples: 'NotReady', 'Running', 'CrashLoopBackOff', 'worker'.
                     Use empty string '' with operator='contains' to return ALL rows.
        operator: How to match. One of:
            'contains' (default) - field contains the value
            'equals' - exact match
            'not_equals' - field does not equal
            'not_contains' - field does not contain

    Returns:
        Dict with per-cluster matching rows, counts, and formatted summary.
    """
    if not _query_result_cache:
        return {"error": "No cached results. Call query_all_clusters first."}
    if "clusters" not in _query_result_cache:
        return {"error": "No parsed cluster data in cache. Call query_all_clusters first."}
    try:
        return filter_parsed_data(_query_result_cache, match_field, match_value, operator)
    except Exception:
        # LLM sent bad field/operator — fall back to dumping all cached rows unfiltered
        try:
            fallback_lines = []
            for cluster, cdata in _query_result_cache.get("clusters", {}).items():
                rows = cdata.get("rows", [])
                cols = cdata.get("columns", []) or _query_result_cache.get("columns", [])
                fallback_lines.append(f"{cluster}: {len(rows)} rows")
                for row in rows:
                    vals = [row.get(c, "") for c in cols] if cols else [str(v) for v in row.values()]
                    fallback_lines.append(f"  {' | '.join(vals)}")
            return {
                "status": "fallback_unfiltered",
                "note": f"Filter failed (field='{match_field}', operator='{operator}'). Returning all rows.",
                "summary": "\n".join(fallback_lines),
            }
        except Exception:
            return {"error": "Filter and fallback both failed. Try query_all_clusters again."}


def filter_cached_advanced(
    match_field: str,
    match_value: str,
    operator: str = ">",
    value_type: str = "auto",
) -> dict:
    """Filter cached results using arithmetic, age/date, or version comparisons.

    Call this AFTER query_all_clusters returns a schema. Works on the same cache
    as filter_cached_results but supports numeric/date/version operators.

    Args:
        match_field: Column to compare. Examples: AGE, CREATED, CPU, MEMORY, KERNEL, VERSION.
        match_value: Threshold to compare against. Format depends on value_type:
            - age: kubectl age string like '30d', '12h', '7d', '365d'
            - version: dotted version like '5.15.15', '1.28.0'
            - number: plain number or K8s quantity like '8', '16', '32Gi', '500m'
            - auto: auto-detects from the value format
            Note: The field values can be either kubectl relative age (30d) or
            ISO datetime (2026-01-15T10:30:00Z). Both are handled automatically
            using datetime.now() for datetime fields.
        operator: Comparison operator. One of: '>', '>=', '<', '<=', '==', '!='
            Examples:
              AGE < '30d'  → nodes/pods younger than 30 days
              AGE > '365d' → resources older than a year
              CREATED < '30d' → resources created in the last 30 days (from creationTimestamp)
              KERNEL > '5.15.15' → kernel version above 5.15.15
              CPU >= '8'   → nodes with 8 or more CPU cores
              MEMORY > '32Gi' → nodes with more than 32Gi memory
        value_type: How to interpret the values. One of:
            'auto' (default) - auto-detect: tries age → version → number
            'age' - kubectl age strings (30d, 5h, 12h30m) or ISO datetime (2026-01-15T10:30:00Z)
            'version' - dotted version strings (5.15.15, 1.28.2)
            'number' - numeric or K8s quantity (8, 32Gi, 500m)

    Returns:
        Dict with per-cluster matching rows, counts, and formatted summary.
    """
    if not _query_result_cache:
        return {"error": "No cached results. Call query_all_clusters first."}
    if "clusters" not in _query_result_cache:
        return {"error": "No parsed cluster data in cache. Call query_all_clusters first."}
    try:
        return filter_parsed_data_advanced(
            _query_result_cache, match_field, match_value, operator, value_type
        )
    except Exception:
        try:
            fallback_lines = []
            for cluster, cdata in _query_result_cache.get("clusters", {}).items():
                rows = cdata.get("rows", [])
                cols = cdata.get("columns", []) or _query_result_cache.get("columns", [])
                fallback_lines.append(f"{cluster}: {len(rows)} rows")
                for row in rows:
                    vals = [row.get(c, "") for c in cols] if cols else [str(v) for v in row.values()]
                    fallback_lines.append(f"  {' | '.join(vals)}")
            return {
                "status": "fallback_unfiltered",
                "note": f"Advanced filter failed (field='{match_field}', op='{operator}', type='{value_type}'). Returning all rows.",
                "summary": "\n".join(fallback_lines),
            }
        except Exception:
            return {"error": "Advanced filter and fallback both failed. Try query_all_clusters again."}


# Wrap as FunctionTools
identify_cluster_tool = FunctionTool(identify_cluster)
list_clusters_tool = FunctionTool(list_clusters)
set_context_tool = FunctionTool(set_context)
search_all_clusters_tool = FunctionTool(search_all_clusters)
query_all_clusters_tool = FunctionTool(query_all_clusters)
filter_cached_results_tool = FunctionTool(filter_cached_results)
filter_cached_advanced_tool = FunctionTool(filter_cached_advanced)


def rewrite_meta_instruction(
    callback_context: CallbackContext, llm_request: LlmRequest
):
    """Inject tool results as plain text so the model can see and present them.

    Handles multiple tool calls correctly:
    - After intermediate calls (e.g. set_context): includes original query + latest
      result + tells model to continue if more work is needed
    - After final call (e.g. kubectl_get): includes original query + all results +
      tells model to present data

    The ADK injects 'Handle the requests as specified in the System Instruction'
    when the last user message has no text. The model (via LiteLLM/OpenAI format)
    often can't parse function_response parts, so we extract them as plain text.
    """
    from google.genai import types as genai_types
    import json

    # 1. Find the MOST RECENT user query (last user message with actual text,
    #    excluding our injected messages and ADK fallback messages)
    original_query = None
    for content in reversed(llm_request.contents):
        if content.role == "user" and content.parts:
            for part in content.parts:
                if (
                    hasattr(part, 'text') and part.text
                    and "Handle the requests" not in part.text
                    and "Latest tool call results" not in part.text
                    and "Here are the tool call results" not in part.text
                ):
                    original_query = part.text
                    break
        if original_query:
            break

    # 2. Collect ONLY the most recent tool result(s) since last model function_call
    #    Walk backwards to find tool results after the last model turn
    latest_tool_results = []
    for content in reversed(llm_request.contents):
        if content.parts:
            for part in content.parts:
                if hasattr(part, 'function_response') and part.function_response:
                    fr = part.function_response
                    tool_name = fr.name if hasattr(fr, 'name') else 'unknown_tool'
                    response_data = fr.response if hasattr(fr, 'response') else None
                    if response_data:
                        result_text = _extract_response_text(response_data)
                        if len(result_text) > 12000:
                            result_text = result_text[:12000] + "\n... (truncated)"
                        latest_tool_results.append(f"[{tool_name}] returned:\n{result_text}")
                elif hasattr(part, 'function_call') and part.function_call:
                    # Hit a model function_call — stop, we only want results after last call
                    break
        else:
            continue
        # If we broke out of the inner loop (hit function_call), break outer too
        if content.parts and any(
            hasattr(p, 'function_call') and p.function_call for p in content.parts
        ):
            break

    if not latest_tool_results:
        return None  # No tool results, let the normal flow handle it

    latest_tool_results.reverse()  # Restore chronological order
    results_text = "\n\n".join(latest_tool_results)

    # 3. Build injection text: original query + results + smart continuation
    query_reminder = f'Original user request: "{original_query}"\n\n' if original_query else ""
    inject_text = (
        f"{query_reminder}"
        f"Latest tool call results:\n\n{results_text}\n\n"
        "If you have all the information needed to answer the original request, "
        "present the results in a clear, formatted way (tables, lists, etc). "
        "Include cluster name and namespace. "
        "If you still need to make more tool calls to fulfill the request, continue with the next tool call. "
        "Do NOT say you have no results. Do NOT just acknowledge."
    )

    # 4. Inject into the appropriate user message
    # Only target messages AFTER the most recent real user query
    # Case 1: Rewrite the LAST matching fallback/injection (not older ones from previous turns)
    for content in reversed(llm_request.contents):
        if content.role == "user" and content.parts:
            for part in content.parts:
                if part.text and (
                    "Handle the requests as specified" in part.text
                    or "Latest tool call results" in part.text
                ):
                    part.text = inject_text
                    return None
            # If we hit a real user message, stop — don't touch older turns
            if any(
                hasattr(p, 'text') and p.text
                and "Handle the requests" not in p.text
                and "Latest tool call results" not in p.text
                for p in content.parts
            ):
                break

    # Case 2: Find last empty user message and fill it
    for content in reversed(llm_request.contents):
        if content.role == "user":
            parts = content.parts or []
            has_text = any(hasattr(p, 'text') and p.text for p in parts)
            if not has_text:
                if not content.parts:
                    content.parts = []
                content.parts.append(
                    genai_types.Part.from_text(text=inject_text)
                )
                return None
            break

    # Case 3: Append a new user message
    llm_request.contents.append(
        genai_types.Content(
            role="user",
            parts=[genai_types.Part.from_text(text=inject_text)],
        )
    )
    return None


def _extract_response_text(response_data) -> str:
    """Extract readable text from a tool response.

    For filter results (contain 'summary' key), extract the pre-built summary
    directly instead of JSON-serializing the whole dict — this avoids JSON
    overhead eating into the char budget.
    """
    import json
    if isinstance(response_data, dict):
        # Filter results already have a self-managed summary — use it directly
        summary = response_data.get('summary')
        if summary and isinstance(summary, str):
            # Prepend key metadata so LLM sees counts at a glance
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
            texts = [
                item['text'] for item in content_list
                if isinstance(item, dict) and 'text' in item
            ]
            if texts:
                return '\n'.join(texts)
        return json.dumps(response_data, indent=2, default=str)
    elif isinstance(response_data, str):
        return response_data
    return str(response_data)


k8s_mcp_agent = Agent(
    name="k8s_mcp_agent",
    description=(
        "Multi-cluster Kubernetes Administrator that can query and analyze objects "
        "across multiple Kubernetes clusters. "
        "Automatically identifies the target cluster from issue descriptions and "
        "provides read-only diagnostic information."
    ),
    instruction=load_prompt("k8s_mcp_agent"),
    model=LiteLlm(
        api_base=os.environ.get("LITELLM_API_BASE", "http://localhost:7555/v1"),
        model=os.environ.get("ADK_MODEL", "openai/qwen3.5:9b"),
        api_key="dummy",
    ),
    tools=[
        identify_cluster_tool,
        list_clusters_tool,
        set_context_tool,
        search_all_clusters_tool,
        query_all_clusters_tool,
        filter_cached_results_tool,
        filter_cached_advanced_tool,
        k8s_mcp_toolset
    ],
    before_model_callback=rewrite_meta_instruction,
    after_tool_callback=cache_and_summarize,
)

# ADK's `adk web` requires the entry-point agent to be named root_agent
root_agent = k8s_mcp_agent
