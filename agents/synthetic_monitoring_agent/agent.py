"""
"""Synthetic Monitoring Agent — synthetic monitoring specialist.

Provides tools to check current and historical server health issues
detected by SSH-based synthetic monitoring scripts.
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

from .monit_tools import (
    get_open_issues,
    search_historical_issues,
    filter_cached_issues,
    filter_cached_advanced,
)


# -- FunctionTools -------------------------------------------------------

get_open_issues_tool = FunctionTool(get_open_issues)
search_historical_issues_tool = FunctionTool(search_historical_issues)
filter_cached_issues_tool = FunctionTool(filter_cached_issues)
filter_cached_advanced_tool = FunctionTool(filter_cached_advanced)

_tools = [
    get_open_issues_tool,
    search_historical_issues_tool,
    filter_cached_issues_tool,
    filter_cached_advanced_tool,
]


# -- Callback: inject tool results as plain text -------------------------

def rewrite_meta_instruction(
    callback_context: CallbackContext, llm_request: LlmRequest
):
    """Inject tool results as plain text for LiteLlm compatibility."""
    from google.genai import types as genai_types

    original_query = None
    for content in reversed(llm_request.contents):
        if content.role == "user" and content.parts:
            for part in content.parts:
                if (hasattr(part, 'text') and part.text
                        and "Handle the requests" not in part.text
                        and "Latest tool call results" not in part.text):
                    original_query = part.text
                    break
        if original_query:
            break

    latest_tool_results = []
    for content in reversed(llm_request.contents):
        if content.parts:
            for part in content.parts:
                if hasattr(part, 'function_response') and part.function_response:
                    fr = part.function_response
                    tool_name = fr.name if hasattr(fr, 'name') else 'unknown'
                    response_data = fr.response if hasattr(fr, 'response') else None
                    if response_data:
                        result_text = json.dumps(response_data, indent=2, default=str)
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

    query_reminder = (f'Original user request: "{original_query}"\n\n'
                      if original_query else "")
    inject_text = (
        f"{query_reminder}"
        f"Latest tool call results:\n\n{results_text}\n\n"
        "Present the results clearly. Filter out metrics unrelated to the "
        "user's query. Group issues by hostname when possible."
    )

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


# -- Agent ---------------------------------------------------------------

synthetic_monitoring_agent = Agent(
    name="synthetic_monitoring_agent",
    description=(
        "Synthetic monitoring specialist. Checks the monitoring system for "
        "current and historical server health issues detected by SSH-based monitoring "
        "scripts. Covers metrics like disk, CPU, memory, NTP, DNS, certificate expiry, "
        "services, and more. Use this agent when investigating server health issues "
        "or when Prometheus/Grafana metrics are insufficient."
    ),
    instruction=load_prompt("synthetic_monitoring_agent"),
    model=LiteLlm(
        api_base=os.environ.get("LITELLM_API_BASE", "http://localhost:7555/v1"),
        model=os.environ.get("ADK_MODEL", "openai/qwen3.5:9b"),
        api_key="dummy",
    ),
    tools=_tools,
    before_model_callback=rewrite_meta_instruction,
)

root_agent = synthetic_monitoring_agent
