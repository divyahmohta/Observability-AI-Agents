"""
Observability Agent — master coordinator for observability sub-agents.

Architecture:
  SequentialAgent (observability_agent / root_agent)
    ├── LlmAgent (query_router) — LLM decides which agents are needed
    ├── ParallelAgent (parallel_data_collector)
    │     ├── prometheus_mcp_agent  (output_key → session state)
    │     ├── grafana_mcp_agent     (output_key → session state)
    │     └── synthetic_monitoring_agent   (output_key → session state)
    └── LlmAgent (synthesizer)
          Reads results from session state, synthesizes unified answer.

The router LLM decides which sub-agents are relevant. Non-routed agents
short-circuit in their before_model_callback (no LLM call, no tool calls).
"""

from google.adk.agents.llm_agent import Agent
from google.adk.agents.parallel_agent import ParallelAgent
from google.adk.agents.sequential_agent import SequentialAgent
from google.adk.models.lite_llm import LiteLlm
from google.adk.models import LlmRequest
from google.adk.agents.callback_context import CallbackContext
import json
import os
import sys

# Add project root to path for prompt_loader
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '..'))
from prompt_loader import load_prompt

# ── Import Sub-Agents ───────────────────────────────────────────────

from agents.prometheus_mcp_agent.agent import prometheus_mcp_agent
from agents.grafana_mcp_agent.agent import grafana_mcp_agent
from agents.synthetic_monitoring_agent.agent import synthetic_monitoring_agent

# Store each sub-agent's final response in session state via output_key
prometheus_mcp_agent.output_key = "prometheus_results"
grafana_mcp_agent.output_key = "grafana_results"
synthetic_monitoring_agent.output_key = "synthetic_monitoring_results"

ALL_AGENT_NAMES = ['prometheus_mcp_agent', 'grafana_mcp_agent', 'synthetic_monitoring_agent']


# ── LLM Router ──────────────────────────────────────────────────────

ROUTER_INSTRUCTION = """\
You are a query router. Given a user question, decide which monitoring agents
should handle it. Reply with ONLY a JSON array of agent names. No other text.

Available agents:
- prometheus_mcp_agent: Prometheus metrics, PromQL, CPU/memory/disk/network usage,
  targets, scrape jobs, multi-instance queries, numeric time-series data.
- grafana_mcp_agent: Grafana dashboards, Loki log queries, alert rules, firing
  alerts, incidents, OnCall schedules, annotations, datasources.
- synthetic_monitoring_agent: Synthetic monitoring, SSH-based health
  checks, open issues, known issues, server health, puppet, NTP, DNS, certs.

Rules:
- If the query clearly maps to ONE agent, return just that agent.
- If the query needs multiple agents, return those agents.
- If the query says "all sources", "all alerts", "investigate host",
  "comprehensive check", or is ambiguous, return ALL three agents.
- ALWAYS return a valid JSON array. Nothing else.

Examples:
  "what alerts are firing?" → ["grafana_mcp_agent"]
  "show CPU usage across clusters" → ["prometheus_mcp_agent"]
  "open issues from synthetic monitoring" → ["synthetic_monitoring_agent"]
  "check health of server X from all sources" → ["prometheus_mcp_agent", "grafana_mcp_agent", "synthetic_monitoring_agent"]
  "show firing alerts and prometheus targets" → ["grafana_mcp_agent", "prometheus_mcp_agent"]
"""


def store_routing_decision(callback_context: CallbackContext, llm_response):
    """after_model_callback: parse the router's JSON response into state."""
    if not llm_response or not llm_response.content or not llm_response.content.parts:
        # Fallback: route to all
        callback_context.state["routed_agents"] = ALL_AGENT_NAMES
        return

    text = ""
    for part in llm_response.content.parts:
        if hasattr(part, 'text') and part.text:
            text += part.text

    # Extract JSON array from response (handle markdown code blocks)
    text = text.strip()
    if text.startswith("```"):
        text = text.split("\n", 1)[-1].rsplit("```", 1)[0].strip()

    try:
        agents = json.loads(text)
        if isinstance(agents, list):
            # Validate agent names
            valid = [a for a in agents if a in ALL_AGENT_NAMES]
            if valid:
                callback_context.state["routed_agents"] = valid
                return
    except (json.JSONDecodeError, TypeError):
        pass

    # Fallback: route to all
    callback_context.state["routed_agents"] = ALL_AGENT_NAMES


query_router = Agent(
    name="query_router",
    description="Routes user queries to the appropriate monitoring agents.",
    instruction=ROUTER_INSTRUCTION,
    model=LiteLlm(
        api_base=os.environ.get("LITELLM_API_BASE", "http://localhost:7555/v1"),
        model=os.environ.get("ADK_MODEL", "openai/qwen3.5:9b"),
        api_key="dummy",
    ),
    output_key="routing_decision",
    after_model_callback=store_routing_decision,
)


# ── Sub-Agent Callback Wrappers ─────────────────────────────────────
# Wrap each sub-agent's existing before_model_callback to add a
# routing check. If this agent isn't in 'routed_agents', short-circuit.

def _make_routing_callback(agent_name, original_callback):
    """Create a wrapped callback that checks routing before proceeding."""
    def routing_callback(callback_context, llm_request):
        from google.genai import types as genai_types

        routed = callback_context.state.get("routed_agents", None)
        if routed is not None and agent_name not in routed:
            # This agent was not routed — short-circuit with a skip message
            return genai_types.Content(
                role="model",
                parts=[genai_types.Part.from_text(
                    text=f"[{agent_name}] Not relevant to this query — skipped."
                )],
            )
        # Agent is relevant — call the original callback
        return original_callback(callback_context, llm_request)

    return routing_callback


# Store original callbacks, then wrap them
_orig_prom_cb = prometheus_mcp_agent.before_model_callback
_orig_graf_cb = grafana_mcp_agent.before_model_callback
_orig_monit_cb = synthetic_monitoring_agent.before_model_callback

prometheus_mcp_agent.before_model_callback = _make_routing_callback(
    'prometheus_mcp_agent', _orig_prom_cb
)
grafana_mcp_agent.before_model_callback = _make_routing_callback(
    'grafana_mcp_agent', _orig_graf_cb
)
synthetic_monitoring_agent.before_model_callback = _make_routing_callback(
    'synthetic_monitoring_agent', _orig_monit_cb
)

# ── Parallel Collector ──────────────────────────────────────────────

parallel_data_collector = ParallelAgent(
    name="parallel_data_collector",
    sub_agents=[prometheus_mcp_agent, grafana_mcp_agent, synthetic_monitoring_agent],
)


# ── Synthesizer Callback ────────────────────────────────────────────

def inject_parallel_results(
    callback_context: CallbackContext, llm_request: LlmRequest
):
    """Read sub-agent results from session state and inject as plain text."""
    from google.genai import types as genai_types

    prom_results = callback_context.state.get("prometheus_results", "")
    graf_results = callback_context.state.get("grafana_results", "")
    monit_results = callback_context.state.get("synthetic_monitoring_results", "")

    # Check which agents were routed (for context)
    routed = set(callback_context.state.get("routed_agents", []))

    # Find the original user query
    original_query = ""
    for content in llm_request.contents:
        if content.role == "user" and content.parts:
            for part in content.parts:
                if hasattr(part, 'text') and part.text:
                    original_query = part.text
                    break
        if original_query:
            break

    # Build sections from non-empty results
    sections = []
    if prom_results and prom_results.strip():
        sections.append(
            f"=== Prometheus Agent Results ===\n{prom_results}"
        )
    if graf_results and graf_results.strip():
        sections.append(
            f"=== Grafana Agent Results ===\n{graf_results}"
        )
    if monit_results and monit_results.strip():
        sections.append(
            f"=== Synthetic Monitoring Agent Results ===\n{monit_results}"
        )

    if not sections:
        inject = (
            f'User asked: "{original_query}"\n\n'
            "No results were returned from any of the three monitoring agents. "
            "Report this to the user and suggest they refine their query."
        )
    else:
        results_text = "\n\n---\n\n".join(sections)
        inject = (
            f'User asked: "{original_query}"\n\n'
            f"Results collected from monitoring agents:\n\n{results_text}\n\n"
            "Synthesize these results into a clear, unified answer. "
            "Ignore irrelevant or empty sections. "
            "Group related findings by host or topic. "
            "Present in tables or lists where appropriate. "
            "Do NOT say you have no results if any section above has data."
        )

    # Replace contents with a clean single user message
    llm_request.contents = [
        genai_types.Content(
            role="user",
            parts=[genai_types.Part.from_text(text=inject)],
        )
    ]
    return None


# ── Synthesizer Agent ───────────────────────────────────────────────

synthesizer = Agent(
    name="synthesizer",
    description="Synthesizes results from parallel monitoring agents.",
    instruction=load_prompt("observability_agent"),
    model=LiteLlm(
        api_base=os.environ.get("LITELLM_API_BASE", "http://localhost:7555/v1"),
        model=os.environ.get("ADK_MODEL", "openai/qwen3.5:9b"),
        api_key="dummy",
    ),
    before_model_callback=inject_parallel_results,
)

# ── Root Agent ──────────────────────────────────────────────────────
# Sequential: route → collect in parallel → synthesize.

observability_agent = SequentialAgent(
    name="observability_agent",
    description=(
        "Observability master agent that routes queries, runs relevant "
        "sub-agents in parallel, then synthesizes results."
    ),
    sub_agents=[query_router, parallel_data_collector, synthesizer],
)

root_agent = observability_agent
