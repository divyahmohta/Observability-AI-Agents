# Architecture

## Overview

The system is a **multi-agent observability platform** built on [Google ADK](https://github.com/google/adk-python). A top-level `SequentialAgent` orchestrates the full query lifecycle:

```
User Query
    │
    ▼
SequentialAgent (observability_agent)
    │
    ├─ 1. Query Router (LlmAgent)
    │     Classifies the query and sets dispatch flags in shared state
    │
    ├─ 2. Parallel Executor (ParallelAgent)
    │     Runs enabled specialist agents concurrently:
    │       • prometheus_mcp_agent
    │       • grafana_mcp_agent
    │       • k8s_mcp_agent
    │       • synthetic_monitoring_agent
    │
    └─ 3. Synthesizer (LlmAgent)
          Reads all agent results from state, correlates, and presents
          a unified answer
```

## Agent Details

### Query Router

An `LlmAgent` that reads the user query and sets boolean flags in `state["agents_to_run"]`. Each specialist agent's `before_agent_callback` checks its flag — if `False`, the agent skips execution entirely. This avoids wasting LLM calls on irrelevant agents.

### Prometheus Agent

- **Tools**: `query_all_instances`, `range_query_all_instances`, `filter_cached_results`, `filter_cached_advanced`, `list_instances`
- Queries multiple Prometheus instances in parallel, caches results, returns schema
- DNS-aware filtering: hostname↔IP resolution when filtering by `instance` column
- Handles PromQL construction with guardrails (common mistake detection in prompt)

### Grafana Agent

- **Tools**: MCP toolset via `mcp-grafana` (uvx) + custom filter tools
- Covers dashboards, Loki log queries, alerting rules, incidents, on-call schedules
- Iterative log discovery pattern for broad queries ("find top infra issues")
- `save_log_patterns_and_get_exclusions` enables multi-pass deduplication

### Kubernetes Agent

- **Tools**: MCP toolset via `mcp-server-kubernetes` (npx) + custom `FunctionTool`s
- `query_all_clusters`: Runs kubectl across all clusters, supports `custom_columns` for precise field extraction
- `search_all_clusters`: Find any object by name across all clusters
- `set_context`: Switch kubectl context for single-cluster operations
- Cluster name mapping (generic names like US-EAST-1 → actual kubeconfig contexts)

### Synthetic Monitoring Agent

- **Tools**: `get_open_issues`, `search_historical_issues`, `filter_cached_issues`, `filter_cached_advanced`
- Fetches live issues from HTTP endpoints and historical logs via SSH
- Two-phase: fetch summary → filter cached details

## Two-Phase Cache/Filter Pattern

Every data-heavy tool follows the same pattern:

1. **Execute** the query (PromQL, kubectl, HTTP fetch, SSH grep)
2. **Cache** the full result set in a per-session Python dict
3. **Return** only a schema: column names, row counts per source, one sample row
4. The LLM then calls **filter tools** to drill into the cached data

This keeps LLM context small regardless of result set size. A query returning 10,000 Prometheus targets still fits in a single LLM turn.

## Data Flow

```
User → FastAPI server → ADK Runner → SequentialAgent
                                         │
                                    ┌─────┴─────┐
                                    │   Router   │ ← sets state flags
                                    └─────┬─────┘
                                          │
                                    ┌─────┴─────┐
                                    │  Parallel  │
                                    │  Executor  │
                                    └─┬───┬───┬─┘
                                      │   │   │
                              ┌───────┘   │   └───────┐
                              ▼           ▼           ▼
                         Prometheus   Grafana      K8s
                          (PromQL)   (MCP/Loki)  (MCP/kubectl)
                              │           │           │
                              └─────┬─────┘───────────┘
                                    │
                              ┌─────┴─────┐
                              │Synthesizer│ ← reads all results from state
                              └─────┬─────┘
                                    │
                                    ▼
                              Final Answer → SSE stream / JSON
```

## LLM Configuration

The system uses **LiteLLM** as a proxy to any OpenAI-compatible backend. The default setup targets a local **Ollama** instance:

- `ADK_MODEL`: Model identifier (e.g., `openai/qwen3.5:9b`)
- `LITELLM_API_BASE`: API endpoint (e.g., `http://localhost:11434/v1`)

Any model supported by LiteLLM works — OpenAI, Anthropic, local models via Ollama/vLLM, etc.
