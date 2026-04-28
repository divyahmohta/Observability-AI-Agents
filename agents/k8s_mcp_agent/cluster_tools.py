"""
Cluster identification and context management tools for K8s MCP Agent.
"""

import os
import yaml
import re
import subprocess
import json
from typing import Dict, List, Optional


class ClusterIdentifier:
    """
    Identifies Kubernetes cluster from ticket/issue description and manages context switching.
    """
    
    # Cluster name patterns and aliases
    CLUSTER_PATTERNS = {
        'US-EAST-1': ['us-east-1', 'us east 1', 'production us-east cluster 1', 'prod east 1'],
        'US-EAST-2': ['us-east-2', 'us east 2', 'production us-east cluster 2', 'prod east 2'],
        'EU-WEST-1': ['eu-west-1', 'eu west 1', 'production eu-west cluster 1', 'prod west 1'],
        'EU-WEST-2': ['eu-west-2', 'eu west 2', 'production eu-west cluster 2', 'prod west 2'],
        'EU-WEST-3': ['eu-west-3', 'eu west 3', 'production eu-west cluster 3', 'prod west 3'],
        'EU-WEST-4': ['eu-west-4', 'eu west 4', 'production eu-west cluster 4', 'prod west 4'],
        'STAGING-1': ['staging-1', 'staging 1', 'stage 1', 'stg1'],
        'STAGING-2': ['staging-2', 'staging 2', 'stage 2', 'stg2'],
        'STAGING-3': ['staging-3', 'staging 3', 'stage 3', 'stg3'],
        'DEV-1': ['dev-1', 'dev 1', 'development 1'],
        'DEV-2': ['dev-2', 'dev 2', 'development 2'],
    }
    
    # Namespace patterns that might indicate cluster
    NAMESPACE_PATTERNS = {
        'US-EAST-1': ['us-east-1-', 'use1-'],
        'US-EAST-2': ['us-east-2-', 'use2-'],
        'EU-WEST-1': ['eu-west-1-', 'euw1-'],
        'EU-WEST-2': ['eu-west-2-', 'euw2-'],
    }
    
    def __init__(self, kubeconfig_path: str):
        """
        Initialize cluster identifier with kubeconfig.
        
        Args:
            kubeconfig_path: Path to consolidated kubeconfig file
        """
        self.kubeconfig_path = kubeconfig_path
        self.available_clusters = self._load_available_clusters()
    
    def _load_available_clusters(self) -> List[str]:
        """Load list of available clusters from kubeconfig."""
        try:
            with open(self.kubeconfig_path, 'r') as f:
                config = yaml.safe_load(f)
            
            # Extract cluster names from contexts
            clusters = []
            for context in config.get('contexts', []):
                context_name = context.get('name', '')
                # Extract cluster name from context (format: obs-agent@CLUSTERNAME)
                if '@' in context_name:
                    cluster = context_name.split('@')[1]
                    clusters.append(cluster)
            
            return clusters
        except Exception as e:
            print(f"Warning: Could not load clusters from kubeconfig: {e}")
            return []
    
    def identify_cluster(self, text: str) -> Optional[str]:
        """
        Identify Kubernetes cluster from text description.
        
        Args:
            text: Ticket description or user query
            
        Returns:
            Cluster name (e.g., 'BC1') or None if not identified
        """
        text_lower = text.lower()
        
        # Check for explicit kubectl context mentions
        kubectl_context_match = re.search(r'--context[=\s]+(\S+)', text_lower)
        if kubectl_context_match:
            context = kubectl_context_match.group(1)
            # Extract cluster from context name
            if '@' in context:
                cluster = context.split('@')[1].upper()
                if cluster in self.available_clusters:
                    return cluster
        
        # Check for KUBECONFIG mentions
        kubeconfig_match = re.search(r'kubeconfig[=:\s]+.*?([A-Z0-9-]+)\.yaml', text, re.IGNORECASE)
        if kubeconfig_match:
            cluster = kubeconfig_match.group(1).upper()
            if cluster in self.available_clusters:
                return cluster
        
        # Check cluster name patterns
        for cluster, patterns in self.CLUSTER_PATTERNS.items():
            for pattern in patterns:
                if pattern in text_lower:
                    if cluster in self.available_clusters:
                        return cluster
        
        # Check namespace patterns
        for cluster, patterns in self.NAMESPACE_PATTERNS.items():
            for pattern in patterns:
                if f'namespace {pattern}' in text_lower or f'ns {pattern}' in text_lower:
                    if cluster in self.available_clusters:
                        return cluster
        
        # Check for pod/deployment names that might include cluster
        pod_match = re.search(r'pod[:\s]+(\S+)', text_lower)
        if pod_match:
            pod_name = pod_match.group(1)
            for cluster, patterns in self.NAMESPACE_PATTERNS.items():
                if any(pattern in pod_name for pattern in patterns):
                    if cluster in self.available_clusters:
                        return cluster
        
        return None
    
    def get_context_name(self, cluster: str) -> str:
        """
        Get kubectl context name for a cluster.
        
        Args:
            cluster: Cluster name (e.g., 'BC1')
            
        Returns:
            Context name (e.g., 'aicare@BC1')
        """
        return f"obs-agent@{cluster}"
    
    def list_clusters(self) -> List[Dict[str, str]]:
        """
        List all available clusters.
        
        Returns:
            List of cluster info dictionaries
        """
        clusters_info = []
        for cluster in self.available_clusters:
            clusters_info.append({
                'name': cluster,
                'context': self.get_context_name(cluster),
                'aliases': self.CLUSTER_PATTERNS.get(cluster, [])
            })
        return clusters_info


def identify_cluster_from_prompt(prompt_text: str, kubeconfig_path: str) -> dict:
    """
    Function tool to identify cluster from user prompt or description.
    
    Args:
        prompt_text: The user prompt, question, or issue description
        kubeconfig_path: Path to consolidated kubeconfig
        
    Returns:
        Dictionary with cluster identification results including full context name
    """
    identifier = ClusterIdentifier(kubeconfig_path)
    cluster = identifier.identify_cluster(prompt_text)
    
    if cluster:
        context_name = identifier.get_context_name(cluster)
        return {
            "status": "success",
            "cluster": cluster,
            "context": context_name,
            "confidence": "high",
            "message": f"Identified cluster: {cluster}. Use context name '{context_name}' when calling k8s tools."
        }
    else:
        available = identifier.list_clusters()
        return {
            "status": "unknown",
            "cluster": None,
            "context": None,
            "confidence": "none",
            "message": "Could not identify cluster from description",
            "available_clusters": [c['name'] for c in available],
            "suggestion": "Please specify cluster name explicitly (e.g., US-EAST-1, EU-WEST-2)"
        }


def list_available_clusters(kubeconfig_path: str) -> dict:
    """
    Function tool to list all available clusters.
    
    Args:
        kubeconfig_path: Path to consolidated kubeconfig
        
    Returns:
        Dictionary with list of available clusters
    """
    identifier = ClusterIdentifier(kubeconfig_path)
    clusters = identifier.list_clusters()
    
    return {
        "status": "success",
        "cluster_count": len(clusters),
        "clusters": clusters
    }


def set_cluster_context(cluster_name: str, kubeconfig_path: str) -> dict:
    """
    Function tool to set/validate cluster context.
    
    Args:
        cluster_name: Name of the cluster (e.g., 'BC1' or 'QC1')
        kubeconfig_path: Path to consolidated kubeconfig
        
    Returns:
        Dictionary with context setting results including full context name
    """
    identifier = ClusterIdentifier(kubeconfig_path)
    
    if cluster_name.upper() in identifier.available_clusters:
        context = identifier.get_context_name(cluster_name.upper())
        return {
            "status": "success",
            "cluster": cluster_name.upper(),
            "context": context,
            "message": f"Use context name '{context}' when calling k8s tools.",
            "kubeconfig": kubeconfig_path
        }
    else:
        return {
            "status": "error",
            "cluster": cluster_name,
            "message": f"Cluster '{cluster_name}' not found in kubeconfig",
            "available_clusters": identifier.available_clusters
        }


def extract_k8s_object_name(prompt_text: str) -> Optional[str]:
    """
    Extract Kubernetes object name from prompt text.
    
    Args:
        prompt_text: User prompt or query
        
    Returns:
        Extracted object name or None
    """
    # Common patterns for K8s object references
    patterns = [
        r'pod[:\s]+([a-z0-9](?:[a-z0-9-]*[a-z0-9])?)',
        r'deployment[:\s]+([a-z0-9](?:[a-z0-9-]*[a-z0-9])?)',
        r'service[:\s]+([a-z0-9](?:[a-z0-9-]*[a-z0-9])?)',
        r'statefulset[:\s]+([a-z0-9](?:[a-z0-9-]*[a-z0-9])?)',
        r'daemonset[:\s]+([a-z0-9](?:[a-z0-9-]*[a-z0-9])?)',
        r'job[:\s]+([a-z0-9](?:[a-z0-9-]*[a-z0-9])?)',
        r'cronjob[:\s]+([a-z0-9](?:[a-z0-9-]*[a-z0-9])?)',
        # Look for quoted names
        r'["\']([a-z0-9](?:[a-z0-9-]*[a-z0-9])?)["\']',
        # Look for hyphenated names (common in K8s)
        r'\b([a-z0-9]+-[a-z0-9-]+)\b',
    ]
    
    for pattern in patterns:
        match = re.search(pattern, prompt_text.lower())
        if match:
            return match.group(1)
    
    return None


def search_object_across_clusters(
    object_name: str,
    kubeconfig_path: str,
    resource_types: List[str] = None
) -> dict:
    """
    Search for a Kubernetes object across all clusters.
    
    This function is used as a fallback when cluster cannot be identified from prompt.
    It iterates through all available clusters looking for the specified object.
    
    Args:
        object_name: Name of the K8s object to search for
        kubeconfig_path: Path to consolidated kubeconfig
        resource_types: List of resource types to search (default: common types)
        
    Returns:
        Dictionary with search results including which cluster(s) contain the object
    """
    if resource_types is None:
        # Common resource types to search
        resource_types = [
            'pods', 'deployments', 'statefulsets', 'daemonsets',
            'services', 'jobs', 'cronjobs', 'replicasets'
        ]
    
    identifier = ClusterIdentifier(kubeconfig_path)
    found_in = []
    search_errors = []
    
    import subprocess
    import json
    
    for cluster in identifier.available_clusters:
        context = identifier.get_context_name(cluster)
        
        for resource_type in resource_types:
            try:
                # Search across all namespaces
                cmd = [
                    'kubectl', 'get', resource_type,
                    '-A',  # All namespaces
                    '--kubeconfig', kubeconfig_path,
                    '--context', context,
                    '-o', 'json',
                    '--field-selector', f'metadata.name={object_name}'
                ]
                
                result = subprocess.run(
                    cmd,
                    capture_output=True,
                    text=True,
                    timeout=10
                )
                
                if result.returncode == 0:
                    data = json.loads(result.stdout)
                    items = data.get('items', [])
                    
                    for item in items:
                        found_in.append({
                            'cluster': cluster,
                            'context': context,
                            'resource_type': resource_type,
                            'name': item['metadata']['name'],
                            'namespace': item['metadata'].get('namespace', 'default'),
                            'status': item.get('status', {}),
                            'object': item
                        })
                
            except subprocess.TimeoutExpired:
                search_errors.append(f"{cluster}: Timeout searching {resource_type}")
            except Exception as e:
                search_errors.append(f"{cluster}: Error searching {resource_type} - {str(e)}")
    
    if found_in:
        # Found the object in one or more clusters
        clusters_found = list(set([f['cluster'] for f in found_in]))
        
        return {
            "status": "found",
            "object_name": object_name,
            "found_in_clusters": clusters_found,
            "total_matches": len(found_in),
            "matches": found_in,
            "message": f"Found '{object_name}' in {len(clusters_found)} cluster(s): {', '.join(clusters_found)}",
            "recommended_cluster": clusters_found[0] if len(clusters_found) == 1 else None,
            "recommendation": (
                f"Use cluster {clusters_found[0]}" if len(clusters_found) == 1
                else f"Object exists in multiple clusters. Please specify which one."
            )
        }
    else:
        return {
            "status": "not_found",
            "object_name": object_name,
            "searched_clusters": identifier.available_clusters,
            "total_searched": len(identifier.available_clusters),
            "message": f"Object '{object_name}' not found in any cluster",
            "errors": search_errors if search_errors else None,
            "suggestion": "Verify the object name is correct or check if it exists in a different namespace"
        }


def get_resource_all_clusters(
    resource_type: str,
    kubeconfig_path: str,
    namespace: str = "",
    label_selector: str = "",
    output_format: str = "",
    custom_columns: str = "",
    clusters: str = "",
) -> dict:
    """
    Get a Kubernetes resource across clusters in one call.

    Iterates through every cluster (or specific clusters) in the kubeconfig,
    runs kubectl get, and returns combined results.

    Args:
        resource_type: K8s resource type (e.g. 'nodes', 'pods', 'deployments')
        kubeconfig_path: Path to consolidated kubeconfig
        namespace: Optional namespace (omit or '' for cluster-scoped or all namespaces)
        label_selector: Optional label selector (e.g. 'app=nginx')
        output_format: Optional kubectl output flag (e.g. '-o wide', '-o name').
                       Leave empty for default table output. Ignored if custom_columns is set.
        custom_columns: Optional custom-columns spec for precise field extraction.
                        Example: 'NAME:.metadata.name,CPU:.status.capacity.cpu,MEMORY:.status.capacity.memory'
                        When set, output_format is ignored.
        clusters: Optional comma-separated list of cluster names to query (e.g. 'QC1,QC2').
                  Leave empty to query ALL clusters.

    Returns:
        Dictionary with per-cluster results and a combined summary.
    """
    identifier = ClusterIdentifier(kubeconfig_path)
    per_cluster = {}
    errors = {}

    # Determine target clusters
    if clusters:
        target_clusters = [c.strip().upper() for c in clusters.split(',') if c.strip()]
        # Validate against available clusters
        valid_clusters = [c for c in target_clusters if c in identifier.available_clusters]
        invalid = [c for c in target_clusters if c not in identifier.available_clusters]
        if invalid:
            errors['_invalid_clusters'] = f"Unknown clusters: {', '.join(invalid)}. Available: {', '.join(identifier.available_clusters)}"
        if not valid_clusters:
            return {
                "status": "error",
                "resource_type": resource_type,
                "clusters_queried": 0,
                "results": {},
                "errors": errors,
            }
    else:
        valid_clusters = identifier.available_clusters

    for cluster in valid_clusters:
        context = identifier.get_context_name(cluster)
        cmd = [
            "kubectl", "get", resource_type,
            "--kubeconfig", kubeconfig_path,
            "--context", context,
        ]
        if namespace:
            cmd += ["-n", namespace]
        else:
            # For namespaced resources, search all namespaces
            if resource_type not in ("nodes", "namespaces", "persistentvolumes",
                                     "clusterroles", "clusterrolebindings",
                                     "storageclasses", "ingressclasses"):
                cmd.append("-A")
        if label_selector:
            cmd += ["-l", label_selector]
        if custom_columns:
            cmd += ["-o", f"custom-columns={custom_columns}"]
        elif output_format:
            cmd += output_format.split()

        try:
            result = subprocess.run(
                cmd, capture_output=True, text=True, timeout=15,
            )
            if result.returncode == 0:
                per_cluster[cluster] = result.stdout.strip()
            else:
                errors[cluster] = result.stderr.strip()
        except subprocess.TimeoutExpired:
            errors[cluster] = "kubectl timed out"
        except Exception as e:
            errors[cluster] = str(e)

    return {
        "status": "success",
        "resource_type": resource_type,
        "clusters_queried": len(valid_clusters),
        "results": per_cluster,
        "errors": errors if errors else None,
    }


def parse_kubectl_table(raw_output: str) -> dict:
    """Parse kubectl table output into structured data with column names and row dicts.

    Args:
        raw_output: Raw kubectl get table output.

    Returns:
        {"columns": ["NAME", "STATUS", ...], "rows": [{"NAME": "x", "STATUS": "y"}, ...]}
        For non-table output (e.g. -o name): {"columns": [], "rows": [{"raw": "line"}, ...]}
        On parse error: {"columns": [], "rows": [{"raw": line}, ...]} with raw lines.
    """
    try:
        import re
        lines = raw_output.strip().splitlines()
        if not lines:
            return {"columns": [], "rows": []}

        header_line = lines[0]
        data_lines = lines[1:]

        # Check if header looks like kubectl table (first word is ALL CAPS alpha)
        first_word = header_line.split()[0] if header_line.split() else ""
        if not first_word or not first_word[0].isalpha() or first_word != first_word.upper():
            return {"columns": [], "rows": [{"raw": l} for l in lines if l.strip()]}

        # Find column positions: kubectl uses 2+ spaces between columns,
        # but multi-word headers (e.g. "NOMINATED NODE") use 1 space
        matches = list(re.finditer(r'\S+', header_line))
        if not matches:
            return {"columns": [], "rows": []}

        col_info = []  # [(start_pos, column_name), ...]
        current_start = matches[0].start()
        current_name = matches[0].group()

        for i in range(1, len(matches)):
            gap = matches[i].start() - matches[i - 1].end()
            if gap <= 1:
                # Same column (multi-word header like "NOMINATED NODE")
                current_name += " " + matches[i].group()
            else:
                col_info.append((current_start, current_name))
                current_start = matches[i].start()
                current_name = matches[i].group()
        col_info.append((current_start, current_name))

        columns = [name for _, name in col_info]
        starts = [pos for pos, _ in col_info]

        # Parse data rows using column positions
        rows = []
        for line in data_lines:
            if not line.strip():
                continue
            row = {}
            for idx, (start, col_name) in enumerate(col_info):
                end = starts[idx + 1] if idx + 1 < len(starts) else len(line)
                value = line[start:end].strip() if start < len(line) else ""
                row[col_name] = value
            rows.append(row)

        return {"columns": columns, "rows": rows}
    except Exception:
        # Parsing failed — return raw lines so downstream still has data
        raw_lines = raw_output.strip().splitlines() if isinstance(raw_output, str) else []
        return {"columns": [], "rows": [{"raw": l} for l in raw_lines if l.strip()]}


# --- Result summary formatting ---

_MAX_SUMMARY_CHARS = 7500  # Summary char budget — filter self-manages row data within this


def _build_result_summary(
    matched_by_cluster: dict,
    all_columns: list,
    match_criteria: str,
    total_matched: int,
    total_rows: int,
    match_field: str = "",
) -> str:
    """Build a result summary: compact header + distributions + max rows that fit.

    Structure:
    1. Compact header: columns, match criteria, total counts, per-cluster counts
    2. Distribution for the queried column (match_field) — always shown in full
    3. Distributions for other low-cardinality columns (unique values <= 100)
    4. Full row data — as many rows as fit within _MAX_SUMMARY_CHARS

    The compact header and distributions are always complete, so even if
    the row data gets truncated the LLM has accurate aggregate info.
    """
    _MAX_DIST_UNIQUE = 100  # Only show distributions for columns with <= this many unique values

    # --- Part 1: Compact header ---
    header_lines = []
    if all_columns:
        header_lines.append("Columns: " + " | ".join(all_columns))
    header_lines.append(f"Match: {match_criteria}")
    header_lines.append(f"Total: {total_matched} matched of {total_rows} rows")
    header_lines.append("")
    for cluster, info in matched_by_cluster.items():
        header_lines.append(f"{cluster}: {len(info['matched'])} matching (of {info['cluster_total']})")

    # --- Part 2: Distributions ---
    all_matched = []
    for info in matched_by_cluster.values():
        all_matched.extend(info["matched"])

    dist_lines = []
    if all_columns and all_matched:
        # Compute distributions for all columns (combined across clusters)
        col_distributions = {}
        for col in all_columns:
            counts = {}
            for row in all_matched:
                val = str(row.get(col, "")).strip()
                if val:
                    counts[val] = counts.get(val, 0) + 1
            if counts:
                col_distributions[col] = counts

        # Compute per-cluster distributions
        per_cluster_col_distributions = {}
        for cluster, info in matched_by_cluster.items():
            per_cluster_col_distributions[cluster] = {}
            for col in all_columns:
                counts = {}
                for row in info["matched"]:
                    val = str(row.get(col, "")).strip()
                    if val:
                        counts[val] = counts.get(val, 0) + 1
                if counts:
                    per_cluster_col_distributions[cluster][col] = counts

        # Determine which columns to show:
        # 1. Always show match_field (the queried column)
        # 2. Show other columns only if low cardinality
        show_columns = []
        if match_field and match_field in col_distributions:
            show_columns.append(match_field)
        for col in all_columns:
            if col == match_field:
                continue
            if col in col_distributions and len(col_distributions[col]) <= _MAX_DIST_UNIQUE:
                show_columns.append(col)

        if show_columns:
            def _format_dist(counts, limit):
                unique_count = len(counts)
                sorted_vals = sorted(counts.items(), key=lambda x: -x[1])
                if unique_count <= limit:
                    return ", ".join(f"{v}({c})" for v, c in sorted_vals)
                else:
                    text = ", ".join(f"{v}({c})" for v, c in sorted_vals[:limit])
                    return text + f", ... ({unique_count - limit} more unique)"

            dist_lines.append("")
            dist_lines.append("Value distributions (all clusters combined):")
            for col in show_columns:
                dist_lines.append(f"  {col}: {_format_dist(col_distributions[col], _MAX_DIST_UNIQUE)}")

            # Per-cluster breakdown
            dist_lines.append("")
            dist_lines.append("Per-cluster distributions:")
            for cluster in matched_by_cluster:
                dist_lines.append(f"  {cluster}:")
                for col in show_columns:
                    counts = per_cluster_col_distributions.get(cluster, {}).get(col)
                    if counts:
                        dist_lines.append(f"    {col}: {_format_dist(counts, _MAX_DIST_UNIQUE)}")

    top_section = "\n".join(header_lines + dist_lines)

    # --- Part 3: Full row data — fill remaining budget ---
    remaining = _MAX_SUMMARY_CHARS - len(top_section) - 50  # 50 chars margin
    row_lines = []
    row_lines.append("")
    row_lines.append("--- Matched rows ---")
    rows_included = 0
    current_len = 0

    for cluster, info in matched_by_cluster.items():
        matched = info["matched"]
        cols = info["columns"]
        if not matched:
            continue
        cluster_header = f"{cluster}:"
        if current_len + len(cluster_header) + 1 > remaining:
            break
        row_lines.append(cluster_header)
        current_len += len(cluster_header) + 1

        for row in matched:
            if "raw" in row and len(row) == 1:
                line = f"  {row['raw']}"
            else:
                vals = [row.get(c, "") for c in cols] if cols else [str(v) for v in row.values()]
                line = f"  {' | '.join(vals)}"
            if current_len + len(line) + 1 > remaining:
                omitted = total_matched - rows_included
                if omitted > 0:
                    row_lines.append(f"  ... ({omitted} more rows omitted)")
                return top_section + "\n" + "\n".join(row_lines)
            row_lines.append(line)
            current_len += len(line) + 1
            rows_included += 1

    return top_section + "\n" + "\n".join(row_lines)


def filter_parsed_data(
    cached_data: dict,
    match_field: str = "STATUS",
    match_value: str = "",
    operator: str = "contains",
) -> dict:
    """Filter cached parsed kubectl data by field criteria.

    Args:
        cached_data: Full cached query data with structure:
            {"columns": [...], "clusters": {cluster: {"columns": [...], "rows": [...]}, ...}}
        match_field: Column name to filter on (e.g., "STATUS", "NAME", "NAMESPACE")
        match_value: Value to match (e.g., "NotReady", "Running")
        operator: One of "contains", "equals", "not_equals", "not_contains"

    Returns:
        Per-cluster filtered results with counts and formatted summary.
        When results are large, includes compact distributions and sample rows.
    """
    # Sanitize operator — LLM might send unexpected values
    valid_operators = {"contains", "equals", "not_equals", "not_contains"}
    if operator not in valid_operators:
        operator = "contains"

    match_field = str(match_field).strip() if match_field else "STATUS"
    match_value = str(match_value) if match_value is not None else ""

    clusters_data = cached_data.get("clusters", {})
    all_columns = cached_data.get("columns", [])

    # If match_field doesn't exist in columns, try case-insensitive lookup
    if all_columns and match_field not in all_columns:
        for col in all_columns:
            if col.upper() == match_field.upper():
                match_field = col
                break

    total_matched = 0
    total_rows = 0
    matched_by_cluster = {}

    for cluster, cdata in clusters_data.items():
        rows = cdata.get("rows", [])
        columns = cdata.get("columns", []) or all_columns
        total_rows += len(rows)

        matched = []
        for row in rows:
            # For rows that only have 'raw' key (unparsed lines), match against full text
            if "raw" in row and match_field not in row:
                field_val = row["raw"]
            else:
                field_val = row.get(match_field, "")
            if _match_value(field_val, match_value, operator):
                matched.append(row)

        total_matched += len(matched)
        matched_by_cluster[cluster] = {
            "matched": matched,
            "cluster_total": len(rows),
            "columns": columns,
        }

    match_criteria = f"{match_field} {operator} '{match_value}'"

    summary = _build_result_summary(
        matched_by_cluster, all_columns, match_criteria, total_matched, total_rows,
        match_field=match_field,
    )

    return {
        "status": "success",
        "match_criteria": match_criteria,
        "total_matched": total_matched,
        "total_rows": total_rows,
        "summary": summary,
    }


def _match_value(field_val: str, match_value: str, operator: str) -> bool:
    """Check if field_val matches match_value according to operator."""
    fv = field_val.lower()
    mv = match_value.lower()
    if operator == "equals":
        return fv == mv
    elif operator == "not_equals":
        return fv != mv
    elif operator == "contains":
        return mv in fv
    elif operator == "not_contains":
        return mv not in fv
    return False


# --- Advanced filtering: arithmetic, age/date, and version comparisons ---


def _parse_k8s_age_to_seconds(age_str: str) -> float:
    """Parse kubectl AGE string or ISO datetime to age-in-seconds.

    Handles three formats:
    1. Kubectl relative age: '30d', '5h30m', '10s', '365d'
    2. ISO 8601 datetime:    '2026-01-15T10:30:00Z', '2025-12-01 08:00:00'
    3. Date-only:            '2026-01-15'

    For datetime values, age is computed as (now - datetime) in seconds.
    Returns -1 if the string is not a valid age or datetime.
    """
    from datetime import datetime, timezone
    age_str = age_str.strip()
    if not age_str:
        return -1

    # 1. Try kubectl relative age format (e.g., 30d, 5h30m, 10s)
    parts = re.findall(r'(\d+)([ydhms])', age_str)
    if parts:
        reconstructed = ''.join(f'{v}{u}' for v, u in parts)
        if reconstructed == age_str:
            multipliers = {'y': 365 * 24 * 3600, 'd': 24 * 3600, 'h': 3600, 'm': 60, 's': 1}
            total = 0.0
            for value, unit in parts:
                total += int(value) * multipliers.get(unit, 0)
            return total

    # 2. Try ISO 8601 and common datetime formats
    now = datetime.now(timezone.utc)
    dt_formats = [
        '%Y-%m-%dT%H:%M:%SZ',       # 2026-01-15T10:30:00Z
        '%Y-%m-%dT%H:%M:%S%z',      # 2026-01-15T10:30:00+00:00
        '%Y-%m-%dT%H:%M:%S',        # 2026-01-15T10:30:00 (assume UTC)
        '%Y-%m-%d %H:%M:%S',        # 2026-01-15 10:30:00
        '%Y-%m-%d',                  # 2026-01-15
    ]
    for fmt in dt_formats:
        try:
            parsed_dt = datetime.strptime(age_str, fmt)
            # If no timezone, assume UTC
            if parsed_dt.tzinfo is None:
                parsed_dt = parsed_dt.replace(tzinfo=timezone.utc)
            diff = (now - parsed_dt).total_seconds()
            return abs(diff)  # abs to handle future dates gracefully
        except ValueError:
            continue

    return -1


def _parse_version_tuple(ver_str: str) -> tuple:
    """Parse a version string into a comparable numeric tuple.

    Examples: '5.15.15' -> (5, 15, 15), '1.28.2' -> (1, 28, 2),
              '5.15.0-91-generic' -> (5, 15, 0, 91)
    Returns empty tuple if not a version-like string.
    """
    ver_str = ver_str.strip()
    if '.' not in ver_str:
        return ()
    parts = re.findall(r'\d+', ver_str)
    return tuple(int(p) for p in parts) if parts else ()


def _parse_k8s_quantity(qty_str: str) -> float:
    """Parse Kubernetes quantity string to a numeric value.

    Examples: '8' -> 8.0, '500m' -> 0.5, '32Gi' -> 34359738368.0, '4Ki' -> 4096.0
    Returns float('nan') if unparseable.
    """
    qty_str = qty_str.strip()
    try:
        return float(qty_str)
    except ValueError:
        pass
    # K8s quantity suffixes (longest first to avoid partial matches)
    suffixes = [
        ('Ki', 1024), ('Mi', 1024 ** 2), ('Gi', 1024 ** 3), ('Ti', 1024 ** 4), ('Pi', 1024 ** 5),
        ('k', 1000), ('M', 1000 ** 2), ('G', 1000 ** 3), ('T', 1000 ** 4),
        ('m', 0.001),  # milli (e.g., 500m CPU = 0.5 cores)
    ]
    for suffix, multiplier in suffixes:
        if qty_str.endswith(suffix):
            num_part = qty_str[:-len(suffix)]
            try:
                return float(num_part) * multiplier
            except ValueError:
                continue
    return float('nan')


def _numeric_compare(a, b, op: str) -> bool:
    """Compare two values using the given operator string."""
    if op == '>':
        return a > b
    if op == '>=':
        return a >= b
    if op == '<':
        return a < b
    if op == '<=':
        return a <= b
    if op == '==':
        return a == b
    if op == '!=':
        return a != b
    return False


def _advanced_compare(field_val: str, match_value: str, operator: str, value_type: str) -> bool:
    """Compare field_val against match_value using arithmetic/version/age logic.

    Args:
        field_val: Value from the kubectl row.
        match_value: Threshold value from the user/LLM.
        operator: One of '>', '>=', '<', '<=', '==', '!='.
        value_type: 'age', 'version', 'number', or 'auto'.

    Returns:
        True if the comparison holds.
    """
    field_val = str(field_val).strip()
    match_value = str(match_value).strip()

    if value_type == "age":
        fa = _parse_k8s_age_to_seconds(field_val)
        ma = _parse_k8s_age_to_seconds(match_value)
        if fa >= 0 and ma >= 0:
            return _numeric_compare(fa, ma, operator)
        return False

    if value_type == "version":
        fv = _parse_version_tuple(field_val)
        mv = _parse_version_tuple(match_value)
        if fv and mv:
            return _numeric_compare(fv, mv, operator)
        return False

    if value_type == "number":
        fq = _parse_k8s_quantity(field_val)
        mq = _parse_k8s_quantity(match_value)
        if fq == fq and mq == mq:  # NaN check
            return _numeric_compare(fq, mq, operator)
        return False

    # auto-detect: try age -> version -> number
    fa = _parse_k8s_age_to_seconds(field_val)
    ma = _parse_k8s_age_to_seconds(match_value)
    if fa >= 0 and ma >= 0:
        return _numeric_compare(fa, ma, operator)

    if '.' in match_value:
        fv = _parse_version_tuple(field_val)
        mv = _parse_version_tuple(match_value)
        if fv and mv:
            return _numeric_compare(fv, mv, operator)

    fq = _parse_k8s_quantity(field_val)
    mq = _parse_k8s_quantity(match_value)
    if fq == fq and mq == mq:
        return _numeric_compare(fq, mq, operator)

    return False


def filter_parsed_data_advanced(
    cached_data: dict,
    match_field: str,
    match_value: str,
    operator: str = ">",
    value_type: str = "auto",
) -> dict:
    """Filter cached kubectl data using arithmetic, age, or version comparisons.

    Args:
        cached_data: Full cached query data (same format as filter_parsed_data).
        match_field: Column name to compare (e.g., 'AGE', 'KERNEL', 'CPU', 'MEMORY').
        match_value: Threshold value (e.g., '30d', '5.15.15', '8', '32Gi').
        operator: One of '>', '>=', '<', '<=', '==', '!='.
        value_type: 'auto', 'age', 'version', or 'number'.

    Returns:
        Per-cluster filtered results with counts and formatted summary.
    """
    valid_operators = {'>', '>=', '<', '<=', '==', '!='}
    if operator not in valid_operators:
        operator = '>'

    valid_types = {'auto', 'age', 'version', 'number'}
    if value_type not in valid_types:
        value_type = 'auto'

    match_field = str(match_field).strip() if match_field else ""
    match_value = str(match_value).strip() if match_value else ""

    clusters_data = cached_data.get("clusters", {})
    all_columns = cached_data.get("columns", [])

    # Case-insensitive column lookup
    if all_columns and match_field not in all_columns:
        for col in all_columns:
            if col.upper() == match_field.upper():
                match_field = col
                break

    total_matched = 0
    total_rows = 0
    matched_by_cluster = {}

    for cluster, cdata in clusters_data.items():
        rows = cdata.get("rows", [])
        columns = cdata.get("columns", []) or all_columns
        total_rows += len(rows)

        matched = []
        for row in rows:
            if "raw" in row and match_field not in row:
                field_val = row["raw"]
            else:
                field_val = row.get(match_field, "")
            try:
                if _advanced_compare(field_val, match_value, operator, value_type):
                    matched.append(row)
            except Exception:
                continue  # Skip rows that can't be compared

        total_matched += len(matched)
        matched_by_cluster[cluster] = {
            "matched": matched,
            "cluster_total": len(rows),
            "columns": columns,
        }

    match_criteria = f"{match_field} {operator} '{match_value}' (type={value_type})"

    summary = _build_result_summary(
        matched_by_cluster, all_columns, match_criteria, total_matched, total_rows,
        match_field=match_field,
    )

    return {
        "status": "success",
        "match_criteria": match_criteria,
        "total_matched": total_matched,
        "total_rows": total_rows,
        "summary": summary,
    }
