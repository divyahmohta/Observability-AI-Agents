# prompt_loader.py
import os
import yaml

PROMPTS_DIR = os.environ.get("PROMPTS_DIR", os.path.join(os.path.dirname(__file__), "prompts"))

_cache: dict[str, dict[str, str]] = {}

def load_prompt(agent_name: str, key: str = "instruction") -> str:
    """
    Load a keyed prompt from a YAML file.

    Args:
        agent_name: Name matching the YAML filename (e.g. "orchestrator")
        key: Prompt key within the YAML file (default: "instruction")

    Returns:
        The prompt string.
    """
    if agent_name not in _cache:
        path = os.path.join(PROMPTS_DIR, f"{agent_name}.yaml")
        with open(path, "r") as f:
            _cache[agent_name] = yaml.safe_load(f)
    prompt = _cache[agent_name].get(key)
    if prompt is None:
        raise KeyError(f"Prompt key '{key}' not found in {agent_name}.yaml")
    return prompt.strip()
