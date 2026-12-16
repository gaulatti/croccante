"""Closed-set counters for the MCP endpoint and the OAuth sign-in proxy.

Every label value comes from a fixed tuple. Anything else is folded into the
tuple's fallback value, so no peer address, tool argument, token, client
identifier or error text can become a label. Counts only; no timestamps.
"""

from __future__ import annotations

import threading

REQUEST_OUTCOMES = ("success", "unauthorized", "denied", "rate_limited", "unavailable", "invalid")
TOOLS = ("list_destinations", "get_as_aired", "get_health", "other")
TOOL_OUTCOMES = ("success", "error")
OAUTH_STEPS = ("discovery", "register", "authorize", "callback", "token")
OAUTH_OUTCOMES = ("success", "rejected", "unavailable")

_lock = threading.Lock()
_requests = {outcome: 0 for outcome in REQUEST_OUTCOMES}
_tools = {(tool, outcome): 0 for tool in TOOLS for outcome in TOOL_OUTCOMES}
_oauth = {(step, outcome): 0 for step in OAUTH_STEPS for outcome in OAUTH_OUTCOMES}


def record_request(outcome: str) -> None:
    with _lock:
        _requests[outcome if outcome in REQUEST_OUTCOMES else "invalid"] += 1


def record_tool(tool: str, outcome: str) -> None:
    with _lock:
        _tools[(tool if tool in TOOLS else "other", outcome if outcome in TOOL_OUTCOMES else "error")] += 1


def record_oauth(step: str, outcome: str) -> None:
    with _lock:
        key = (step if step in OAUTH_STEPS else "discovery", outcome if outcome in OAUTH_OUTCOMES else "rejected")
        _oauth[key] += 1


def snapshot() -> dict[str, int]:
    with _lock:
        values = {f"requests:{name}": count for name, count in _requests.items()}
        values.update({f"tools:{tool}:{outcome}": count for (tool, outcome), count in _tools.items()})
        values.update({f"oauth:{step}:{outcome}": count for (step, outcome), count in _oauth.items()})
        return values


def render() -> str:
    lines = [
        "# HELP croccante_mcp_requests_total MCP endpoint requests by outcome.",
        "# TYPE croccante_mcp_requests_total counter",
    ]
    with _lock:
        for outcome in REQUEST_OUTCOMES:
            lines.append(f'croccante_mcp_requests_total{{outcome="{outcome}"}} {_requests[outcome]}')
        lines += [
            "# HELP croccante_mcp_tool_calls_total MCP tool calls by tool and outcome.",
            "# TYPE croccante_mcp_tool_calls_total counter",
        ]
        for tool in TOOLS:
            for outcome in TOOL_OUTCOMES:
                lines.append(f'croccante_mcp_tool_calls_total{{tool="{tool}",outcome="{outcome}"}} {_tools[(tool, outcome)]}')
        lines += [
            "# HELP croccante_mcp_oauth_total OAuth sign-in proxy steps by outcome.",
            "# TYPE croccante_mcp_oauth_total counter",
        ]
        for step in OAUTH_STEPS:
            for outcome in OAUTH_OUTCOMES:
                lines.append(f'croccante_mcp_oauth_total{{step="{step}",outcome="{outcome}"}} {_oauth[(step, outcome)]}')
    return "\n".join(lines) + "\n"
