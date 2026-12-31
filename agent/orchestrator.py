"""Lightweight tool-using investigation loop. Spark remains the detector."""

from __future__ import annotations

import json
import logging
import re

from agent.llm import LLMUnavailable, OllamaClient
from agent.severity import assess_event_severity
from agent.tools import execute_tool

logger = logging.getLogger("rtsed.agent")

SYSTEM_PROMPT = """
You explain a stock event that Spark already detected.
A Python function has already assigned severity: LOW, MEDIUM, HIGH, or CRITICAL.
Explain why that severity fits the numbers. Do not change the severity.
Do not invent prices, volumes, news, or causes.
If the cause is unknown, say so.
Reply with JSON only:
{"investigation_summary": string, "confidence": "LOW"|"MEDIUM"|"HIGH", "uncertainty": string}
""".strip()

JSON_FALLBACK_HINT = (
    "If you cannot use native tool calling, reply with exactly one JSON object: "
    '{"tool": "<tool_name>", "arguments": {..}} or '
    '{"investigation_summary": "...", "confidence": "LOW|MEDIUM|HIGH", "uncertainty": "..."}'
)


class InvestigationAgent:
    def __init__(self, llm: OllamaClient | None = None, max_steps: int | None = None):
        self.llm = llm or OllamaClient()
        from config import AGENT_MAX_TOOL_STEPS

        self.max_steps = max_steps or AGENT_MAX_TOOL_STEPS

    def investigate(self, event: dict) -> dict:
        if not self.llm.is_available():
            raise LLMUnavailable(
                f"Ollama is not reachable at {self.llm.base_url}. "
                "The Kafka/Spark pipeline is unaffected; this investigation stays pending/failed."
            )

        tool_trace = _run_default_tools(event)
        numbers = _numbers_from_event_and_tools(event, tool_trace)
        severity = assess_event_severity(
            event_type=event.get("event_type") or "",
            price_change_percent=numbers["price_change_percent"],
            volume=numbers["volume"],
            volume_ratio=numbers["volume_ratio"],
        )
        message = self.llm.chat(
            [
                {"role": "system", "content": SYSTEM_PROMPT},
                {
                    "role": "user",
                    "content": (
                        "Explain this detected stock event.\n"
                        f"Assigned severity (do not change): {severity['severity']}\n"
                        f"Why the score was assigned: {json.dumps(severity.get('criteria'), default=str)}\n"
                        f"Event: {json.dumps(event, default=str)}\n"
                        f"Numbers: {json.dumps(numbers, default=str)}\n"
                        f"Tool evidence: {json.dumps(tool_trace, default=str)[:2500]}"
                    ),
                },
            ]
        )
        report = _parse_final_report((message.get("content") or "").strip())
        if not report:
            raise LLMUnavailable(
                "The model did not return a structured explanation of the event"
            )
        return {
            "investigation_summary": report.get("investigation_summary") or "",
            "confidence": _normalize_confidence(report.get("confidence")),
            "uncertainty": report.get("uncertainty") or "",
            "severity": severity["severity"],
            "severity_criteria": severity["criteria"],
            "price_change_percent": numbers["price_change_percent"],
            "volume_ratio": numbers["volume_ratio"],
            "previous_event_count": numbers["previous_event_count"],
            "evidence": {
                "spark_event": event,
                "tool_trace": tool_trace,
                "severity": severity,
                "llm_uncertainty": report.get("uncertainty"),
            },
        }


DEFAULT_TOOL_PLAN = (
    ("get_event_details", {}),
    ("get_recent_stock_history", {"minutes": 60}),
    ("calculate_price_movement", {"window": 15}),
    ("calculate_volume_anomaly", {"window": 20}),
    ("get_previous_stock_events", {"limit": 10}),
    ("assess_event_severity", {}),
)


def _run_default_tools(event: dict) -> list[dict]:
    trace = []
    for name, arguments in DEFAULT_TOOL_PLAN:
        result = execute_tool(name, arguments, event)
        trace.append(
            {
                "step": "default",
                "tool": name,
                "arguments": arguments,
                "result": result,
            }
        )
    return trace


def _extract_tool_calls(message: dict) -> list[dict]:
    calls = []
    for raw in message.get("tool_calls") or []:
        function = raw.get("function") or raw
        name = function.get("name")
        arguments = function.get("arguments") or {}
        if isinstance(arguments, str):
            try:
                arguments = json.loads(arguments)
            except json.JSONDecodeError:
                arguments = {}
        if name:
            calls.append({"name": name, "arguments": arguments or {}})
    if calls:
        return calls
    content = (message.get("content") or "").strip()
    parsed = _extract_json_object(content)
    if parsed and "tool" in parsed:
        return [{"name": parsed["tool"], "arguments": parsed.get("arguments") or {}}]
    return []


def _parse_final_report(content: str) -> dict | None:
    parsed = _extract_json_object(content)
    if not parsed:
        return None
    if "investigation_summary" in parsed:
        return parsed
    return None


def _extract_json_object(text: str) -> dict | None:
    if not text:
        return None
    try:
        value = json.loads(text)
        return value if isinstance(value, dict) else None
    except json.JSONDecodeError:
        match = re.search(r"\{.*\}", text, flags=re.DOTALL)
        if not match:
            return None
        try:
            value = json.loads(match.group(0))
            return value if isinstance(value, dict) else None
        except json.JSONDecodeError:
            return None


def _normalize_confidence(value) -> str:
    text = str(value or "LOW").upper()
    if text in {"LOW", "MEDIUM", "HIGH"}:
        return text
    return "LOW"


def _numbers_from_event_and_tools(event: dict, tool_trace: list[dict]) -> dict:
    price = _to_float(event.get("avg_price_change_pct"))
    volume = _to_float(event.get("total_volume"))
    volume_ratio = None
    previous_count = None
    for item in tool_trace:
        result = item.get("result") or {}
        if item.get("tool") == "calculate_price_movement" and result.get("percent_change") is not None:
            price = _to_float(result.get("percent_change"))
        if item.get("tool") == "calculate_volume_anomaly" and result.get("volume_ratio") is not None:
            volume_ratio = _to_float(result.get("volume_ratio"))
        if item.get("tool") == "get_previous_stock_events":
            previous_count = result.get("previous_event_count")
    return {
        "price_change_percent": price,
        "volume": volume,
        "volume_ratio": volume_ratio,
        "previous_event_count": previous_count,
    }


def _to_float(value):
    if value is None or value == "":
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None
