"""Builds the exact prompt given to the model under test.

The prompt contains only the schema and the questions, never the gold
queries. ``build_prompt()`` is deterministic so the committed
``llm/prompt.txt`` can be regenerated and diffed byte for byte.
"""
from .questions import QUESTIONS, SCHEMA

INSTRUCTIONS = """\
You are writing PromQL for an on-call dashboard. Each question will be run as an
instant query at evaluation time T against the metrics below. Write the single
PromQL expression that answers each question. Use standard Prometheus semantics.
Do not explain. Answer with one JSON object mapping question id to the PromQL
string, and nothing else.
"""


def build_prompt() -> str:
    lines = [INSTRUCTIONS, SCHEMA, "Questions:"]
    for qid, text, _gold in QUESTIONS:
        lines.append(f"{qid}: {text}")
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    print(build_prompt(), end="")
