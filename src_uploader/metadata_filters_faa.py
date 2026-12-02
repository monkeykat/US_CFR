"""Build normalized filter hierarchies for chunk JSON and Cosmos groups."""

from __future__ import annotations

import json
import re
from typing import Any


def normalize_values(display_name: str, raw_value: Any) -> list[str]:
    if raw_value is None:
        return []
    values = raw_value if isinstance(raw_value, (list, tuple, set)) else [raw_value]
    normalized: list[str] = []
    seen: set[str] = set()
    for value in values:
        if value is None:
            continue
        if isinstance(value, bool):
            text = str(value).lower()
        elif isinstance(value, (str, int, float)):
            text = str(value)
        else:
            text = json.dumps(value, ensure_ascii=False, sort_keys=True)
        text = text.strip()
        if not text or text.casefold() == "_empty_":
            continue

        label = display_name.casefold()
        if label == "part number":
            text = re.sub(r"^part\s+", "", text, flags=re.IGNORECASE).strip()
        elif label == "sub part":
            match = re.search(r"\bsubpart\s+([a-z]+)\b", text, flags=re.IGNORECASE)
            if match:
                text = match.group(1).upper()
        elif label == "section number":
            text = re.sub(
                r"^(?:sec(?:tion)?\.?|§)\s*",
                "",
                text,
                flags=re.IGNORECASE,
            ).strip()

        if text and text.casefold() != "_empty_" and text not in seen:
            seen.add(text)
            normalized.append(text)
    return sorted(normalized, key=lambda value: (value.casefold(), value))


def _source_names(definition: dict[str, Any], general: bool) -> list[str]:
    names = definition.get("names", []) if general else [definition.get("name")]
    if isinstance(names, str):
        names = [names]
    return [name for name in names if isinstance(name, str) and name]


def filter_nodes(
    definitions: list[dict[str, Any]],
    document: dict[str, Any],
    *,
    general: bool = False,
) -> list[dict[str, Any]]:
    """Create the per-document display_name/values/sub form."""
    output: list[dict[str, Any]] = []
    for definition in definitions:
        display_name = str(definition.get("display_name", ""))
        values: list[str] = []
        seen: set[str] = set()
        for name in _source_names(definition, general):
            for value in normalize_values(display_name, document.get(name)):
                if value not in seen:
                    seen.add(value)
                    values.append(value)
        sub = definition.get("sub", [])
        output.append(
            {
                "display_name": display_name,
                "values": values,
                "sub": filter_nodes(
                    sub if isinstance(sub, list) else [],
                    document,
                    general=general,
                ),
            }
        )
    return output


def _hierarchical_values(
    definition: dict[str, Any],
    documents: list[dict[str, Any]],
    *,
    general: bool,
) -> list[dict[str, Any]]:
    """Group each definition's child values beneath the parent values they belong to."""
    display_name = str(definition.get("display_name", ""))
    values_by_name: dict[str, list[dict[str, Any]]] = {}
    for document in documents:
        document_values: list[str] = []
        for name in _source_names(definition, general):
            for value in normalize_values(display_name, document.get(name)):
                if value not in document_values:
                    document_values.append(value)
        for value in document_values:
            values_by_name.setdefault(value, []).append(document)

    sub_definitions = definition.get("sub", [])
    if not isinstance(sub_definitions, list):
        sub_definitions = []
    output: list[dict[str, Any]] = []
    initial_on_true = definition.get("initial_on_true", [])
    initial_on_false = definition.get("initial_on_false", [])
    if isinstance(initial_on_true, str):
        initial_on_true = [initial_on_true]
    elif not isinstance(initial_on_true, (list, tuple, set)):
        initial_on_true = []
    if isinstance(initial_on_false, str):
        initial_on_false = [initial_on_false]
    elif not isinstance(initial_on_false, (list, tuple, set)):
        initial_on_false = []
    for value in sorted(values_by_name, key=lambda item: (item.casefold(), item)):
        matching_documents = values_by_name[value]
        if not sub_definitions:
            child_output: dict[str, Any] | list[Any] = []
        elif len(sub_definitions) == 1:
            child_output = _hierarchical_definition(
                sub_definitions[0], matching_documents, general=general
            )
        else:
            child_output = [
                _hierarchical_definition(child, matching_documents, general=general)
                for child in sub_definitions
            ]
        value_node: dict[str, Any] = {"name": value}
        if general:
            value_key = value.casefold()
            if any(
                isinstance(initial_value, str)
                and initial_value.strip().casefold() == value_key
                for initial_value in initial_on_true
            ):
                value_node["initial_on"] = True
            elif any(
                isinstance(initial_value, str)
                and initial_value.strip().casefold() == value_key
                for initial_value in initial_on_false
            ):
                value_node["initial_on"] = False
        value_node["sub"] = child_output
        output.append(value_node)
    return output


def _hierarchical_definition(
    definition: dict[str, Any],
    documents: list[dict[str, Any]],
    *,
    general: bool,
) -> dict[str, Any]:
    """Preserve definition metadata and attach its nested options as values."""
    node = {key: value for key, value in definition.items() if key != "sub"}
    node["values"] = _hierarchical_values(definition, documents, general=general)
    return node


def hierarchical_filter_nodes(
    definitions: list[dict[str, Any]],
    documents: list[dict[str, Any]],
    *,
    general: bool = False,
) -> list[dict[str, Any]]:
    """Return metadata definitions whose values contain their nested options."""
    output: list[dict[str, Any]] = []
    for definition in definitions:
        output.append(_hierarchical_definition(definition, documents, general=general))
    return output
