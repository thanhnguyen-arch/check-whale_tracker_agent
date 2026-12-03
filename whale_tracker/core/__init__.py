"""Shared building blocks: configuration, chain registry, logging helpers, LLM wrapper.

Deliberately empty: the dashboard image imports `core.config` / `core.chains` only, so nothing heavy
(e.g. the OpenAI client in `core.llm`) may be imported from here.
"""
