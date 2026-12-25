"""Adapter registry mapping config adapter names to implementations."""

from __future__ import annotations

from typing import Dict

from .ats import (
    AshbyAdapter,
    GreenhouseAdapter,
    LeverAdapter,
    SmartRecruitersAdapter,
    WorkableAdapter,
)
from .base import BoundedHttpClient, SourceAdapter
from .feeds import ArbeitnowAdapter, HimalayasAdapter, JobicyAdapter, RemotiveAdapter

ADAPTER_REGISTRY: Dict[str, SourceAdapter] = {
    "greenhouse": GreenhouseAdapter(),
    "lever": LeverAdapter(),
    "ashby": AshbyAdapter(),
    "workable": WorkableAdapter(),
    "smartrecruiters": SmartRecruitersAdapter(),
    "remotive": RemotiveAdapter(),
    "jobicy": JobicyAdapter(),
    "himalayas": HimalayasAdapter(),
    "arbeitnow": ArbeitnowAdapter(),
}


def get_adapter(name: str) -> SourceAdapter:
    key = name.strip().lower()
    if key not in ADAPTER_REGISTRY:
        raise KeyError(f"Unknown source adapter: {name!r}")
    return ADAPTER_REGISTRY[key]


__all__ = ["ADAPTER_REGISTRY", "BoundedHttpClient", "SourceAdapter", "get_adapter"]
