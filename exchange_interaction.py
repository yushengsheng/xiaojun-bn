"""Resolve exchange notices and confirmations through the owning host."""
from __future__ import annotations


def interaction_for(owner, desktop):
    # Tk forwards missing attributes to its interpreter, including before init.
    return vars(owner).get("_exchange_interaction", desktop)
