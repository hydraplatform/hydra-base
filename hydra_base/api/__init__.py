"""
hydra_base.api: the remote API definition shared by every transport.

This package has no web-framework dependencies. It defines *what* is exposed
(registry), how requests are bound to functions (adapter), how errors look on
the wire (errors) and a diffable description of the whole surface (manifest).
The HTTP transport lives in ``hydra_base.server``.
"""
from .registry import expose, load_api, get_registry
