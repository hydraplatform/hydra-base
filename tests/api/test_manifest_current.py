import json
import os

from hydra_base.api import manifest
from hydra_base.api.registry import load_api

PATH = os.path.join(os.path.dirname(manifest.__file__), 'api-manifest.json')


def test_committed_manifest_matches_code():
    """
    If this fails after adding or changing an exposed function, regenerate:
        python -m hydra_base.api.manifest --write
    Breaking changes must be declared with aliases / legacy_params instead.
    """
    committed = json.load(open(PATH))
    current = manifest.build_manifest(load_api())
    assert manifest.breaking_changes(committed, current) == []
    assert committed == current
