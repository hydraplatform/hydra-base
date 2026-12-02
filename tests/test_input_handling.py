"""
    Tests that values supplied by callers are parsed, never evaluated or used as paths.
"""
import pytest

from hydra_base.exceptions import HydraError
from hydra_base.lib.objects import JSONObject
from hydra_base.lib.template.xml import _get_layout_as_etree


class TestTemplateLayout:

    def test_json_layout(self):
        layout = _get_layout_as_etree('{"color": "red", "shapefile": "blah.shp"}')
        names = sorted(i.find("name").text for i in layout.findall("item"))
        assert names == ["color", "shapefile"]

    def test_python_literal_layout(self):
        layout = _get_layout_as_etree("{'color': 'red'}")
        assert [i.find("value").text for i in layout.findall("item")] == ["red"]

    def test_dict_layout(self):
        layout = _get_layout_as_etree({"color": "red"})
        assert len(layout.findall("item")) == 1

    def test_none_layout(self):
        assert _get_layout_as_etree(None) is None

    @pytest.mark.parametrize("value", ["[1, 2]", "'text'", "3"])
    def test_non_dictionary_layout_is_rejected(self, value):
        with pytest.raises(HydraError):
            _get_layout_as_etree(value)

    def test_layout_is_not_evaluated(self, tmp_path):
        marker = tmp_path / "must_not_exist"
        expr = "{'a': __import__('pathlib').Path(%r).write_text('x')}" % str(marker)
        with pytest.raises(HydraError):
            _get_layout_as_etree(expr)
        assert not marker.exists()
