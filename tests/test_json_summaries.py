"""
How ORM objects become JSON objects (no database): the fields hydra-client-python and HWI read.
These were found by replaying real data against the original server (tools/replay).
"""
from hydra_base.db.model import Attr, ResourceAttr, ResourceType, TemplateType, TypeAttr, Template
from hydra_base.lib.objects import Dataset, JSONObject


def test_a_resource_attribute_carries_its_attribute_name_and_the_id_of_its_resource():
    ra = ResourceAttr(id=7, ref_key='NODE', node_id=42, attr_id=3, attr=Attr(id=3, name='Flow'))
    j = JSONObject(ra)
    assert j.name == 'Flow' and j.ref_id == 42 and j.attr_id == 3


def test_a_resource_attribute_does_not_load_the_attribute_just_for_its_name():
    ra = ResourceAttr(id=7, ref_key='LINK', link_id=9, attr_id=3)  #attr not loaded
    j = JSONObject(ra)
    assert j.ref_id == 9 and 'name' not in j


def test_a_resource_type_is_described_by_its_template_type():
    """HWI sends types[].id back to the server: it must be the template type's id, not the link row's."""
    tt = TemplateType(id=321, name='output', template_id=39, template=Template(id=39, name='Pywr'))
    rt = ResourceType(id=10496523, type_id=321, ref_key='NODE', node_id=5, templatetype=tt)
    j = JSONObject(rt)
    assert (j.id, j.type_id, j.name, j.type_name, j.template_id, j.template_name) == \
        (321, 321, 'output', 'output', 39, 'Pywr')


def test_a_type_attribute_has_the_is_var_flag_the_original_used():
    assert JSONObject(TypeAttr(id=1, attr_id=2, attr_is_var='Y')).is_var == 'Y'


def test_a_dataset_value_is_never_turned_into_a_number():
    for stored in ('007', '1.50', '-10', '5', '1e3'):
        assert Dataset({'id': 1, 'type': 'scalar', 'value': stored}).value == stored
    assert Dataset({'id': 1, 'type': 'scalar', 'value': 5}).value == '5'  #text, whatever came in
    #other fields keep the old coercion
    assert JSONObject({'id': '12', 'name': 'x'}).id == 12
