"""
    Notes are as private as the resource they are attached to, and a 'developer'
    (who has no add_template / edit_template) cannot add child templates, child
    template types or child type attributes.
"""
import pytest

import hydra_base as hb
from hydra_base import db
from hydra_base.exceptions import HydraError, PermissionError, ResourceNotFoundError
from hydra_base.lib import notes, template as tmpl
from hydra_base.lib.objects import JSONObject


def _id(client, username):
    if username == 'Stranger':  #a developer who owns and was given nothing
        return JSONObject(client.testutils.create_user('NotesStranger', role='developer')).id
    return JSONObject(client.get_user_by_name(username)).id


@pytest.fixture()
def private_net(client, projectmaker, networkmaker):
    """ A network in a private project: UserD reads it, UserC writes it, nobody else has access """
    proj = projectmaker.create(share=False)
    net = networkmaker.create(project_id=proj.id)
    client.share_network(net.id, ["UserD"], 'Y', 'N')
    client.share_network(net.id, ["UserC"], 'N', 'N')
    return net


def _note(ref_key, ref_id, value=b'a note'):
    return JSONObject(dict(ref_key=ref_key, ref_id=ref_id, value=value))


class TestNotes:

    def test_owner_can_add_read_update_and_purge(self, client, private_net):
        root = 1
        n = notes.add_note(_note('NETWORK', private_net.id), user_id=root)
        assert [x.id for x in notes.get_notes('NETWORK', private_net.id, user_id=root)] == [n.id]
        assert notes.get_note(n.id, user_id=root).id == n.id
        updated = notes.update_note(JSONObject(dict(id=n.id, ref_key='NETWORK', ref_id=private_net.id, value=b'b')), user_id=root)
        assert bytes(updated.value) == b'b'
        notes.purge_note(n.id, user_id=root)
        hb.db.close_session()

    def test_no_access_user_cannot_read_or_write(self, client, private_net):
        stranger = _id(client, 'Stranger')
        n = notes.add_note(_note('NETWORK', private_net.id, b'secret'), user_id=1)
        nid = n.id
        assert notes.get_notes('NETWORK', private_net.id, user_id=stranger) == []
        with pytest.raises(ResourceNotFoundError):
            notes.get_note(nid, user_id=stranger)
        with pytest.raises(PermissionError):
            notes.add_note(_note('NETWORK', private_net.id), user_id=stranger)
        with pytest.raises(PermissionError):
            notes.update_note(JSONObject(dict(id=nid, ref_key='NETWORK', ref_id=private_net.id, value=b'x')), user_id=stranger)
        with pytest.raises(PermissionError):
            notes.purge_note(nid, user_id=stranger)
        assert bytes(notes.get_note(nid, user_id=1).value) == b'secret'
        hb.db.close_session()

    def test_read_only_user_reads_but_cannot_write(self, client, private_net):
        viewer = _id(client, 'UserD')
        n = notes.add_note(_note('NETWORK', private_net.id), user_id=1)
        assert len(notes.get_notes('NETWORK', private_net.id, user_id=viewer)) == 1
        assert notes.get_note(n.id, user_id=viewer).id == n.id
        with pytest.raises(PermissionError):
            notes.add_note(_note('NETWORK', private_net.id), user_id=viewer)
        with pytest.raises(PermissionError):
            notes.purge_note(n.id, user_id=viewer)
        hb.db.close_session()

    def test_writer_can_add_and_purge(self, client, private_net):
        writer = _id(client, 'UserC')
        n = notes.add_note(_note('NETWORK', private_net.id), user_id=writer)
        notes.purge_note(n.id, user_id=writer)
        hb.db.close_session()

    def test_notes_on_nodes_follow_their_network(self, client, private_net):
        node_id = private_net.nodes[0].id
        n = notes.add_note(_note('NODE', node_id), user_id=1)
        stranger = _id(client, 'Stranger')
        assert notes.get_notes('NODE', node_id, user_id=stranger) == []
        with pytest.raises(PermissionError):
            notes.add_note(_note('NODE', node_id), user_id=stranger)
        assert len(notes.get_notes('NODE', node_id, user_id=_id(client, 'UserD'))) == 1
        hb.db.close_session()

    def test_a_note_cannot_be_moved_onto_a_resource_the_user_may_not_write(self, client, private_net, projectmaker, networkmaker):
        mine = networkmaker.create(project_id=projectmaker.create(share=False).id)
        other = private_net
        writer = _id(client, 'UserC')
        n = notes.add_note(_note('NETWORK', other.id), user_id=writer)  #UserC may write on 'other'
        with pytest.raises(PermissionError):
            notes.update_note(JSONObject(dict(id=n.id, ref_key='NETWORK', ref_id=mine.id, value=b'moved')), user_id=writer)
        hb.db.close_session()

    def test_a_missing_user_is_refused(self, client, private_net):
        with pytest.raises(PermissionError):
            notes.get_notes('NETWORK', private_net.id)
        hb.db.close_session()

    def test_project_notes(self, client, projectmaker):
        proj = projectmaker.create(share=False)
        n = notes.add_note(_note('PROJECT', proj.id), user_id=1)
        stranger = _id(client, 'Stranger')
        assert notes.get_notes('PROJECT', proj.id, user_id=stranger) == []
        with pytest.raises(PermissionError):
            notes.add_note(_note('PROJECT', proj.id), user_id=stranger)
        assert len(notes.get_notes('PROJECT', proj.id, user_id=1)) == 1
        hb.db.close_session()


class TestChildTemplates:

    def test_developer_cannot_add_a_child_template(self, client):
        developer = pytest.user_c.id
        with pytest.raises(PermissionError):
            tmpl.add_child_template(1, 'sneaky child', user_id=developer)
        hb.db.close_session()

    def test_developer_cannot_add_child_types_or_typeattrs(self, client):
        developer = pytest.user_c.id
        with pytest.raises(PermissionError):
            tmpl.add_child_templatetype(1, 1, user_id=developer)
        with pytest.raises(PermissionError):
            tmpl.add_child_typeattr(1, 1, user_id=developer)
        hb.db.close_session()

    def test_admin_can_add_a_child_template(self, client):
        parent = JSONObject(client.add_template(JSONObject(dict(name='parent for child test', description='x', types=[]))))
        child = tmpl.add_child_template(parent.id, 'child for child test', user_id=1)
        assert child.parent_id == parent.id
        hb.db.close_session()
