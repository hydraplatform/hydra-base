#!/usr/bin/env python
# -*- coding: utf-8 -*-

# (c) Copyright 2013 to 2017 University of Manchester
#
# HydraPlatform is free software: you can redistribute it and/or modify
# it under the terms of the GNU Lesser General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# HydraPlatform is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU Lesser General Public License
# along with HydraPlatform.  If not, see <http://www.gnu.org/licenses/>
#

from ..db.model import Note
from .. import db
from ..exceptions import HydraError, ResourceNotFoundError, PermissionError
from sqlalchemy.orm.exc import NoResultFound
from ..api.registry import expose

def _get_note(note_id):
    try:
        note_i = db.DBSession.query(Note).filter(Note.id == note_id).one()
    except NoResultFound:
        raise ResourceNotFoundError("Note %s not found"%note_id)
    return note_i

def _check_access(ref_key, ref_id, user_id, write=False):
    """
        A note is as private as the resource it is attached to: reading needs read access to it
        and adding, changing or removing needs write access. Returns True, or False when the user
        cannot read the resource or it does not exist (so a caller can answer [] without saying which).
        Raises PermissionError for a write the user may not make.
    """
    from .network import get_resource_network_id, check_network_write_permission
    from ..db.model import Project

    ref_key = str(ref_key).upper()

    if user_id is None:
        raise PermissionError("A user is required to access notes")

    if ref_key == 'PROJECT':
        try:
            project_i = db.DBSession.query(Project).filter(Project.id == int(ref_id)).first()
        except (TypeError, ValueError):
            project_i = None
        if project_i is None or project_i.check_read_permission(user_id, do_raise=False, nav=False) is not True:
            ok = False
        elif write:
            ok = project_i.check_write_permission(user_id, do_raise=False) is True
        else:
            ok = True
    else:
        network_id = get_resource_network_id(ref_key, ref_id, user_id=user_id)
        ok = network_id is not None
        if ok and write:
            ok = check_network_write_permission(network_id, user_id=user_id)

    if not ok and write:
        raise PermissionError("User %s may not change notes on %s %s" % (user_id, ref_key, ref_id))
    return ok

def get_notes(ref_key, ref_id, **kwargs):
    """
        Get all the notes for a resource, identifed by ref_key and ref_ido.
        Returns [] if no notes are found or if the resource doesn't exist.
    """
    if not _check_access(ref_key, ref_id, kwargs.get('user_id')):
        return []

    notes = db.DBSession.query(Note).filter(Note.ref_key==ref_key)
    if ref_key == 'NETWORK':
        notes = notes.filter(Note.network_id == ref_id)
    elif ref_key == 'NODE':
        notes = notes.filter(Note.node_id == ref_id)
    elif ref_key == 'LINK':
        notes = notes.filter(Note.link_id == ref_id)
    elif ref_key == 'GROUP':
        notes = notes.filter(Note.group_id == ref_id)
    elif ref_key == 'PROJECT':
        notes = notes.filter(Note.project_id == ref_id)
    elif ref_key == 'SCENARIO':
        notes = notes.filter(Note.scenario_id == ref_id)
    else:
        raise HydraError("Ref Key %s not recognised.")

    note_rs = notes.all()

    return note_rs

@expose
def get_note(note_id, **kwargs):
    """
    Get a note by ID
    """
    note = _get_note(note_id)
    if not _check_access(note.ref_key, note.get_ref_id(), kwargs.get('user_id')):
        raise ResourceNotFoundError("Note %s not found"%note_id)
    return note

@expose
def add_resource_note(ref_key, ref_id, note, **kwargs):
    """
        Add a note to a resource, identified by ref_key (NETWORK, NODE, LINK,
        GROUP, SCENARIO or PROJECT) and ref_id.
    """
    note.ref_key = ref_key
    note.ref_id = ref_id
    return add_note(note, **kwargs)

def add_note(note, **kwargs):
    """
    Add a new note
    """
    _check_access(note.ref_key, note.ref_id, kwargs.get('user_id'), write=True)

    note_i = Note()
    note_i.ref_key = note.ref_key

    note_i.set_ref(note.ref_key, note.ref_id)

    note_i.value = note.value

    note_i.created_by = kwargs.get('user_id')

    db.DBSession.add(note_i)
    db.DBSession.flush()

    return note_i

@expose
def update_note(note, **kwargs):
    """
    Update a note
    """
    note_i = _get_note(note.id)

    _check_access(note_i.ref_key, note_i.get_ref_id(), kwargs.get('user_id'), write=True)

    if note.ref_key != note_i.ref_key:
        raise HydraError("Cannot convert a %s note to a %s note. Please create a new note instead."%(note_i.ref_key, note.ref_key))

    #moving a note onto another resource needs write access to that one too
    _check_access(note.ref_key, note.ref_id, kwargs.get('user_id'), write=True)

    note_i.set_ref(note.ref_key, note.ref_id)

    note_i.value = note.value

    db.DBSession.flush()

    return note_i

@expose
def purge_note(note_id, **kwargs):
    """
    Remove a note from the DB permenantly
    """
    note_i = _get_note(note_id)

    _check_access(note_i.ref_key, note_i.get_ref_id(), kwargs.get('user_id'), write=True)

    db.DBSession.delete(note_i)

    db.DBSession.flush()
