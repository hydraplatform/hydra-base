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

import base64
import binascii
import logging
import os
import re

from .. import config, db
from ..api.errors import BadRequest
from ..api.registry import expose
from ..db.model import Network, Project
from ..db.model.base import _is_admin
from ..exceptions import HydraError, PermissionError, ResourceNotFoundError

log = logging.getLogger(__name__)

#One path component: no separators, no leading dot (so no '..'), no control characters.
_NAME = re.compile(r'^[A-Za-z0-9_][A-Za-z0-9_. -]{0,99}$')
_IMAGE_TYPES = ('.png', '.jpg', '.jpeg', '.gif', '.webp')
#Resources that files can be attached to, and the model that decides who may use them
_RESOURCES = {'network': Network, 'project': Project}
DEFAULT_MAX_BYTES = 20 * 1024 * 1024


def _name(name, what='name'):
    if not isinstance(name, str) or not _NAME.match(name) or name.endswith(('.', ' ')):
        raise BadRequest("Invalid file %s: use letters, digits, '_', '-', '.' and spaces, up to 100 "
                         "characters, and no path" % what)
    return name


def _max_bytes():
    try:
        return int(config.get('filesys', 'max_bytes', DEFAULT_MAX_BYTES))
    except (TypeError, ValueError):
        return DEFAULT_MAX_BYTES


def _decode(file):
    """The file arrives as base64 text (as a Spyne ByteArray did in JSON); raw bytes are also accepted."""
    if isinstance(file, (list, tuple)):  #Spyne sent a list of chunks
        file = b''.join(c.encode() if isinstance(c, str) else bytes(c) for c in file)
    if isinstance(file, str):
        file = file.encode('ascii', 'ignore')
    if not isinstance(file, (bytes, bytearray)):
        raise BadRequest("The file must be base64 text")
    if len(file) > _max_bytes() * 4 // 3 + 4:
        raise BadRequest("The file is larger than the %d byte limit" % _max_bytes())
    try:
        data = base64.b64decode(bytes(file), validate=True)
    except (binascii.Error, ValueError):
        raise BadRequest("The file is not valid base64")
    if len(data) > _max_bytes():
        raise BadRequest("The file is larger than the %d byte limit" % _max_bytes())
    return data


def _under(base, *parts):
    """Join ``parts`` below ``base``; refuse anything that resolves outside it (symlinks included)."""
    base = os.path.realpath(base)
    path = os.path.realpath(os.path.join(base, *parts))
    if os.path.commonpath([base, path]) != base or path == base:
        raise BadRequest("Invalid file path")
    return path


def _write(path, data):
    os.makedirs(os.path.dirname(path), mode=0o750, exist_ok=True)
    try:
        f = open(path, 'xb')  #exclusive: never overwrites
    except FileExistsError:
        raise HydraError("A file with this name (%s) already exists!" % os.path.basename(path))
    try:
        with f:
            f.write(data)
    except Exception:
        log.exception("Error writing %s", os.path.basename(path))
        try:
            os.remove(path)
        except OSError:
            pass
        raise HydraError("The file could not be written")


def _read(path, name):
    try:
        with open(path, 'rb') as f:
            return base64.b64encode(f.read()).decode('ascii')
    except (IOError, OSError):
        raise ResourceNotFoundError("File with name (%s) does not exist!" % name)


def _remove(path, name):
    try:
        os.remove(path)
    except (IOError, OSError):
        raise ResourceNotFoundError("File with name (%s) does not exist!" % name)


def _image_path(name):
    _name(name)
    if os.path.splitext(name)[1].lower() not in _IMAGE_TYPES:
        raise BadRequest("An image must be one of: %s" % ', '.join(_IMAGE_TYPES))
    return _under(config.get('filesys', 'img_src'), name)


def _resource_path(resource_type, resource_id, name, write, user_id):
    """The path of a file attached to a network or project the user may read (or, to change it, write)."""
    model = _RESOURCES.get(resource_type)
    if model is None:
        raise BadRequest("resource_type must be one of: %s" % ', '.join(sorted(_RESOURCES)))
    try:
        resource_id = int(resource_id)
    except (TypeError, ValueError):
        raise BadRequest("resource_id must be a number")
    _name(name)
    resource = db.DBSession.query(model).filter(model.id == resource_id).first()
    if resource is None:
        raise ResourceNotFoundError("%s %s not found" % (resource_type.capitalize(), resource_id))
    if write:
        resource.check_write_permission(user_id)
    elif model is Project:
        resource.check_read_permission(user_id, nav=False)  #seeing it to navigate is not read access
    else:
        resource.check_read_permission(user_id)
    return _under(config.get('filesys', 'file_src'), resource_type, str(resource_id), name)


def _admin_only(user_id):
    if user_id is None or not _is_admin(user_id):
        raise PermissionError("Only an administrator can change the shared images")


@expose
def add_image(name, file, **kwargs):
    """Store a shared image (administrators only). ``file`` is base64 text."""
    _admin_only(kwargs.get('user_id'))
    _write(_image_path(name), _decode(file))
    return True


@expose
def get_image(name, **kwargs):
    """The image as base64 text."""
    return _read(_image_path(name), name)


@expose
def remove_image(name, **kwargs):
    _admin_only(kwargs.get('user_id'))
    _remove(_image_path(name), name)
    return True


@expose
def add_file(resource_type, resource_id, name, file, **kwargs):
    """Attach a file to a network or project the user can write. ``file`` is base64 text."""
    path = _resource_path(resource_type, resource_id, name, True, kwargs.get('user_id'))
    _write(path, _decode(file))
    return True


@expose
def get_file(resource_type, resource_id, name, **kwargs):
    """A file attached to a network or project the user can read, as base64 text."""
    return _read(_resource_path(resource_type, resource_id, name, False, kwargs.get('user_id')), name)


@expose
def remove_file(resource_type, resource_id, name, **kwargs):
    _remove(_resource_path(resource_type, resource_id, name, True, kwargs.get('user_id')), name)
    return True
