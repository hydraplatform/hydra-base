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

import logging
import json
from collections import defaultdict
from sqlalchemy.orm.exc import NoResultFound
from sqlalchemy import or_
from sqlalchemy.orm import noload, joinedload

from ..util import hdb
from ..exceptions import PermissionError, HydraError
from ..db.model import Project, ProjectOwner, Network, NetworkOwner, User, Attr
from .. import db
from . import network
from .objects import JSONObject
from ..util.permissions import required_perms
from . import scenario
from ..exceptions import ResourceNotFoundError
from datetime import datetime
from ..api.registry import expose, SESSION_USER

log = logging.getLogger(__name__)

def _get_project(project_id, user_id, check_write=False):
    try:
        project_i = db.DBSession.query(Project).filter(Project.id == project_id).options(noload(Project.children)).one()
        if check_write is True:
            project_i.check_write_permission(user_id)
        else:
            ## to avoid doing 2 checks, only check this if the check write is not set
            project_i.check_read_permission(user_id)

        return project_i
    except NoResultFound:
        raise ResourceNotFoundError("Project %s not found"%(project_id))

def _add_project_attribute_data(project_i, attr_map, attribute_data, user_id=None):
    if attribute_data is None:
        return []
    #As projects do not have scenarios (or to be more precise, they can only use
    #scenario 1, we can put
    #resource scenarios directly into the 'attributes' attribute
    #meaning we can add the data directly here.
    resource_scenarios = []
    for attr in attribute_data:
        if attr.resource_attr_id < 0:
            ra_i = attr_map[attr.resource_attr_id]
            attr.resource_attr_id = ra_i.id

        rscen = scenario._update_resourcescenario(None, attr, user_id=user_id)

        resource_scenarios.append(rscen)

    return resource_scenarios

@expose
@required_perms('add_project')
def add_project(project, **kwargs):
    """
        Add a new project
        returns a project complexmodel
    """
    user_id = kwargs.get('user_id')

    existing_proj = get_project_by_name(project.name, user_id=user_id)

    if len(existing_proj) > 0:
        if existing_proj[0].status == 'X':
            now = datetime.now().strftime("%Y%m%d%H%M%S")
            existing_proj[0].name = f"{existing_proj[0].name} {now}"
            log.info("Updating an existing deleted project %s with new project name to avoid naming clash %s",
                      existing_proj[0].id, existing_proj[0].name)
        else:
            raise HydraError(f'A Project with the name "{project.name}" already exists')

    proj_i = Project()

    #'appdata' is a metadata column. It's not called 'metadata' because
    #'metadata' is a reserved sqlalchemy keyword.
    #Add appdata to the core columns for insertion done like this because
    #updating is done differently (where the contents are updated, not the whole column)
    for columnname in Project.core_columns + ['appdata']:
        if column := getattr(project, columnname, None):
            setattr(proj_i, columnname, column)

    proj_i.created_by = user_id

    #A project can only be added to another if the user has write access to the target,
    #so we need to check the permissions on the target project if it is specified
    if parent_id := getattr(project, 'parent_id', None):
        #check the user has the correct permission to write to the target project
        _get_project(parent_id, user_id, check_write=True)
        proj_i.parent_id = parent_id

    attr_map = hdb.add_resource_attributes(proj_i, project.attributes)

    db.DBSession.flush() #Needed to get the resource attr's ID

    proj_data = _add_project_attribute_data(proj_i, attr_map, project.attribute_data, user_id=user_id)

    proj_i.attribute_data = proj_data

    proj_i.set_owner(user_id)

    db.DBSession.add(proj_i)
    db.DBSession.flush()

    Project.clear_cache(user_id)

    return proj_i

@expose
@required_perms('edit_project')
def update_project(project, **kwargs):
    """
        Update a project
        returns a project complexmodel
    """

    user_id = kwargs.get('user_id')

    proj_i = _get_project(project.id, user_id, check_write=True)

    for columnname in Project.core_columns:
        if column := getattr(project, columnname, None):
            setattr(proj_i, columnname, column)

    #'appdata' is a metadata column. It's not called 'metadata' because
    #'metadata' is a reserved sqlalchemy keyword.
    #Rather than replace the column
    if appdata := getattr(project, 'appdata', None):
        if proj_i.appdata is None:
            proj_i.appdata = project.appdata
        else:
            newdict = proj_i.appdata.copy()
            newdict.update(project.appdata)
            proj_i.appdata = newdict

    #A project can only be moved to another if the user has write access on both,
    #so we need to check the permissions on the target project if it is specified.
    #Only touch parent_id if the caller's payload actually includes the key -- a
    #partial update (e.g. one that only patches 'appdata') must not clear the
    #project's existing parent just because it didn't mention it.
    if "parent_id" in project:
        parent_id = project.parent_id
        if parent_id != proj_i.parent_id:
            if parent_id is not None:
                #check the user has the correct permission to write to the target project
                _get_project(parent_id, user_id, check_write=True)
            proj_i.parent_id = parent_id

    if project.attributes:
        attr_map = hdb.add_resource_attributes(proj_i, project.attributes)
        proj_data = _add_project_attribute_data(proj_i, attr_map, project.attribute_data, user_id=user_id)
        proj_i.attribute_data = proj_data

    Project.clear_cache(user_id)

    db.DBSession.flush()

    return proj_i

def update_project_appdata(project_id, key, value, **kwargs):
    """
        Update a single key in a project's appdata without touching any
        other project fields (name, description, parent_id, etc).
        This assumes that appdata is a JSON compatible dictionary.
    """
    user_id = kwargs.get('user_id')

    log.info("Updating project %s's appdata with {%s:%s}", project_id, key, value)

    proj_i = _get_project(project_id, user_id, check_write=True)

    if proj_i.appdata is None:
        appdata = dict()
    else:
        appdata = proj_i.appdata.copy()

    appdata[key] = value
    proj_i.appdata = appdata

    Project.clear_cache(user_id)

    db.DBSession.flush()

    return appdata

@required_perms('edit_project')
def update_project_appdata(project_id, key, value, **kwargs):
    """
        Update a single key in a project's appdata, without touching any
        other project fields (name, description, parent_id, etc).
        Unlike Network.appdata (a Text column, manually JSON (de)serialized -
        see update_network_appdata), Project.appdata is a native JSON column,
        so no json.dumps/loads is needed here.
    """
    user_id = kwargs.get('user_id')

    proj_i = _get_project(project_id, user_id, check_write=True)

    if proj_i.appdata is None:
        appdata = {}
    else:
        appdata = proj_i.appdata.copy()

    appdata[key] = value
    proj_i.appdata = appdata

    db.DBSession.flush()

    Project.clear_cache(user_id)

    return appdata

@expose
@required_perms('edit_project')
def move_project(project_id, target_project_id, **kwargs):
    """
        Move a project from one project into another
    """

    user_id = kwargs.get('user_id')

    #Check the user has access to write to the project
    proj_i = _get_project(project_id, user_id, check_write=True)

    if target_project_id is None:
        return remove_project_parent(project_id, **kwargs)

    #check the user has the correct permission to write to the target project
    _get_project(target_project_id, user_id, check_write=True)

    Project.clear_cache(user_id)

    proj_i.parent_id = target_project_id

    db.DBSession.flush()

    return proj_i

@required_perms('edit_project')
def remove_project_parent(project_id, **kwargs):
    """
        Removes the parent of the <project_id> argument
        by setting the parent_id attr to None
    """
    user_id = kwargs.get('user_id')
    proj_i = _get_project(project_id, user_id, check_write=True)
    Project.clear_cache(user_id)
    proj_i.parent_id = None
    db.DBSession.flush()

    return proj_i

@required_perms('get_project')
def check_project_write_permission(project_id, user_id):
    """
        Check whether a user has write permission on a project
        Args:
            project_id (int): ID of the project
            user_id (int): ID of the user
        Returns:
            True if the user has write permission
            False if the user does not have write permission
    """
    proj_i = _get_project(project_id, user_id)
    return proj_i.check_write_permission(user_id)

@required_perms('get_project')
def check_project_read_permission(project_id, user_id):
    """
        Check whether a user has read permission on a project
        Args:
            project_id (int): ID of the project
            user_id (int): ID of the user
        Returns:
            True if the user has read permission
            False if the user does not have read permission
    """
    proj_i = _get_project(project_id, user_id)
    return proj_i.check_read_permission(user_id)

@expose
@required_perms('get_project')
def get_project(project_id, include_deleted_networks=False, **kwargs):
    """
        Get a project object
        Args:
            project_id (int): The ID of the project
            include_deleted_networks (bool): Include networks with the status 'X'. False by default
        returns:
            JSONObject of the project
    """
    user_id = kwargs.get('user_id')
    log.info("Getting project %s", project_id)

    proj_i = _get_project(project_id, user_id)

    #lazy load owners
    proj_i.attributes#pylint: disable=W0104

    nav_only = False
    if not proj_i.is_owner(user_id):
        if user_id not in [o.user_id for o in proj_i.owners]:
            proj_i.owners = []
            proj_i.attributes = []
            nav_only = True


    proj_j = JSONObject(proj_i)

    proj_j.owners = proj_i.get_owners()

    proj_j.nav_only = nav_only

    proj_j.attribute_data = [JSONObject(rs) for rs in proj_i.get_attribute_data()]

    proj_j.networks = proj_i.get_networks(
        user_id,
        include_deleted_networks=include_deleted_networks)

    proj_j.projects = proj_i.get_child_projects(
        user_id,
        include_deleted_networks=include_deleted_networks)


    log.info("Project %s retrieved", project_id)

    return proj_j

@expose
@required_perms('get_project')
def get_project_by_network_id(network_id, **kwargs):
    """
        get a project object by a network_id
    """
    user_id = kwargs.get('user_id')

    project_i = db.DBSession.query(Project)\
        .join(Network, Project.id == Network.project_id)\
        .filter(Network.id == network_id)\
        .order_by('name').one()

    project_i.check_read_permission(user_id)

    return project_i



@expose
@required_perms('get_project')
def get_project_by_name(project_name, **kwargs):
    """
        get a project complexmodel
    """
    user_id = kwargs.get('user_id')

    projects_i = db.DBSession.query(Project).join(ProjectOwner).filter(
        Project.name == project_name,
        ProjectOwner.user_id == user_id,
        ProjectOwner.view == 'Y').order_by('name').all()

    return projects_i

@expose(
        legacy_params={'user_id': 'uid'},
        legacy_defaults={'uid': SESSION_USER})
@required_perms('get_project')
def get_projects(uid, include_shared_projects=True, projects_ids_list_filter=None, project_id=None, summary=False, **kwargs):
    """
        Get all the projects owned by the specified user.
        These include projects created by the user, but also ones shared with the user.
        For shared projects, only include networks in those projects which are accessible to the user.

        the include_shared_projects flag indicates whether to include projects which have been shared
        with the user, or to only return projects created directly by this user.

        If summary is True, each returned project carries only stubs for its contents: 'networks'
        and 'projects' are lists of {id, name} entries rather than full objects, so
        len() of each is the visible network / sub-project count. Attribute data, scenarios, network
        owners and grandchildren are not loaded. The number of queries is then independent of the
        number of projects, which is what a listing page needs.
    """
    req_user_id = kwargs.get('user_id')

    Project.build_user_cache(uid)

    ##Don't load the project's networks. Load them separately, as the networks
    #must be checked individually for ownership
    projects_qry = db.DBSession.query(Project).options(joinedload(Project.owners))

    log.info("Getting projects for user %s", uid)

    if project_id is not None:
        log.info("Getting projects in project %s", project_id)
    else:
        log.info("Getting top-level projects")

    if include_shared_projects is True:
        projects_qry = projects_qry.outerjoin(ProjectOwner).filter(
            Project.status == 'A',
            ProjectOwner.user_id == uid,
            ProjectOwner.view == 'Y')
    else:
        projects_qry = projects_qry.filter(Project.created_by == uid)

    if projects_ids_list_filter is not None:
        # Filtering the search of project id
        if isinstance(projects_ids_list_filter, str):
            # Trying to read a csv string
            projects_ids_list_filter = json.loads(projects_ids_list_filter)
            if isinstance(projects_ids_list_filter, int):
                projects_ids_list_filter = [projects_ids_list_filter]
                projects_qry = projects_qry.filter(Project.id.in_(projects_ids_list_filter))


    projects_qry = projects_qry.options(noload(Project.networks)).order_by('id')

    projects_i = projects_qry.all()

    log.info("Project query done for user %s. %s projects found", uid, len(projects_i))

    #now separate all the projects in the current scope (in the requested project ID)
    #from the ones that are not. Using the ones that are not, we need to find the projects
    #which allow the user access to the projects that they have prermissions on

    scoped_projects = [p for p in projects_i if p.parent_id == project_id]
    scoped_project_ids = {p.id for p in scoped_projects}

    #Now get projects which the user must have access to in order to navigate
    #to projects further down the tree which they are owners of.
    nav_project_ids = set(Project.get_cache(uid).get(project_id, [])) - scoped_project_ids
    nav_projects_i = db.DBSession.query(Project).filter(Project.id.in_(nav_project_ids)).filter(Project.parent_id==project_id).all()

    user = db.DBSession.query(User).filter(User.id == req_user_id).one()
    isadmin = user.is_admin()

    if summary:
        return _get_project_summaries(uid, req_user_id, isadmin, scoped_projects, nav_projects_i)

    #nav_project_ids aren't in projects_i (the user doesn't own/have direct
    #view access to them), so their networks aren't in project_network_lookup
    #below -- look them up separately, otherwise a nav_only project always
    #shows "no networks" even when the user can actually see some of its
    #networks (the rest of its contents may only be visible via a
    #sub-project further down, which get_projects_networks doesn't reach).
    nav_network_lookup = get_projects_networks(
        [p.id for p in nav_projects_i], uid, isadmin=isadmin, **kwargs)

    #Also account for networks sitting one level further down, in a nav
    #project's own direct sub-projects -- Project.get_cache(uid) already
    #has the full tree in memory so this is just a dict lookup per nav
    #project, plus one extra batched network query (not a recursive walk).
    nav_child_project_ids = {}
    all_nav_child_ids = []
    for nav_project_i in nav_projects_i:
        children = [
            cid for cid in Project.get_cache(uid).get(nav_project_i.id, [])
            if cid != nav_project_i.id
        ]
        nav_child_project_ids[nav_project_i.id] = children
        all_nav_child_ids.extend(children)

    nav_child_network_lookup = get_projects_networks(
        all_nav_child_ids, uid, isadmin=isadmin, **kwargs) if all_nav_child_ids else {}

    nav_projects = []
    for nav_project_i in nav_projects_i:
        nav_project_j = JSONObject(nav_project_i)
        nav_project_j.nav_only = True
        nav_project_j.owners = []

        direct_networks = nav_network_lookup.get(nav_project_i.id, [])
        child_ids = nav_child_project_ids[nav_project_i.id]
        child_networks = [n for cid in child_ids for n in nav_child_network_lookup.get(cid, [])]

        nav_project_j.networks = direct_networks + child_networks

        nav_projects.append(nav_project_j)

    project_network_lookup = get_projects_networks([p.id for p in projects_i], uid, isadmin=isadmin, **kwargs)

    #Load each
    projects_j = []
    for project_i in scoped_projects:
        project_i.attributes#pylint: disable=W0104
        project_i.get_attribute_data()
        project_j = JSONObject(project_i)
        project_j.networks = project_network_lookup.get(project_i.id, [])
        project_j.projects = [JSONObject(p) for p in project_i.get_child_projects(req_user_id)]
        projects_j.append(project_j)

    log.info("Networks loaded projects for user %s", uid)

    return projects_j + nav_projects

def _get_project_summaries(uid, req_user_id, isadmin, scoped_projects, nav_projects_i):
    """
        Build the summary form of the project list for get_projects(summary=True).
        Uses a fixed number of queries whatever the number of projects, and returns
        the same structure as the full form, with 'networks' and 'projects' holding
        {id, name} stubs for the networks / sub-projects the user can see.
    """
    #Networks one level further down, in a nav project's direct sub-projects.
    #Project.get_cache(uid) already holds the tree, so this is a dict lookup.
    nav_child_ids = {}
    for nav_project_i in nav_projects_i:
        nav_child_ids[nav_project_i.id] = [
            cid for cid in Project.get_cache(uid).get(nav_project_i.id, [])
            if cid != nav_project_i.id
        ]

    network_project_ids = {p.id for p in scoped_projects}
    network_project_ids.update(p.id for p in nav_projects_i)
    for cids in nav_child_ids.values():
        network_project_ids.update(cids)

    #One query for the visible networks of every project listed, the same
    #visibility rules as get_projects_networks()
    networks_by_project = defaultdict(list)
    if network_project_ids:
        network_qry = db.DBSession.query(Network.id, Network.name, Network.project_id)\
            .filter(Network.project_id.in_(network_project_ids), Network.status == 'A')
        if not isadmin:
            network_qry = network_qry.join(NetworkOwner, NetworkOwner.network_id == Network.id)\
                .filter(NetworkOwner.user_id == uid, NetworkOwner.view == 'Y')
        for net in network_qry.order_by(Network.id).all():
            networks_by_project[net.project_id].append(JSONObject({'id': net.id, 'name': net.name}))

    #One query for the readable direct sub-projects of the scoped projects, the same
    #rule as Project.get_child_projects(): created by the user, admin, or a view owner.
    children_by_project = defaultdict(list)
    scoped_ids = [p.id for p in scoped_projects]
    if scoped_ids:
        child_qry = db.DBSession.query(Project.id, Project.name, Project.parent_id)\
            .filter(Project.parent_id.in_(scoped_ids), Project.status == 'A')
        if not isadmin:
            viewable = db.DBSession.query(ProjectOwner.project_id).filter(
                ProjectOwner.user_id == req_user_id, ProjectOwner.view == 'Y')
            child_qry = child_qry.filter(or_(Project.created_by == req_user_id,
                                             Project.id.in_(viewable)))
        for child in child_qry.order_by(Project.id).all():
            children_by_project[child.parent_id].append(JSONObject({'id': child.id, 'name': child.name}))

    projects_j = []
    for project_i in scoped_projects:
        project_j = JSONObject(project_i)
        project_j.networks = networks_by_project.get(project_i.id, [])
        project_j.projects = children_by_project.get(project_i.id, [])
        projects_j.append(project_j)

    nav_projects = []
    for nav_project_i in nav_projects_i:
        nav_project_j = JSONObject(nav_project_i)
        nav_project_j.nav_only = True
        nav_project_j.owners = []
        nav_project_j.networks = list(networks_by_project.get(nav_project_i.id, []))
        for cid in nav_child_ids[nav_project_i.id]:
            nav_project_j.networks.extend(networks_by_project.get(cid, []))
        nav_projects.append(nav_project_j)

    return projects_j + nav_projects

def get_projects_in(project_ids, **kwargs):
    """
        Get the list of projects specified in a list of IDS
        args:
            project_ids (list(int)) : a list of project IDs
        returns:
            list(Project)
    """
    user_id = kwargs.get('user_id')

    projects = db.DBSession.query(Project).filter(
            Project.id.in_(project_ids))

    for p in projects:
        p.check_read_permission(user_id)

    return projects


def get_projects_networks(project_ids, uid, isadmin=None, **kwargs):
    """
        Get all the networks in all the projects specified, checking for ownership
        with the user ID
        args:
            project_ids (list): a list of integer project IDs
            uid: the user ID for whom the request is being made so we can check for ownershiop
            isadmin: A flag to indicate if the requesting user is an admin. If null, does a query to find out
        returns:
            dict: A lookup keyed on project ID, with values being a list of networks
    """
    #Do a single query for all the networks in all the user's projects,
    #then make a lookup dictionary so that each projec's networks can be grouped
    #together, and accessed later.

    user_id = kwargs.get('user_id')
    if isadmin is None:
        req_user_id = kwargs.get('user_id')
        user = db.DBSession.query(User).filter(User.id == req_user_id).one()
        isadmin = user.is_admin()

    log.info("Getting for all the networks for in the specified projects...")
    network_qry = db.DBSession.query(Network)\
                                .options(joinedload(Network.owners))\
                                .filter(Network.project_id.in_(project_ids),\
                                        Network.status=='A')
    if not isadmin:
        network_qry = network_qry.outerjoin(NetworkOwner)\
        .filter(
            NetworkOwner.user_id == uid,
            NetworkOwner.view == 'Y'
        )

    networks = network_qry.all()
    project_network_lookup = defaultdict(list)
    for network_i in networks:
        net_j = JSONObject(network_i)
        if net_j.layout is not None:
            net_j.layout = JSONObject(net_j.layout)
        else:
            net_j.layout = JSONObject({})
        project_network_lookup[net_j.project_id].append(net_j)

    log.debug("Network query done")

    return project_network_lookup


@expose
@required_perms('get_project')
def get_project_attribute_data(project_id, **kwargs):
    req_user_id = kwargs.get('user_id')

    project_i = _get_project(project_id, req_user_id)

    return project_i.get_attribute_data()

@expose
@required_perms('delete_project')
def set_project_status(project_id, status, **kwargs):
    """
        Set the status of a project to 'X' or 'A'
    """
    user_id = kwargs.get('user_id')
    project = _get_project(project_id, user_id, check_write=True)
    project.status = status
    if status.lower() == 'x':
        #delete the project from the cache
        project.remove_from_cache()
    db.DBSession.flush()

@expose
@required_perms('edit_project', 'delete_project')
def delete_project(project_id, **kwargs):
    """
        Set the status of a project to 'X'
    """
    user_id = kwargs.get('user_id')
    project = _get_project(project_id, user_id, check_write=True)
    project.remove_from_cache()
    db.DBSession.delete(project)
    db.DBSession.flush()

    return 'OK'

@expose(legacy_defaults={'include_attributes': 'N'}, legacy_flags=('include_attributes',))
@required_perms("get_project")
def get_networks(project_id, include_data='N', include_attributes=True, **kwargs):
    """
        Get all networks in a project
        Returns an array of network objects.
    """
    log.info("Getting networks for project %s", project_id)
    user_id = kwargs.get('user_id')
    project = _get_project(project_id, user_id)

    rs = db.DBSession.query(Network.id, Network.status).filter(
        Network.project_id == project_id).all()

    networks = []
    for r in rs:
        if r.status != 'A':
            continue
        try:
            net = network.get_network(r.id, summary=True, include_data=include_data,
                                      include_attributes=include_attributes, **kwargs)
            log.info("Network %s retrieved", net.name)
            networks.append(net)
        except PermissionError:
            log.info("Not returning network %s as user %s does not have "
                     "permission to read it."%(r.id, user_id))

    return networks

@expose
@required_perms('get_project')
def get_network_project(network_id, **kwargs):
    """
        get the project that a network is in
    """

    net_proj = db.DBSession.query(Project)\
        .join(Network, Project.id == Network.project_id)\
        .filter(Network.id == network_id).first()

    if net_proj is None:
        raise HydraError("Network %s not found"% network_id)

    return net_proj

def _get_unique_project_name(new_project_name, recipient_user_id):
    """
        Ensure the name of a project about to be created does not clash with an
        existing project of the same user, as the combination of name, creator and
        status must be unique.
        args:
            new_project_name (str): The proposed name of the new project
            recipient_user_id (int): The ID of the user who will create (own) the project
        returns:
            (str): A name which is unique for this user
    """
    #check a project with this name doesn't already exist:
    project_with_name = db.DBSession.query(Project).filter(
        Project.name == new_project_name,
        Project.created_by == recipient_user_id).first()

    if project_with_name is None:
        return new_project_name

    now = datetime.now().strftime("%Y%m%d%H%M%S")

    if project_with_name.status == 'X':
        #The clashing project is deleted, so rename it and keep the requested name
        unique_project_name = f"{new_project_name} {now}"
        counter = 1
        while db.DBSession.query(Project).filter(
                Project.name == unique_project_name,
                Project.created_by == recipient_user_id).first() is not None:
            unique_project_name = f"{new_project_name} {now}-{counter}"
            counter += 1
        project_with_name.name = unique_project_name
        log.info("Updating an existing deleted project %s with new project name to avoid naming clash %s",
                 project_with_name.id, project_with_name.name)
        db.DBSession.flush()
        return new_project_name

    #If there is a naming clash, then add a timestamp to the name of the new project to make it unique for
    #this user.
    unique_project_name = f"{new_project_name} ({now})"

    #Cloning a project tree can create several projects within the same second, so
    #fall back to a counter if the timestamp alone isn't enough to make the name unique
    counter = 1
    while db.DBSession.query(Project).filter(
            Project.name == unique_project_name,
            Project.created_by == recipient_user_id).first() is not None:
        unique_project_name = f"{new_project_name} ({now}-{counter})"
        counter += 1

    return unique_project_name

def _clone_project(project_id,
    recipient_user_id,
    new_project_name,
    new_project_description,
    creator_is_owner,
    new_parent_id,
    include_child_projects,
    user_id,
    cloned_project_ids):
    """
        Clone a single project (its networks, attributes and, if requested, its
        sub-projects) into a new project owned by the recipient.
        args:
            new_parent_id (int): The ID of the project which the new project is a child of.
                None for the project at the top of the clone.
            cloned_project_ids (set): The IDs of the projects cloned so far in this request,
                used to protect against a loop in the project hierarchy.
        returns:
            (int): The ID of the newly created project
    """

    project = _get_project(project_id, user_id, check_write=True)

    cloned_project_ids.add(project_id)

    if new_project_name is None:
        if new_parent_id is None:
            cloning_user = db.DBSession.query(User).filter(User.id == user_id).one()
            new_project_name = project.name + ' Cloned By {}'.format(cloning_user.display_name)
        else:
            #sub-projects keep their own name, as they are identified by their position
            #in the hierarchy rather than by the user who cloned them
            new_project_name = project.name

    new_project_name = _get_unique_project_name(new_project_name, recipient_user_id)

    new_project = Project()
    new_project.name = new_project_name
    if new_project_description:
        new_project.description = new_project_description
    else:
        new_project.description = project.description

    new_project.appdata = project.appdata

    new_project.created_by = recipient_user_id

    new_project.parent_id = new_parent_id

    if recipient_user_id is not None and recipient_user_id != user_id:
        new_project.set_owner(recipient_user_id)

    if creator_is_owner is True:
        new_project.set_owner(user_id)

    db.DBSession.add(new_project)
    db.DBSession.flush()

    network_ids = db.DBSession.query(Network.id).filter(
                                        Network.project_id==project_id).all()

    for n in network_ids:
        network.clone_network(n.id,
                              recipient_user_id=recipient_user_id,
                              project_id=new_project.id,
                              user_id=user_id)

    project_attributes = db.DBSession.query(Attr).filter(Attr.project_id==project_id).all()

    for pa in project_attributes:
        newpa = Attr()
        newpa.name = pa.name
        newpa.dimension_id = pa.dimension_id
        newpa.description = pa.description
        newpa.project_id = new_project.id
        db.DBSession.add(newpa)

    db.DBSession.flush()

    if include_child_projects is True:
        child_project_ids = db.DBSession.query(Project.id).filter(
            Project.parent_id == project_id,
            Project.status == 'A').all()

        for child_project in child_project_ids:
            if child_project.id in cloned_project_ids:
                #Protect against a loop in the project hierarchy
                log.warning("Not cloning project %s again. It has already been cloned "
                            "as part of this request.", child_project.id)
                continue

            log.info("Cloning sub-project %s into new project %s",
                     child_project.id, new_project.id)

            _clone_project(child_project.id,
                           recipient_user_id,
                           None, #sub-projects keep their own name
                           None, #and their own description
                           creator_is_owner,
                           new_project.id,
                           include_child_projects,
                           user_id,
                           cloned_project_ids)

    return new_project.id

@expose
@required_perms('get_project', 'add_project')
def clone_project(project_id,
    recipient_user_id=None,
    new_project_name=None,
    new_project_description=None,
    creator_is_owner=False,
    include_child_projects=True,
    **kwargs):
    """
        Create an exact clone of the specified project for the specified user.
        args:
            recipient_user_id (int): The ID of the user who will be granted ownership of the project after cloning.
                If None, ownership will be granted to the requesting user.
            new_project_name (str): The name of the cloned project. If None, then the project's name will be postfixed with ('Cloned by XXX')
            new_project_description (str): The description of the cloned project.
                If None, the current project's description will be used.
            creator_is_owner (Bool) : The user who creates the network isn't added as an owner
                (won't have an entry in tNetworkOwner and therefore won't see the network in 'get_project')
            include_child_projects (Bool): Clone the sub-projects of this project (and their
                sub-projects) into the new project, keeping the structure of the project tree.
                The new name and description apply only to the project at the top of the tree.
        returns:
            (int): The ID of the newly created project
    """

    user_id = kwargs['user_id']

    log.info("Creating a new project for cloned network")

    project = _get_project(project_id, user_id, check_write=True)

    if recipient_user_id is None:
        recipient_user_id = user_id

    #verify the recipient exists before cloning anything
    db.DBSession.query(User).filter(User.id == recipient_user_id).one()

    if recipient_user_id != user_id:
        #The share check is done on the project at the top of the tree. Its sub-projects
        #are shared by virtue of being within it.
        project.check_share_permission(user_id)

    new_project_id = _clone_project(project_id,
                                    recipient_user_id,
                                    new_project_name,
                                    new_project_description,
                                    creator_is_owner,
                                    None, #the cloned project is at the top of the new tree
                                    include_child_projects,
                                    user_id,
                                    set())

    #The recipient has a new project tree, so their cached view of it is out of date
    Project.clear_cache(recipient_user_id)

    return new_project_id

@expose
def get_project_hierarchy(project_id, **kwargs):
    """
        Return a list of project JSONObjects which represent the links in the chain up to the root project
        [project_j, parent_j, parent_parent_j ...etc]
        If the project has no parent, return [project_j]
    """
    user_id = kwargs.get('user_id')
    hierarchy = _get_project(project_id, user_id).get_hierarchy(user_id)
    return hierarchy
