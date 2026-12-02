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

import copy
import datetime
import json
import logging
import sys

import pandas as pd
from collections import namedtuple
from decimal import Decimal

from sqlalchemy import func, null, and_, or_, not_, distinct
from sqlalchemy.orm import aliased, make_transient, joinedload
from sqlalchemy.orm.exc import NoResultFound
from sqlalchemy.sql.expression import literal_column, case

from .objects import JSONObject, Dataset as JSONDataset
from .. import db
from .. import config
from ..db.model.base import _is_admin
from ..db.model import Dataset, Metadata, DatasetOwner, DatasetCollection,\
        DatasetCollectionItem, ResourceScenario, ResourceAttr, TypeAttr
from ..exceptions import HydraError, PermissionError, ResourceNotFoundError
from ..util import generate_data_hash
from ..util.hydra_dateutil import get_datetime
from ..util.permissions import required_role

from hydra_base.lib.storage import (
    MongoStorageAdapter,
    HdfStorageAdapter
)
from ..api.registry import expose


global FORMAT
FORMAT = "%Y-%m-%d %H:%M:%S.%f"
global qry_in_threshold
qry_in_threshold = 999
#"2013-08-13T15:55:43.468886Z"

current_module = sys.modules[__name__]
NS = "soap_server.hydra_complexmodels"

log = logging.getLogger(__name__)

def _can_see_hidden_data(user_id):
    """
        SQL condition for 'this user may read the content of a hidden dataset': the creator, or an
        owner with view access. Administrators get no implicit access here (the hidden value was
        already masked from them by get_dataset).
        The query it is used in must outer join DatasetOwner on this user's id.
        Written so that NULL columns give False, never NULL.
    """
    return or_(and_(Dataset.created_by.isnot(None), Dataset.created_by == user_id),
               and_(DatasetOwner.user_id.isnot(None), DatasetOwner.view == 'Y'))

@expose
def get_dataset(dataset_id,**kwargs):
    """
        Get a single dataset, by ID
    """

    user_id = int(kwargs.get('user_id'))

    if dataset_id is None:
        return None
    try:
        dataset_rs = db.DBSession.query(Dataset.id,
                Dataset.type,
                Dataset.unit_id,
                Dataset.name,
                Dataset.hidden,
                Dataset.cr_date,
                Dataset.created_by,
                DatasetOwner.user_id,
                null().label('metadata'),
                case((and_(Dataset.hidden=='Y', not_(_can_see_hidden_data(user_id))), None),
                        else_=Dataset.value).label('value'),
                _can_see_hidden_data(user_id).label('can_see')).filter(
                Dataset.id==dataset_id).outerjoin(DatasetOwner,
                                    and_(DatasetOwner.dataset_id==Dataset.id,
                                    DatasetOwner.user_id==user_id)).one()

        rs_dict = dataset_rs._asdict()
        can_see = bool(rs_dict.pop('can_see'))

        #convert the value row into a string as it is returned as a binary

        if dataset_rs.value is not None:
            rs_dict['value'] = str(dataset_rs.value)

        if dataset_rs.hidden == 'N' or can_see:
            metadata = db.DBSession.query(Metadata).filter(Metadata.dataset_id==dataset_id).all()
            rs_dict['metadata'] = metadata
        else:
            rs_dict['metadata'] = []

    except NoResultFound:
        raise HydraError("Dataset %s does not exist."%(dataset_id))

    dataset = JSONDataset(rs_dict)

    #JSONObject turns digit-only strings into numbers, which is wrong for a dataset
    #value (a descriptor '007' is not 7). Restore the stored text, then let the
    #dataset's own type cast and validate it.
    if rs_dict.get('value') is not None and dataset.type is not None:
        dataset.value = rs_dict['value']  #Dataset stores text as given
        try:
            dataset.value = dataset.parse_value()
        except Exception:
            log.warning("Dataset %s: value does not parse as %s; returning it as stored",
                        dataset_id, dataset.type)

    return dataset

@expose
def clone_dataset(dataset_id,**kwargs):
    """
        Get a single dataset, by ID
    """

    user_id = int(kwargs.get('user_id'))

    if dataset_id is None:
        return None

    dataset = db.DBSession.query(Dataset).filter(
            Dataset.id==dataset_id).options(joinedload(Dataset.metadata)).first()

    if dataset is None:
        raise HydraError("Dataset %s does not exist."%(dataset_id))

    if dataset is not None and dataset.created_by != user_id:
        owner = db.DBSession.query(DatasetOwner).filter(
                                DatasetOwner.dataset_id==Dataset.id,
                                DatasetOwner.user_id==user_id).first()
        if owner is None:
            raise PermissionError("User %s is not an owner of dataset %s and therefore cannot clone it."%(user_id, dataset_id))

    db.DBSession.expunge(dataset)

    make_transient(dataset)

    dataset.name = dataset.name + "(Clone)"
    dataset.id = None
    dataset.cr_date = None

    #Try to avoid duplicate metadata entries if the entry has been cloned previously
    for m in dataset.metadata:
        if m.key in ("clone_of", "cloned_by"):
            del(m)

    cloned_meta = Metadata()
    cloned_meta.key = "clone_of"
    cloned_meta.value  = str(dataset_id)
    dataset.metadata.append(cloned_meta)
    cloned_meta = Metadata()
    cloned_meta.key = "cloned_by"
    cloned_meta.value  = str(user_id)
    dataset.metadata.append(cloned_meta)

    dataset.set_hash()
    db.DBSession.add(dataset)
    db.DBSession.flush()

    cloned_dataset = db.DBSession.query(Dataset).filter(
            Dataset.id==dataset.id).first()

    return cloned_dataset

@expose
def get_datasets(dataset_ids,**kwargs):
    """
        Get a single dataset, by ID
    """

    user_id = int(kwargs.get('user_id'))
    datasets = []
    if len(dataset_ids) == 0:
        return []
    try:
        dataset_rs = db.DBSession.query(Dataset.id,
                Dataset.type,
                Dataset.unit_id,
                Dataset.name,
                Dataset.hidden,
                Dataset.cr_date,
                Dataset.created_by,
                DatasetOwner.user_id,
                null().label('metadata'),
                case((and_(Dataset.hidden=='Y', not_(_can_see_hidden_data(user_id))), None),
                        else_=Dataset.value).label('value'),
                _can_see_hidden_data(user_id).label('can_see')).filter(
                Dataset.id.in_(dataset_ids)).outerjoin(DatasetOwner,
                                    and_(DatasetOwner.dataset_id==Dataset.id,
                                    DatasetOwner.user_id==user_id)).all()

        #convert the value row into a string as it is returned as a binary
        for dataset_row in dataset_rs:
            dataset_dict = dataset_row._asdict()
            can_see = bool(dataset_dict.pop('can_see'))

            if dataset_row.value is not None:
                dataset_dict['value'] = str(dataset_row.value)

            if dataset_row.hidden == 'N' or can_see:
                metadata = db.DBSession.query(Metadata).filter(Metadata.dataset_id == dataset_row.id).all()
                dataset_dict['metadata'] = metadata
            else:
                dataset_dict['metadata'] = []

            datasets.append(namedtuple('Dataset', dataset_dict.keys())(**dataset_dict))


    except NoResultFound:
        raise ResourceNotFoundError("Datasets not found.")

    return datasets



#The old server called this with 'name' and 'metadata_name'.
@expose(legacy_params={'name': 'dataset_name', 'metadata_name': 'metadata_key'},
        unsupported=('dimension', 'unit'))
def search_datasets(dataset_id=None,
                dataset_name=None,
                collection_name=None,
                data_type=None,
                unit_id=None,
                scenario_id=None,
                metadata_key=None,
                metadata_val=None,
                attr_id = None,
                type_id = None,
                unconnected = None,
                inc_metadata='N',
                inc_val = 'N',
                page_start = 0,
                page_size   = 2000,
                **kwargs):
    """
        Get multiple datasets, based on several
        filters. If all filters are set to None, all
        datasets in the DB (that the user is allowe to see)
        will be returned.
    """


    log.info("Searching datasets: \ndatset_id: %s,\n"
                                  "datset_name: %s,\n"
                                  "collection_name: %s,\n"
                                  "data_type: %s,\n"
                                  "unit_id: %s,\n"
                                  "scenario_id: %s,\n"
                                  "metadata_key: %s,\n"
                                  "metadata_val: %s,\n"
                                  "attr_id: %s,\n"
                                  "type_id: %s,\n"
                                  "unconnected: %s,\n"
                                  "inc_metadata: %s,\n"
                                  "inc_val: %s,\n"
                                  "page_start: %s,\n"
                                  "page_size: %s" % (dataset_id,
                dataset_name,
                collection_name,
                data_type,
                unit_id,
                scenario_id,
                metadata_key,
                metadata_val,
                attr_id,
                type_id,
                unconnected,
                inc_metadata,
                inc_val,
                page_start,
                page_size))

    if page_size is None:
        page_size = int(config.get('SEARCH', 'page_size', 2000))

    user_id = int(kwargs.get('user_id'))

    dataset_qry = db.DBSession.query(Dataset.id,
            Dataset.type,
            Dataset.unit_id,
            Dataset.name,
            Dataset.hidden,
            Dataset.cr_date,
            Dataset.created_by,
            DatasetOwner.user_id,
            null().label('metadata'),
            Dataset.value
    )

    #Dataset ID is unique, so there's no point using the other filters.
    #Only use other filters if the datset ID is not specified.
    if dataset_id is not None:
        dataset_qry = dataset_qry.filter(
            Dataset.id==dataset_id)

    else:
        if dataset_name is not None:
            dataset_qry = dataset_qry.filter(
                func.lower(Dataset.name).like("%%%s%%"%dataset_name.lower())
            )
        if collection_name is not None:
            dc = aliased(DatasetCollection)
            dci = aliased(DatasetCollectionItem)
            dataset_qry = dataset_qry.join(dc,
                        func.lower(dc.name).like("%%%s%%"%collection_name.lower())
                        ).join(dci,and_(
                            dci.collection_id == dc.id,
                            dci.dataset_id == Dataset.id))

        if data_type is not None:
            dataset_qry = dataset_qry.filter(
                func.lower(Dataset.type) == data_type.lower())

        #null is a valid unit, so we need a way for the searcher
        #to specify that they want to search for datasets with a null unit
        #rather than ignoring the unit. We use 'null' to do this.

        if unit_id is not None:
            dataset_qry = dataset_qry.filter(
                Dataset.unit_id == unit_id)

        #Each of the following filters needs the resource scenario table, so
        #each gets its own alias. Joining the table itself more than once makes
        #the query ambiguous when filters are combined.
        if scenario_id is not None:
            scenario_rs = aliased(ResourceScenario)
            dataset_qry = dataset_qry.join(scenario_rs,
                                and_(scenario_rs.dataset_id == Dataset.id,
                                scenario_rs.scenario_id == scenario_id))

        if attr_id is not None:
            attr_rs = aliased(ResourceScenario)
            attr_ra = aliased(ResourceAttr)
            dataset_qry = dataset_qry.join(
                attr_rs, attr_rs.dataset_id == Dataset.id).join(
                attr_ra, and_(attr_ra.id == attr_rs.resource_attr_id,
                              attr_ra.attr_id == attr_id))

        if type_id is not None:
            type_rs = aliased(ResourceScenario)
            type_ra = aliased(ResourceAttr)
            type_ta = aliased(TypeAttr)
            dataset_qry = dataset_qry.join(
                type_rs, type_rs.dataset_id == Dataset.id).join(
                type_ra, type_ra.id == type_rs.resource_attr_id).join(
                type_ta, and_(type_ta.attr_id == type_ra.attr_id,
                              type_ta.type_id == type_id))

        if unconnected == 'Y':
            stmt = db.DBSession.query(distinct(ResourceScenario.dataset_id).label('dataset_id'),
                                literal_column("0").label('col')).subquery()
            dataset_qry = dataset_qry.outerjoin(
                stmt, stmt.c.dataset_id == Dataset.id)
            dataset_qry = dataset_qry.filter(stmt.c.col == None)
        elif unconnected == 'N':
            #The dataset has to be connected to something
            stmt = db.DBSession.query(distinct(ResourceScenario.dataset_id).label('dataset_id'),
                                literal_column("0").label('col')).subquery()
            dataset_qry = dataset_qry.join(
                stmt, stmt.c.dataset_id == Dataset.id)
        if metadata_key is not None and metadata_val is not None:
            dataset_qry = dataset_qry.join(Metadata,
                                and_(Metadata.dataset_id == Dataset.id,
                                func.lower(Metadata.key).like("%%%s%%"%metadata_key.lower()),
                                func.lower(Metadata.value).like("%%%s%%"%metadata_val.lower())))
        elif metadata_key is not None and metadata_val is None:
            dataset_qry = dataset_qry.join(Metadata,
                                and_(Metadata.dataset_id == Dataset.id,
                                func.lower(Metadata.key).like("%%%s%%"%metadata_key.lower())))
        elif metadata_key is None and metadata_val is not None:
            dataset_qry = dataset_qry.join(Metadata,
                                and_(Metadata.dataset_id == Dataset.id,
                                func.lower(Metadata.value).like("%%%s%%"%metadata_val.lower())))

    #All datasets must be joined on dataset owner so only datasets that the
    #user can see are retrieved.
    dataset_qry = dataset_qry.outerjoin(DatasetOwner,
                                and_(DatasetOwner.dataset_id==Dataset.id,
                                DatasetOwner.user_id==user_id))

    dataset_qry = dataset_qry.filter(or_(Dataset.hidden=='N', _can_see_hidden_data(user_id)))

    log.info(str(dataset_qry))

    datasets = dataset_qry.all()

    log.info("Retrieved %s datasets", len(datasets))

    #page the datasets:
    if page_start + page_size > len(datasets):
        page_end = None
    else:
        page_end = page_start + page_size

    datasets = datasets[page_start:page_end]

    log.info("Datasets paged from result %s to %s", page_start, page_end)

    datasets_to_return = []
    for dataset_row in datasets:

        dataset_dict = dataset_row._asdict()



        if inc_val == 'N':
            dataset_dict['value'] = None
        else:
            #convert the value row into a string as it is returned as a binary
            if dataset_row.value is not None:
                dataset_dict['value'] = str(dataset_row.value)

        if inc_metadata=='Y':
            metadata = db.DBSession.query(Metadata).filter(Metadata.dataset_id==dataset_row.id).all()
            dataset_dict['metadata'] = metadata
        else:
            dataset_dict['metadata'] = []

        dataset = namedtuple('Dataset', dataset_dict.keys())(**dataset_dict)

        datasets_to_return.append(dataset)

    return datasets_to_return

@expose(
        legacy_params={'id': 'dataset_id', 'datatype': 'data_type', 'value': 'val'})
def update_dataset(dataset_id, name, data_type, val, unit_id, metadata={}, flush=True, **kwargs):
    """
        Update an existing dataset
    """

    if dataset_id is None:
        raise HydraError("Dataset must have an ID to be updated.")

    user_id = kwargs.get('user_id')

    dataset = db.DBSession.query(Dataset).filter(Dataset.id==dataset_id).one()
    #This dataset been seen before, so it may be attached
    #to other scenarios, which may be locked. If they are locked, we must
    #not change their data, so new data must be created for the unlocked scenarios
    locked_scenarios = []
    unlocked_scenarios = []
    for dataset_rs in dataset.resourcescenarios:
        if dataset_rs.scenario.locked == 'Y':
            locked_scenarios.append(dataset_rs)
        else:
            unlocked_scenarios.append(dataset_rs)

    #Are any of these scenarios locked?
    if len(locked_scenarios) > 0:
        #If so, create a new dataset and assign to all unlocked datasets.
        dataset = add_dataset(data_type,
                                val,
                                unit_id,
                                metadata=metadata,
                                name=name,
                                user_id=kwargs['user_id'])
        for unlocked_rs in unlocked_scenarios:
            unlocked_rs.dataset = dataset

    else:

        dataset.type  = data_type
        dataset.value = val
        dataset.set_metadata(metadata)

        dataset.unit_id = unit_id
        dataset.name  = name
        dataset.created_by = kwargs['user_id']
        dataset.hash  = dataset.set_hash()

        #Is there a dataset in the DB already which is identical to the updated dataset?
        existing_dataset = db.DBSession.query(Dataset).filter(Dataset.hash==dataset.hash, Dataset.id != dataset.id).first()
        if existing_dataset is not None and existing_dataset.check_read_permission(user_id, do_raise=False) is True:
            log.warning("An identical dataset %s has been found to dataset %s."
                     " Deleting dataset and returning dataset %s",
                     existing_dataset.id, dataset.id, existing_dataset.id)
            db.DBSession.delete(dataset)
            dataset = existing_dataset
    if flush==True:
        db.DBSession.flush()

    return dataset


@expose(legacy_params={'datatype': 'data_type', 'value': 'val'}, unsupported=['pending_cache'])  #pending_cache is internal
def add_dataset(data_type, val, unit_id=None, metadata={}, name="", user_id=None, flush=False,
                 pending_cache=None):
    """
        Data can exist without scenarios. This is the mechanism whereby
        single pieces of data can be added without doing it through a scenario.

        A typical use of this would be for setting default values on types.

        pending_cache (dict, optional): a hash -> Dataset map shared across several
            add_dataset() calls within the same request/transaction (e.g. by
            bulk_update_resourcedata). DBSession runs with autoflush=False (see
            db/__init__.py), so a Dataset added by an earlier call in this same
            batch is NOT visible yet to the Dataset.hash query below -- two new
            datasets whose *values* are equal, even when their raw/pre-parse
            representations differed, would otherwise both reach flush() and
            collide on tDataset's UNIQUE(hash) constraint. Passing the same dict
            into every add_dataset() call of a batch closes that gap: it is
            keyed by each dataset's real, post-set_hash() hash, so it catches
            batch-internal duplicates regardless of how their hash was estimated
            upstream.
    """

    d = Dataset()

    d.type  = data_type
    d.value = val
    d.set_metadata(metadata)

    d.unit_id  = unit_id
    d.name  = name
    d.created_by = user_id
    d.hash  = d.set_hash()

    pending_match = pending_cache.get(d.hash) if pending_cache is not None else None
    if pending_match is not None:
        if pending_match.check_read_permission(user_id, do_raise=False) is True:
            d = pending_match
        else:
            d.hash = d.set_unique_hash(metadata)
            db.DBSession.add(d)
    else:
        try:
            existing_dataset = db.DBSession.query(Dataset).filter(Dataset.hash==d.hash).one()
            if existing_dataset.check_read_permission(user_id, do_raise=False) is True:
                d = existing_dataset
            else:
                #Can't reuse the existing dataset (no read permission) and can't keep
                #this hash either -- tDataset.hash has a UNIQUE constraint, so leaving
                #it as-is would raise IntegrityError on flush. set_unique_hash() salts
                #the hash computation only, it does not touch this dataset's real
                #(persisted) metadata.
                d.hash = d.set_unique_hash(metadata)
                db.DBSession.add(d)
        except NoResultFound:
            db.DBSession.add(d)

    if pending_cache is not None:
        pending_cache[d.hash] = d

    if flush == True:
        db.DBSession.flush()
    return d

@expose(legacy_params={'bulk_data': 'data'})
def bulk_insert_data(data, **kwargs):
    datasets = _bulk_insert_data(data, user_id=kwargs.get('user_id'), source=kwargs.get('app_name'))
    #This line exists to make the db.DBSession 'dirty',
    #thereby telling it to flush the bulk insert.
    datasets[0].name = datasets[0].name

    db.DBSession.flush()

    return datasets

def _make_new_dataset(dataset_dict):
    #If the user is not allowed to use the existing dataset, a new
    #one must be created. This means a unique hash must be created
    #To create a unique hash, add a unique piece of metadata.
    new_dataset = copy.deepcopy(dataset_dict)
    new_dataset['metadata']['created_at'] = datetime.datetime.now()
    new_hash = generate_data_hash(new_dataset)
    new_dataset['hash'] = new_hash

    return new_dataset

def _bulk_insert_data(bulk_data, user_id=None, source=None):
    """
        Insert lots of datasets at once to reduce the number of DB interactions.
        user_id indicates the user adding the data
        source indicates the name of the app adding the data
        both user_id and source are added as metadata
    """
    get_timing = lambda x: datetime.datetime.now() - x
    start_time=datetime.datetime.now()
    new_data = _process_incoming_data(bulk_data, user_id, source)
    log.info("Incoming data processed in %s", (get_timing(start_time)))

    existing_data = _get_existing_data(new_data.keys())

    log.info("Existing data retrieved.")

    #The list of dataset IDS to be returned.
    hash_id_map = {}
    new_datasets = []
    metadata         = {}
    #This is what gets returned.
    for d in bulk_data:

        #limit the name to 200
        d.name = d.name[0:200]

        dataset_dict = new_data[d.hash]
        current_hash = d.hash

        #if this piece of data is already in the DB, then
        #there is no need to insert it!
        if existing_data.get(current_hash) is not None:

            dataset = existing_data.get(current_hash)

            #Is this user allowed to use this dataset?
            #TODO is this too slow?
            if dataset.check_read_permission(user_id, do_raise=False) == False:
                new_dataset = _make_new_dataset(dataset_dict)
                new_datasets.append(new_dataset)
                metadata[new_dataset['hash']] = dataset_dict['metadata']
            else:
                hash_id_map[current_hash] = dataset

        elif current_hash in hash_id_map:
            new_datasets.append(dataset_dict)
        else:
            #set a placeholder for a dataset_id we don't know yet.
            #The placeholder is the hash, which is unique to this object and
            #therefore easily identifiable.
            new_datasets.append(dataset_dict)
            hash_id_map[current_hash] = dataset_dict
            metadata[current_hash] = dataset_dict['metadata']

    log.info("Isolating new data %s", get_timing(start_time))
    #Isolate only the new datasets and insert them
    new_data_for_insert = []
    #keep track of the datasets that are to be inserted to avoid duplicate
    #inserts
    new_data_hashes = []
    for d in new_datasets:
        if d['hash'] not in new_data_hashes:
            d['name'] = d['name'][0:200]
            new_data_for_insert.append(d)
            new_data_hashes.append(d['hash'])

    """
    Identify datasets whose size exceeds the external storage threshold,
    add these to external storage rather than the main db, and replace
    the dataset.value of these with a reference to the external ObjectId.
    Update the metadata to indicate the storage location.
    Note that it isn't necessary to update the hashes calculated above,
    index positions are preserved so these still act as unique identifiers
    for datasets and metadata.
    """
    mongo = MongoStorageAdapter()
    mongo_config = mongo.get_mongo_config()
    threshold_sz = mongo_config["threshold"]
    mongo_location_token = mongo_config["direct_location_token"]
    loc_key = mongo_config["value_location_key"]
    mongo_data = {}

    for idx, ds in enumerate(new_data_for_insert):
        ds_size = len(ds["value"])
        if ds_size > threshold_sz:
            mongo_data[idx] = ds["value"]
            ds_metadata = metadata[ds["hash"]]
            ds_metadata[loc_key] = mongo_location_token

    if mongo_data:
        inserted = mongo.bulk_insert_values(list(mongo_data.values()))
        for idx, key in enumerate(mongo_data):
            new_data_for_insert[key]["value"] = str(inserted.inserted_ids[idx])  # Replace ds.values with _id ref

    if len(new_data_for_insert) > 0:
        #Two concurrent imports can independently compute a dataset with the
        #same content (and therefore the same hash) and both find it missing
        #from the existing-data lookup above before either has committed.
        #Insert-ignore rather than a plain insert so a hash that lands here
        #as a duplicate is skipped instead of aborting the whole batch with
        #an IntegrityError; the hash is re-queried below regardless of which
        #concurrent transaction actually won the insert.
        log.info("Inserting new data %s", get_timing(start_time))

        #Insert by column name, as bulk_insert_ignore needs: the rows also carry
        #the dataset's metadata, which is inserted separately below.
        dataset_cols = set(c.name for c in Dataset.__table__.columns)
        rows = [{k: v for k, v in d.items() if k in dataset_cols} for d in new_data_for_insert]
        db.bulk_insert_ignore(Dataset.__table__, rows)
        log.info("New data Inserted %s", get_timing(start_time))

        new_data = _get_existing_data(new_data_hashes)
        log.info("New data retrieved %s", get_timing(start_time))

        for k, v in new_data.items():
            hash_id_map[k] = v

        _insert_metadata(metadata, hash_id_map)
        log.info("Metadata inserted %s", get_timing(start_time))

    returned_ids = []
    for d in bulk_data:
        returned_ids.append(hash_id_map[d.hash])

    log.info("Done bulk inserting data. %s datasets", len(returned_ids))

    return returned_ids

def _insert_metadata(metadata_hash_dict, dataset_id_hash_dict):
    if metadata_hash_dict is None or len(metadata_hash_dict) == 0:
        return

    metadata_list = []
    for _hash, _metadata_dict in metadata_hash_dict.items():
        for k, v in _metadata_dict.items():
            metadata = {}
            metadata['key']  = str(k)
            metadata['value']  = str(v)
            metadata['dataset_id']      = dataset_id_hash_dict[_hash].id
            metadata_list.append(metadata)

    #A dataset another concurrent import inserted first already has this
    #metadata (the hash covers it), so skip the rows that are already there.
    db.bulk_insert_ignore(Metadata.__table__, metadata_list)

def _process_incoming_data(data, user_id=None, source=None):

    datasets = {}
    for d in data:
        val = d.parse_value()

        if val is None:
            log.info("Cannot parse data (dataset_id=%s). "
                         "Value not available.",d.id)
            continue

        data_dict = {
            'type': d.type,
            'name': d.name,
            'unit_id': d.unit_id,
            'created_by': user_id,
        }

        data_dict['value'] = val

        if d.metadata is not None:
            if isinstance(d.metadata, dict):
                metadata_dict= d.metadata
            else:
                metadata_dict = json.loads(d.metadata)
        else:
            metadata_dict={}

        metadata_keys = [k.lower() for k in metadata_dict]
        if user_id is not None and 'user_id' not in metadata_keys:
            metadata_dict[u'user_id'] = str(user_id)
        if source is not None and 'source' not in metadata_keys:
            metadata_dict[u'source'] = str(source)

        data_dict['metadata'] = metadata_dict

        d.hash = generate_data_hash(data_dict)

        data_dict['hash'] = d.hash
        datasets[d.hash] = data_dict

    return datasets


@expose
def get_metadata(dataset_ids, **kwargs):
    return _get_metadata(dataset_ids)


def _get_metadata(dataset_ids):
    """
        Get all the metadata for a given list of datasets
    """
    metadata = []
    if len(dataset_ids) == 0:
        return []
    if len(dataset_ids) > qry_in_threshold:
        idx = 0
        extent = qry_in_threshold
        while idx < len(dataset_ids):
            log.info("Querying %s metadatas", len(dataset_ids[idx:extent]))
            rs = db.DBSession.query(Metadata).filter(Metadata.dataset_id.in_(dataset_ids[idx:extent])).all()
            metadata.extend(rs)
            idx = idx + qry_in_threshold

            if idx + qry_in_threshold > len(dataset_ids):
                extent = len(dataset_ids)
            else:
                extent = extent +qry_in_threshold
    else:
        metadata_qry = db.DBSession.query(Metadata).filter(Metadata.dataset_id.in_(dataset_ids))
        for m in metadata_qry:
            metadata.append(m)

    return metadata

def _get_existing_data(hashes):

    str_hashes = [str(h) for h in hashes]

    hash_dict = {}

    datasets = []
    if len(str_hashes) > qry_in_threshold:
        idx = 0
        extent =qry_in_threshold
        while idx < len(str_hashes):
            log.info("Querying %s datasets", len(str_hashes[idx:extent]))
            rs = db.DBSession.query(Dataset).filter(Dataset.hash.in_(str_hashes[idx:extent])).all()
            datasets.extend(rs)
            idx = idx + qry_in_threshold

            if idx + qry_in_threshold > len(str_hashes):
                extent = len(str_hashes)
            else:
                extent = extent + qry_in_threshold
    else:
        datasets = db.DBSession.query(Dataset).filter(Dataset.hash.in_(str_hashes))


    for r in datasets:
        hash_dict[r.hash] = r

    log.info("Retrieved %s datasets", len(hash_dict))

    return hash_dict

def _get_datasets(dataset_ids):
    """
        Get all the datasets in a list of dataset IDS. This must be done in chunks of 999,
        as sqlite can only handle 'in' with < 1000 elements.
    """

    dataset_dict = {}

    datasets = []
    if len(dataset_ids) > qry_in_threshold:
        idx = 0
        extent =qry_in_threshold
        while idx < len(dataset_ids):
            log.info("Querying %s datasets", len(dataset_ids[idx:extent]))
            rs = db.DBSession.query(Dataset).filter(Dataset.id.in_(dataset_ids[idx:extent])).all()
            datasets.extend(rs)
            idx = idx + qry_in_threshold

            if idx + qry_in_threshold > len(dataset_ids):
                extent = len(dataset_ids)
            else:
                extent = extent + qry_in_threshold
    else:
        datasets = db.DBSession.query(Dataset).filter(Dataset.id.in_(dataset_ids))


    for r in datasets:
        dataset_dict[r.id] = r

    log.info("Retrieved %s datasets", len(dataset_dict))

    return dataset_dict

@expose
def get_all_dataset_collections(**kwargs):
    all_collections = db.DBSession.query(DatasetCollection).all()

    return all_collections

def _get_collection(collection_id):
    """
        Get a dataset collection by ID
        :param collection ID
    """
    try:
        collection = db.DBSession.query(DatasetCollection).filter(DatasetCollection.id==collection_id).one()
        return collection
    except NoResultFound:
        raise ResourceNotFoundError("No dataset collection found with id %s"%collection_id)

def _get_collection_item(collection_id, dataset_id):
    """
        Get a single dataset collection entry by collection ID and dataset ID
        :param collection ID
        :param dataset ID
    """
    collection_item = db.DBSession.query(DatasetCollectionItem).\
            filter(DatasetCollectionItem.collection_id==collection_id,
                   DatasetCollectionItem.dataset_id==dataset_id).first()
    return collection_item

@expose
def add_dataset_to_collection(dataset_id, collection_id, **kwargs):
    """
        Add a single dataset to a dataset collection.
    """
    collection_i = _get_collection(collection_id)
    collection_item = _get_collection_item(collection_id, dataset_id)
    if collection_item is not None:
        raise HydraError("Dataset Collection %s already contains dataset %s", collection_id, dataset_id)

    new_item = DatasetCollectionItem()
    new_item.dataset_id=dataset_id
    new_item.collection_id=collection_id

    collection_i.items.append(new_item)

    db.DBSession.flush()

    return 'OK'


@expose
def add_datasets_to_collection(dataset_ids, collection_id, **kwargs):
    """
        Add multiple datasets to a dataset collection.
    """
    collection_i = _get_collection(collection_id)

    for dataset_id in dataset_ids:
        collection_item = _get_collection_item(collection_id, dataset_id)
        if collection_item is not None:
            raise HydraError("Dataset Collection %s already contains dataset %s", collection_id, dataset_id)

        new_item = DatasetCollectionItem()
        new_item.dataset_id=dataset_id
        new_item.collection_id=collection_id

        collection_i.items.append(new_item)

    db.DBSession.flush()
    return 'OK'

@expose
def remove_dataset_from_collection(dataset_id, collection_id, **kwargs):
    """
        Add a single dataset to a dataset collection.
    """
    collection_i = _get_collection(collection_id)
    collection_item = _get_collection_item(collection_id, dataset_id)
    if collection_item is None:
        raise HydraError("Dataset %s is not in collection %s.",
                                                    dataset_id,
                                                    collection_id)
    db.DBSession.delete(collection_item)
    db.DBSession.flush()

    db.DBSession.expunge_all()

    return 'OK'


@expose
def check_dataset_in_collection(dataset_id, collection_id, **kwargs):
    """
        Check whether a dataset is contained inside a collection
        :param dataset ID
        :param collection ID
        :returns 'Y' or 'N'
    """

    _get_collection(collection_id)
    collection_item = _get_collection_item(collection_id, dataset_id)
    if collection_item is None:
        return 'N'
    else:
        return 'Y'



@expose
def get_dataset_collection(collection_id,**kwargs):
    try:
        collection = db.DBSession.query(DatasetCollection).filter(DatasetCollection.id==collection_id).one()
    except NoResultFound:
        raise ResourceNotFoundError("No dataset collection found with id %s"%collection_id)
    #lazy load items
    collection.items
    return collection

@expose
def get_dataset_collection_by_name(collection_name,**kwargs):
    try:
        collection = db.DBSession.query(DatasetCollection).filter(DatasetCollection.name==collection_name).one()
    except NoResultFound:
        raise ResourceNotFoundError("No dataset collection found with name %s"%collection_name)
    #lazy load items
    collection.items
    return collection

@expose
def add_dataset_collection(collection,**kwargs):

    coln_i = DatasetCollection(name=collection.name)

    for dataset_id in collection.dataset_ids:
        datasetitem = DatasetCollectionItem(dataset_id=dataset_id)
        coln_i.items.append(datasetitem)
    db.DBSession.add(coln_i)
    db.DBSession.flush()
    return coln_i

@expose
def delete_dataset_collection(collection_id,**kwargs):

    try:
        collection = db.DBSession.query(DatasetCollection).filter(DatasetCollection.id==collection_id).one()
    except NoResultFound:
        raise ResourceNotFoundError("No dataset collection found with id %s"%collection_id)

    db.DBSession.delete(collection)
    db.DBSession.flush()

@expose
def get_collections_like_name(collection_name,**kwargs):
    """
        Get all the datasets from the collection with the specified name
    """
    try:
        collections = db.DBSession.query(DatasetCollection).filter(
            DatasetCollection.name.like("%%%s%%"%collection_name.lower())).all()
    except NoResultFound:
        raise ResourceNotFoundError("No dataset collection found with name %s"%collection_name)
    #lazy load items
    [collection.items for collection in collections]
    return collections

@expose
def get_collection_datasets(collection_id,**kwargs):
    """
        Get all the datasets from the collection with the specified name
    """
    collection_datasets = db.DBSession.query(Dataset).filter(Dataset.id==DatasetCollectionItem.dataset_id,
                                        DatasetCollectionItem.collection_id==DatasetCollection.id,
                                        DatasetCollection.id==collection_id).all()
    return collection_datasets

@expose
def get_val_at_time(dataset_id, timestamps,**kwargs):
    """
    Given a timestamp (or list of timestamps) and some timeseries data,
    return the values appropriate to the requested times.

    If the timestamp is before the start of the timeseries data, return
    None If the timestamp is after the end of the timeseries data, return
    the last value.  """

    t = []
    for time in timestamps:
        t.append(get_datetime(time))
    dataset_i = db.DBSession.query(Dataset).filter(Dataset.id==dataset_id).one()
    #for time in t:
    #    data.append(td.get_val(timestamp=time))

    data = dataset_i.get_val(timestamp=t)
    if data is not None:
        dataset = JSONObject({'data': json.dumps(data)})
    else:
        dataset = JSONObject({'data': None})

    return dataset

@expose
def get_multiple_vals_at_time(dataset_ids, timestamps,**kwargs):
    """
    Given a timestamp (or list of timestamps) and a list of timeseries datasets,
    return the values appropriate to the requested times.

    If the timestamp is before the start of the timeseries data, return
    None If the timestamp is after the end of the timeseries data, return
    the last value.  """
    datasets = _get_datasets(dataset_ids)
    datetimes = []
    for time in timestamps:
        datetimes.append(get_datetime(time))

    return_vals = {}
    for dataset_i in datasets.values():
        data = dataset_i.get_val(timestamp=datetimes)
        ret_data = {}
        if type(data) is list:
            for i, t in enumerate(timestamps):
                ret_data[t] = data[i]
        return_vals['dataset_%s'%dataset_i.id] = ret_data

    return return_vals

@expose(legacy_defaults={'increment': 1})
def get_vals_between_times(dataset_id, start_time, end_time, timestep, increment, **kwargs):
    """
        Retrive data between two specified times within a timeseries. The times
        need not be specified in the timeseries. This function will 'fill in the blanks'.

        Two types of data retrieval can be done.

        If the timeseries is timestamp-based, then start_time and end_time
        must be datetimes and timestep must be specified (minutes, seconds etc).
        'increment' reflects the size of the timestep -- timestep = 'minutes' and increment = 2
        means 'every 2 minutes'.

        If the timeseries is float-based (relative), then start_time and end_time
        must be decimal values. timestep is ignored and 'increment' represents the increment
        to be used between the start and end.
        Ex: start_time = 1, end_time = 5, increment = 1 will get times at 1, 2, 3, 4, 5
    """

    try:
        server_start_time = get_datetime(start_time)
        server_end_time   = get_datetime(end_time)
        times = [server_start_time]

        next_time = server_start_time
        while next_time < server_end_time:
            if int(increment) == 0:
                raise HydraError("%s is not a valid increment for this search."%increment)
            next_time = next_time  + datetime.timedelta(**{timestep:int(increment)})
            times.append(next_time)
    except ValueError:
        try:
            server_start_time = Decimal(start_time)
            server_end_time   = Decimal(end_time)
            times = [float(server_start_time)]

            next_time = server_start_time
            while next_time < server_end_time:
                next_time = float(next_time) + increment
                times.append(next_time)
        except:
            raise HydraError("Unable to get times. Please check to and from times.")

    td = db.DBSession.query(Dataset).filter(Dataset.id==dataset_id).one()
    log.debug("Number of times to fetch: %s", len(times))

    data = td.get_val(timestamp=times)

    data_to_return = []
    if type(data) is list:
        for d in data:
            if d is not None:
                data_to_return.append(list(d))
    elif data is None:
        data_to_return = []
    else:
        data_to_return.append(data)

    dataset = JSONObject({'data' : json.dumps(data_to_return)})

    return dataset

@expose
def delete_dataset(dataset_id,**kwargs):
    """
        Removes a piece of data from the DB.
        CAUTION! Use with care, as this cannot be undone easily.
    """
    try:
        d = db.DBSession.query(Dataset).filter(Dataset.id==dataset_id).one()
    except NoResultFound:
        raise HydraError("Dataset %s does not exist."%dataset_id)

    dataset_rs = db.DBSession.query(ResourceScenario).filter(ResourceScenario.dataset_id==dataset_id).all()
    if len(dataset_rs) > 0:
        raise HydraError("Cannot delete %s. Dataset is used by one or more resource scenarios."%dataset_id)

    db.DBSession.delete(d)

    db.DBSession.flush()

    #Remove ORM references to children of this dataset (metadata, collection items)
    db.DBSession.expunge_all()

def read_json(json_string):
    pd.read_json(json_string)

def get_hdf_file_size(url, **kwargs):
    """
      Returns the size in bytes of the hdf file <url> argument
      Raises ValueError on bad url
    """
    hdf = HdfStorageAdapter()
    return hdf.file_size(url)

def get_hdf_series_info(url, groupname=None, columns=None, **kwargs):
    """
      Returns information about the series contained in the
      <columns> argument in the specified <groupname>

      Returns an object containing two keys:
        - index: an object of 'name', 'length', 'dtype' for
                 the index of the <group> arg
        - series: an array of objects, each containing 'name',
                  'length', 'dtype' for each column of the
                  <group> arg

      If <columns> is None or is an empty container (including a
      zero-length string), info on *all* series in the group
      <groupname> will be returned.

      If <columns> is a non-empty string, it is considered to
      represent a single column name.

      Raises ValueError on bad arguments.
    """
    hdf = HdfStorageAdapter()
    return hdf.get_series_info(url, groupname, columns)

def get_hdf_index_info(url, groupname, **kwargs):
    """
      Returns an object with keys...
        {name: str, length: int, dtype: str}
      ...which describes the index of the <groupname> argument.
    """
    hdf = HdfStorageAdapter()
    return hdf.get_index_info(url, groupname)

def get_hdf_index_range(url, groupname, start=0, end=None, **kwargs):
    """
      Returns index entries in the range [start,end) of the <groupname>
      argument.
    """
    hdf = HdfStorageAdapter()
    return hdf.get_index_range(url, groupname, start, end)

def get_hdf_group_info(url, groupname=None, **kwargs):
    """
      Returns an object containing two keys:
        - index: an object of 'name', 'length', 'dtype' for
                 the index of the <group> arg
        - series: an array of objects, each containing 'name',
                  'length', 'dtype' for each column of the
                  <group> arg
    """
    hdf = HdfStorageAdapter()
    return hdf.get_group_info(url, groupname)

def get_hdf_columns_as_dataframe(url, columns, groupname=None, start=None, end=None, **kwargs):
    """
      Returns the rows from <start> to <end> of series specified in
      columns=["col1", "col2", "col3, ...] in the hdf file <url> as
      the json representation of a Pandas DataFrame. This may then
      be read directly in a client with pandas.read_json().

      Keyword arguments:
        <groupname> if absent assume file contains a single group
        <start> start group row, 0 if absent
        <end> end group row, len(groupdata) if absent

      Raises ValueError on bad url, dataset name or bounds
    """
    hdf = HdfStorageAdapter()
    return hdf.get_columns_as_dataframe(url, groupname, columns, start, end)

def resolve_url_to_path(url, **kwargs):
    """
      Returns the path, either on a local filesystem or remote
      storage, to which the <url> arg resolves.
      Raises ValueError if the arg cannot be interpreted as a valid url
    """
    hdf = HdfStorageAdapter()
    return hdf.url_to_filestore_path(url)

def file_exists_at_url(url, **kwargs):
    """
      Return a boolean corresponding to the existence of a readable
      file at the <url> arg.
      Never raises, returns False for invalid args or no permission
    """
    hdf = HdfStorageAdapter()
    return hdf.file_exists_at_url(url)

def get_hdf_group_as_dataframe(url, **kwargs):
    """
      Return the entire table of series within an HDF group as a
      single dataframe.  Timeseries indices are represented in iso8601 format
      Keyword arguments:
        <groupname> if absent assume file contains a single group
        <start> start group row, 0 if absent
        <end> end group row, len(groupdata) if absent
    """
    hdf = HdfStorageAdapter()
    return hdf.get_columns_as_dataframe(url, columns=None, **kwargs)

def get_hdf_groups_as_dataframe(url, groupnames=None, columns=None, start=None, end=None, **kwargs):
        """
            Return one or more HDF groups as JSON-encoded dataframes from a single file
            access path.

            Arguments:
                url (str): HDF file URL/path.
                groupnames (Sequence[str] | str | None): Group names to read. If None,
                    all root groups are read.
                columns (Sequence[str] | str | dict[str, Sequence[str] | str] | None):
                    Column selection for each group. A sequence/string is applied to all
                    groups; a dict provides per-group column selections.
                start (int | None): Optional inclusive row start for each group.
                end (int | None): Optional exclusive row end for each group.
                **kwargs: Reserved for API compatibility.

            Returns:
                dict[str, str]: Mapping of ``groupname -> dataframe_json``.
        """
        hdf = HdfStorageAdapter()
        return hdf.get_groups_as_dataframes(url,
                                            groupnames=groupnames,
                                            columns=columns,
                                            start=start,
                                            end=end)

def get_hdf_groups(url, **kwargs):
    """
      Returns the root groups of an HDF file.
      These may subsequently be used as the <groupname> arg to
      `get_hdf_group_as_dataframe`
    """
    hdf = HdfStorageAdapter()
    return hdf.get_hdf_groups(url)

def get_hdf_group_columns(url, groupname, **kwargs):
    """
      Returns a list containing the names of series within
      the dataset of a specified group
    """
    hdf = HdfStorageAdapter()
    return hdf.get_group_columns(url, groupname)

@required_role("admin")
def retrieve_s3_file_to_local_storage(url, **kwargs):
    """
      Forces retrieval of the s3 file at <url> to Hydra's
      local filesystem.
      Future references to the original url may then be
      replaced with the <file_path> location returned
    """
    hdf = HdfStorageAdapter()
    file_path, file_size = hdf.retrieve_s3_file(url)
    return file_path, file_size

@required_role("admin")
def list_local_files(**kwargs):
    """
      Returns an object of filename: file_size mappings
      describing files in the HDF filestore
    """
    hdf = HdfStorageAdapter()
    return hdf.list_local_files()

@required_role("admin")
def purge_local_file(filename, **kwargs):
    """
      Removes a file from the HDF filestore.
      Returns the path of the deleted filename on
      success.
      Raises ValueError on failure.
    """
    hdf = HdfStorageAdapter()
    return hdf.purge_local_file(filename)
