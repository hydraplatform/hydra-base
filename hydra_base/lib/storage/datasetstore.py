"""
Dataset values kept in a datasets store: an S3 bucket of HDF5 files, one per dataset.

A value moved to the store is replaced, in tDataset.value, by a pointer:

  {"data": {"url": "s3://<bucket>/datasets-v2/<id>.h5", "group": "dataset_<id>", "sha256": "<hex>",
            "format": "json-text+frame/1"}}

sha256 is the hash of the whole file. What the value is depends on "format":

  json-text+frame/1  the file holds the row's original text, raw utf-8 bytes, in the dataset
                     "value_json" (file attribute nx_format = the same name), plus the parsed
                     frame in <group> for readers that want a frame. The value is value_json,
                     returned as it is: the frame can't reproduce the text (keys, the spelling
                     of numbers, {"type": "dataframe", ...} wrappers with their other fields).
  (no format)        the first migration's objects: a pandas HDFStore frame in <group>, read back
                     as df.to_json(). Kept for those pointers only; most of them don't give back
                     the original text.

An unknown format is an error, never a guess.

Only that shape is resolved (sha256 is what tells it apart from model results, which also carry
{"data": {"url", "group"}} but are read through HdfStorageAdapter). The bucket's endpoint and key
come from the deployment's S3 map (s3sources.S3SourceMap), and only buckets whose entry has
role "datasets" are read: a pointer to any other bucket is an error. So is a pointer read where
the deployment has no map: the error names the url and the missing map (a pointer is never
returned as if it were the value).

Values are resolved where they are read from the database (the Dataset.value descriptor, and the
column queries that return values, through resolve_store_values), never in JSONObject: data a
client sends is not resolved.

Files are cached on local disk by sha256 (content never changes for a given hash), in
hydra.ini [storage_s3] cache_dir (default: <tmp>/hydra-datasets-cache-<uid>; it must be owned by the
process's user and not writable by group or others, as files in it are not hashed again), at most cache_max_mb
(default 2048; least recently used first out; a file being fetched or read is never removed).
Decoded texts are also kept in memory: at most memory_cache_items of them (default 128) and
memory_cache_mb in all (default 256, counted in characters; a text over a quarter of it is not
kept). A bulk read fetches up to fetch_workers files at once (default 8); concurrent reads of the
same object download it once.

Every failure to read a pointer (map, network, credentials, missing object, hash, HDF5) is a
DatasetStoreError naming the dataset and its url.
"""
import hashlib
import json
import logging
import os
import re
import tempfile
import threading
import time
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor

from hydra_base import config
from hydra_base.exceptions import HydraError
from hydra_base.lib.storage.s3sources import S3SourceMap, S3SourceError

log = logging.getLogger(__name__)

_SHA256 = re.compile(r"^[0-9a-f]{64}$")
TEXT_FORMAT = "json-text+frame/1"
_FORMATS = (None, TEXT_FORMAT)
# A pointer is short; a real value that merely mentions these words is not parsed.
_MAX_POINTER_LENGTH = 2048
# The map role of the buckets the store reads.
DATASETS_ROLE = "datasets"
# Failed datasets named in a bulk read's error message.
_MAX_ERRORS_SHOWN = 10
# A partial download (*.part) not written to for this long was left by a killed process.
_STALE_PART_SECONDS = 3600


class DatasetStoreError(HydraError):
    """ A store pointer that can't be read (unknown bucket, network, missing object, bad hash). """


def _pointer(value):
    """
      The (url, group, sha256, format) of a store pointer (format None when absent), or None for
      any other value. An unknown format still makes a pointer: resolving it is then an error.
      Cheap tests first: most values are numbers, arrays or dataframes.
    """
    if not isinstance(value, str) or len(value) > _MAX_POINTER_LENGTH:
        return None
    text = value.strip()
    if not text.startswith("{") or '"sha256"' not in text or "s3:" not in text:
        return None
    try:
        doc = json.loads(text)
    except ValueError:
        return None
    if not isinstance(doc, dict) or list(doc) != ["data"] or not isinstance(doc["data"], dict):
        return None
    data = doc["data"]
    url, group, sha256, fmt = data.get("url"), data.get("group"), data.get("sha256"), data.get("format")
    if not (isinstance(url, str) and url.startswith("s3://") and isinstance(group, str) and group
            and isinstance(sha256, str) and _SHA256.match(sha256)):
        return None
    return url, group, sha256, fmt


def is_store_pointer(value):
    """ True when the value is a datasets store pointer. """
    return _pointer(value) is not None


def _user_tag():
    """ Names the default cache directory per user, so users of one host don't share (or pre-create) it. """
    getuid = getattr(os, "getuid", None)
    return str(getuid()) if getuid is not None else "user"


class DatasetStore():
    """ Reads store pointers back into values; one per process (get()). """
    _instance = None
    _lock = threading.Lock()

    def __init__(self, cache_dir=None, cache_max_mb=None, memory_items=None, sources=None, fetch_workers=None,
                 memory_mb=None):
        self.cache_dir = cache_dir or config.get("storage_s3", "cache_dir") \
            or os.path.join(tempfile.gettempdir(), f"hydra-datasets-cache-{_user_tag()}")
        self._cache_dir_checked = False
        self.cache_max_bytes = int(cache_max_mb or config.get("storage_s3", "cache_max_mb") or 2048) * 1024 * 1024
        self.memory_items = int(memory_items or config.get("storage_s3", "memory_cache_items") or 128)
        # Texts in memory: at most memory_max_chars in all, and none over a quarter of it.
        self.memory_max_chars = int(memory_mb or config.get("storage_s3", "memory_cache_mb") or 256) * 1024 * 1024
        self.fetch_workers = max(1, int(fetch_workers or config.get("storage_s3", "fetch_workers") or 8))
        self._sources = sources
        self._texts = OrderedDict()
        self._texts_chars = 0
        self._texts_lock = threading.Lock()
        # PyTables (the frame path) isn't thread safe; h5py has its own global lock anyway.
        self._read_lock = threading.Lock()
        # Cached files in use (path -> holders), which _trim never removes, and one fetch lock per
        # sha256 (sha256 -> [lock, holders]), so concurrent reads of one object download it once.
        self._files_lock = threading.Lock()
        self._in_use = {}
        self._fetching = {}

    @classmethod
    def get(cls):
        with cls._lock:
            if cls._instance is None:
                cls._instance = cls()
            return cls._instance

    @classmethod
    def reset(cls):
        with cls._lock:
            cls._instance = None

    @property
    def sources(self):
        return self._sources or S3SourceMap.get()

    def resolve(self, value, dataset_id=None):
        """
          The value itself, unless it is a store pointer: then the stored value's text. Any failure
          to read it is a DatasetStoreError naming the dataset and its url.
        """
        ptr = _pointer(value)
        if ptr is None:
            return value
        url, group, sha256, fmt = ptr
        if isinstance(dataset_id, (list, tuple)):
            # Several datasets carry this pointer (resolve_many reads it once): name them all.
            ids = list(dict.fromkeys(str(i) for i in dataset_id if i is not None))
            label = f"Datasets {', '.join(ids)}" if len(ids) > 1 else (f"Dataset {ids[0]}" if ids else None)
        else:
            label = f"Dataset {dataset_id}" if dataset_id is not None else None
        who = f"{label} ({url})" if label else url
        bucket = url[len("s3://"):].split("/", 1)[0]
        try:
            return self._resolve(url, bucket, group, sha256, fmt, who)
        except DatasetStoreError:
            raise
        except S3SourceError as err:
            # Never the key: S3SourceError names the bucket and the map's files only.
            raise DatasetStoreError(f"{who}: unable to read the value from bucket "
                                    f"'{bucket}' ({type(err).__name__}: {err})") from err
        except Exception as err:
            # s3fs, botocore (NoCredentialsError...), h5py and PyTables (HDF5ExtError...) errors:
            # they name the bucket and object, never the key.
            raise DatasetStoreError(f"{who}: unable to read the value from bucket "
                                    f"'{bucket}' ({type(err).__name__}: {err})") from err

    def _resolve(self, url, bucket, group, sha256, fmt, who):
        if fmt not in _FORMATS:
            raise DatasetStoreError(f"{who}: unknown datasets store format {fmt!r}")
        sources = self.sources
        if not sources.active:
            mode = " (strict mode)" if getattr(sources, "strict", False) else ""
            raise DatasetStoreError(f"{who}: the value is in a datasets store, but this deployment has no "
                                    f"S3 map{mode} to read bucket '{bucket}' with")
        self._check_role(sources, bucket, who)

        mkey = (sha256, group, fmt)
        with self._texts_lock:
            text = self._texts.get(mkey)
            if text is not None:
                self._texts.move_to_end(mkey)
        if text is not None:
            self._touch(self._cache_path(sha256))  # the file is recently used too
            return text

        path = self._cache_path(sha256)
        self._hold(path)
        try:
            text = self._fetch_and_read(url, sha256, group, fmt)
        except DatasetStoreError as err:
            raise DatasetStoreError(f"{who}: {err}") from err
        finally:
            self._release(path)

        self._remember(mkey, text)
        return text

    def _fetch_and_read(self, url, sha256, group, fmt):
        path = self._local_file(url, sha256)
        try:
            with self._read_lock:
                return self._read(path, group, fmt)
        except FileNotFoundError:
            # Removed between the fetch and the read by another process sharing the cache (this
            # process never removes a file in use): fetch it once more.
            path = self._local_file(url, sha256)
            with self._read_lock:
                return self._read(path, group, fmt)

    def _remember(self, mkey, text):
        """ Keeps a text in memory, within memory_items and memory_max_chars (least recently used out). """
        size = len(text)
        if size > self.memory_max_chars // 4:
            return
        with self._texts_lock:
            if mkey in self._texts:
                return
            self._texts[mkey] = text
            self._texts_chars += size
            while self._texts and (len(self._texts) > self.memory_items or self._texts_chars > self.memory_max_chars):
                _, old = self._texts.popitem(last=False)
                self._texts_chars -= len(old)

    def resolve_many(self, items):
        """
          The values of (dataset_id, value) pairs, in order, pointers resolved: each object fetched
          once, up to fetch_workers at a time. Every pointer is tried; if any fails, one
          DatasetStoreError names all the failed datasets (never a partial answer).
        """
        items = list(items)
        values = [value for _, value in items]
        todo = OrderedDict()  # pointer text -> indexes in items
        for i, (_, value) in enumerate(items):
            if _pointer(value) is not None:
                todo.setdefault(value, []).append(i)
        if not todo:
            return values

        def one(value):
            idx = todo[value]
            try:
                return value, self.resolve(value, dataset_id=[items[i][0] for i in idx]), None
            except DatasetStoreError as err:
                return value, None, err

        workers = min(self.fetch_workers, len(todo))
        if workers == 1:
            results = [one(value) for value in todo]
        else:
            with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="datasetstore") as pool:
                results = list(pool.map(one, todo))

        errors = []
        for value, text, err in results:
            if err is not None:
                errors.append(err)
                continue
            for i in todo[value]:
                values[i] = text
        if errors:
            shown = "; ".join(str(e) for e in errors[:_MAX_ERRORS_SHOWN])
            more = f" (and {len(errors) - _MAX_ERRORS_SHOWN} more)" if len(errors) > _MAX_ERRORS_SHOWN else ""
            raise DatasetStoreError(f"{len(errors)} of {len(todo)} stored values can't be read: {shown}{more}") \
                from errors[0]
        return values

    @staticmethod
    def _check_role(sources, bucket, who):
        """ The store reads only buckets the map marks as role "datasets". """
        try:
            role = sources.entry(bucket).get("role")
        except S3SourceError as err:
            raise DatasetStoreError(f"{who}: unable to read the value from bucket '{bucket}' "
                                    f"({type(err).__name__}: {err})") from err
        if role != DATASETS_ROLE:
            raise DatasetStoreError(f"{who}: bucket '{bucket}' has role {role!r} in the S3 map, "
                                    f"not {DATASETS_ROLE!r}: the datasets store doesn't read it")

    def _check_cache_dir(self):
        """
          Creates the cache directory (mode 0700) and checks, once, that the process's user owns it and
          that no one else can write to it: files in it are used without being hashed again, so a
          directory another user could write to could feed this process arbitrary content.
        """
        if self._cache_dir_checked:
            return
        os.makedirs(self.cache_dir, mode=0o700, exist_ok=True)
        getuid = getattr(os, "getuid", None)
        if getuid is not None:
            st = os.stat(self.cache_dir)
            if st.st_uid != getuid() or st.st_mode & 0o022:
                raise DatasetStoreError(f"The datasets cache directory {self.cache_dir} must be owned by the "
                                        f"user running this process and not writable by group or others "
                                        f"(set [storage_s3] cache_dir to another directory)")
        self._cache_dir_checked = True

    def _cache_path(self, sha256):
        return os.path.join(self.cache_dir, f"{sha256}.h5")

    @staticmethod
    def _touch(path):
        """ Marks a cached file as recently used, for _trim. """
        try:
            os.utime(path)
        except OSError:
            pass

    def _hold(self, path):
        with self._files_lock:
            self._in_use[path] = self._in_use.get(path, 0) + 1

    def _release(self, path):
        with self._files_lock:
            n = self._in_use.get(path, 0) - 1
            if n > 0:
                self._in_use[path] = n
            else:
                self._in_use.pop(path, None)

    def _fetch_lock(self, sha256, take):
        """ The per-sha256 fetch lock: take=True to get (and count) it, False to give it back. """
        with self._files_lock:
            if take:
                entry = self._fetching.setdefault(sha256, [threading.Lock(), 0])
                entry[1] += 1
                return entry[0]
            entry = self._fetching[sha256]
            entry[1] -= 1
            if entry[1] == 0:
                del self._fetching[sha256]

    def _local_file(self, url, sha256):
        """ The cached file for sha256, fetched and checked when it isn't there yet. """
        self._check_cache_dir()
        path = self._cache_path(sha256)
        lock = self._fetch_lock(sha256, True)
        try:
            with lock:
                if os.path.exists(path):
                    self._touch(path)  # most recently used
                    return path
                self._fetch(url, sha256, path)
        finally:
            self._fetch_lock(sha256, False)
        self._trim(keep=path)
        return path

    def _fetch(self, url, sha256, path):
        import fsspec
        real_url, options = self.sources.storage_options(url, required=True)
        os.makedirs(self.cache_dir, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=self.cache_dir, suffix=".part")
        try:
            digest = hashlib.sha256()
            with os.fdopen(fd, "wb") as out, fsspec.open(real_url, mode="rb", **options) as src:
                while chunk := src.read(1024 * 1024):
                    digest.update(chunk)
                    out.write(chunk)
            if digest.hexdigest() != sha256:
                raise DatasetStoreError(f"content hash {digest.hexdigest()} doesn't match the record's {sha256}")
            os.replace(tmp, path)
        finally:
            if os.path.exists(tmp):
                os.remove(tmp)
        log.info("Datasets store: fetched %s (%s bytes)", url, os.path.getsize(path))

    @staticmethod
    def _read(path, group, fmt=None):
        if fmt == TEXT_FORMAT:
            import h5py
            with h5py.File(path, "r") as f:
                stored = f.attrs.get("nx_format")
                if isinstance(stored, bytes):
                    stored = stored.decode("utf-8")
                if stored != fmt:
                    raise DatasetStoreError(f"the object's nx_format {stored!r} doesn't match the record's {fmt!r}")
                if "value_json" not in f:
                    raise DatasetStoreError("the object has no value_json")
                return bytes(f["value_json"][()]).decode("utf-8")
        import pandas as pd
        return pd.read_hdf(path, key=group).to_json()

    def _remove_stale_parts(self, names):
        """ Removes the partial downloads (*.part) that a killed process left behind. """
        now = time.time()
        for name in names:
            if not name.endswith(".part"):
                continue
            path = os.path.join(self.cache_dir, name)
            try:
                if now - os.stat(path).st_mtime > _STALE_PART_SECONDS:
                    os.remove(path)
            except FileNotFoundError:
                pass

    def _trim(self, keep=None):
        """
          Removes the least recently used files while the cache is over its size; never <keep>
          nor a file another thread of this process is fetching or reading.
        """
        try:
            names = os.listdir(self.cache_dir)
            self._remove_stale_parts(names)
            files = [os.path.join(self.cache_dir, f) for f in names if f.endswith(".h5")]
            stats = []
            for f in files:
                try:
                    stats.append((os.stat(f), f))
                except FileNotFoundError:
                    pass  # removed meanwhile
            stats.sort(key=lambda s: s[0].st_mtime)
            total = sum(st.st_size for st, _ in stats)
            for st, f in stats:
                if total <= self.cache_max_bytes:
                    break
                if f == keep:
                    continue
                with self._files_lock:
                    if f in self._in_use:
                        continue
                    try:
                        os.remove(f)
                    except FileNotFoundError:
                        pass
                total -= st.st_size
        except OSError as err:
            log.warning("Datasets store: unable to trim the cache in %s: %s", self.cache_dir, err)


def refuse_store_pointer(value, what="A dataset value"):
    """
      Raises DatasetStoreError when a value being written is a store pointer. Pointers are written
      only by the migration, straight to the database: one coming in through hydra-base would let
      a client read back any stored object whose url and hash it knows.
    """
    if is_store_pointer(value):
        raise DatasetStoreError(f"{what} can't be a datasets store pointer")


def resolve_store_value(value, dataset_id=None):
    """ The value, or the stored value when it is a datasets store pointer. """
    if not is_store_pointer(value):
        # Most values: no store (and no lock) is needed to read them.
        return value
    return DatasetStore.get().resolve(value, dataset_id=dataset_id)


def resolve_store_values(items):
    """
      The values of (dataset_id, value) pairs, in order, store pointers resolved (see
      DatasetStore.resolve_many). For the column queries that return many values at once.
    """
    items = list(items)
    if not any(is_store_pointer(value) for _, value in items):
        return [value for _, value in items]
    return DatasetStore.get().resolve_many(items)


def resolve_store_values_in(rows, id_key="dataset_id", value_key="value"):
    """ resolve_store_values on a list of dicts, in place: <value_key> of each, named by <id_key>. """
    values = resolve_store_values((row.get(id_key), row.get(value_key)) for row in rows)
    for row, value in zip(rows, values):
        if value_key in row:
            row[value_key] = value
    return rows
