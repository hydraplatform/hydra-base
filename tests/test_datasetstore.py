"""
Datasets store pointers (hydra_base.lib.storage.datasetstore) and the S3 sources map, without S3:
the store reads local files through a stand-in map that hands out file:// urls.
"""
import hashlib
import json
import os

import pandas as pd
import pytest

from hydra_base.lib.storage.datasetstore import DatasetStore, DatasetStoreError, TEXT_FORMAT, is_store_pointer
from hydra_base.lib.storage.s3sources import S3SourceMap, S3SourceError

SHA = "a" * 64


def pointer(url, group="dataset_1", sha256=SHA, fmt=None):
    data = {"url": url, "group": group, "sha256": sha256}
    if fmt is not None:
        data["format"] = fmt
    return json.dumps({"data": data})


class LocalSources():
    """
      Stands in for S3SourceMap: s3://<bucket>/<path> is read from <root>/<bucket>/<path>. Every
      bucket has role "datasets" unless <roles> says otherwise.
    """
    active = True

    def __init__(self, root, buckets=("store",), roles=None):
        self.root = root
        self.buckets = buckets
        self.roles = roles or {}

    def entry(self, bucket):
        if bucket not in self.buckets:
            raise S3SourceError(f"Bucket '{bucket}' is not in this deployment's S3 map")
        return {"role": self.roles.get(bucket, "datasets")}

    def storage_options(self, url, required=False):
        bucket, path = url[len("s3://"):].split("/", 1)
        if bucket not in self.buckets:
            raise S3SourceError(f"Bucket '{bucket}' is not in this deployment's S3 map")
        return f"file://{os.path.join(self.root, bucket, path)}", {}


class NoMap():
    active = False


def write_store_file(root, name="datasets/1.h5", group="dataset_1"):
    """ A store object like the migration wrote: one DataFrame in a fixed-format HDFStore. """
    df = pd.DataFrame({"0": [1.5, 2.25, None], "1": [3.0, 4.0, 5.0]},
                      index=["2020-01-01", "2020-01-02", "2020-01-03"])
    path = os.path.join(root, "store", name)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    df.to_hdf(path, key=group, format="fixed")
    with open(path, "rb") as fp:
        sha256 = hashlib.sha256(fp.read()).hexdigest()
    return df, path, sha256


# The text a frame can't give back: a wrapper with other fields, a quoted number, date keys.
ORIGINAL = ('{"type": "dataframe", "scenario": "Demand Drought Measures", '
            '"pandas_kwargs": {"parse_dates": true}, '
            '"data": {"demand": {"2021-01-01": "0.34", "2021-01-02": 12.0}}}')


def write_text_file(root, name="datasets-v2/1.h5", group="dataset_1", text=ORIGINAL, nx_format=TEXT_FORMAT):
    """ A store object like the re-migration (2026-10-30) writes: the text in value_json, a frame in <group>. """
    import h5py
    import numpy as np
    path = os.path.join(root, "store", name)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    pd.DataFrame({"demand": [0.34, 12.0]}, index=["2021-01-01", "2021-01-02"]).to_hdf(path, key=group, format="fixed")
    with h5py.File(path, "a") as f:
        body = np.frombuffer(text.encode("utf-8"), dtype="uint8")
        f.create_dataset("value_json", data=body, compression="gzip", chunks=(len(body),))
        if nx_format is not None:
            f.attrs["nx_format"] = nx_format
    with open(path, "rb") as fp:
        sha256 = hashlib.sha256(fp.read()).hexdigest()
    return path, sha256


@pytest.mark.parametrize("value", [
    pointer("s3://waterstrategy-datasets/datasets-v2/1.h5", fmt=TEXT_FORMAT),
    pointer("s3://waterstrategy-datasets/datasets/1.h5", fmt="unknown/9"),
    pointer("s3://waterstrategy-datasets/datasets/1.h5"),
    "  " + pointer("s3://b/x.h5", group="g") + "\n",
])
def test_pointer_shapes_that_match(value):
    assert is_store_pointer(value)


@pytest.mark.parametrize("value", [
    None, 12, 1.5, "", "12.5", "[1, 2, 3]",
    json.dumps({"0": {"a": 1}}),
    # model results: same url/group shape, no sha256
    '{"data":{"url":"s3:\\/\\/waterstrategy-results\\/abc\\/simulated_flow.h5","group":"g"}}',
    # pywr inputs
    json.dumps({"type": "dataframe", "url": "s3://modelers-data-bucket/x.h5", "sha256": SHA}),
    pointer("https://example.org/x.h5"),
    pointer("s3://b/x.h5", sha256="not-a-hash"),
    pointer("s3://b/x.h5", group=""),
    json.dumps({"data": {"url": "s3://b/x.h5", "group": "g", "sha256": SHA}, "other": 1}),
    "{" + " " * 3000 + '"sha256" s3:',
])
def test_values_that_are_not_pointers(value):
    assert not is_store_pointer(value)


def test_resolve_gives_back_the_original_text(tmp_path):
    df, _, sha256 = write_store_file(str(tmp_path))
    store = DatasetStore(cache_dir=str(tmp_path / "cache"), sources=LocalSources(str(tmp_path)))
    text = store.resolve(pointer("s3://store/datasets/1.h5", sha256=sha256), dataset_id=1)
    assert text == df.to_json()
    assert os.path.exists(tmp_path / "cache" / f"{sha256}.h5")


def test_text_format_gives_back_value_json_not_the_frame(tmp_path):
    _, sha256 = write_text_file(str(tmp_path))
    store = DatasetStore(cache_dir=str(tmp_path / "cache"), sources=LocalSources(str(tmp_path)))
    ptr = pointer("s3://store/datasets-v2/1.h5", sha256=sha256, fmt=TEXT_FORMAT)
    assert store.resolve(ptr, dataset_id=1) == ORIGINAL
    # From the disk cache too, in a new store.
    store = DatasetStore(cache_dir=str(tmp_path / "cache"), sources=LocalSources(str(tmp_path)))
    assert store.resolve(ptr) == ORIGINAL


def test_same_file_without_format_is_read_as_a_frame(tmp_path):
    # Format and frame share the cache: the memory key includes the format.
    _, sha256 = write_text_file(str(tmp_path))
    store = DatasetStore(cache_dir=str(tmp_path / "cache"), sources=LocalSources(str(tmp_path)))
    store.resolve(pointer("s3://store/datasets-v2/1.h5", sha256=sha256, fmt=TEXT_FORMAT))
    text = store.resolve(pointer("s3://store/datasets-v2/1.h5", sha256=sha256))
    assert text != ORIGINAL and json.loads(text) == {"demand": {"2021-01-01": 0.34, "2021-01-02": 12.0}}


def test_unknown_format_is_an_error(tmp_path):
    store = DatasetStore(cache_dir=str(tmp_path / "cache"), sources=LocalSources(str(tmp_path)))
    with pytest.raises(DatasetStoreError, match=r"Dataset 7 .*unknown datasets store format 'json-text\+frame/2'"):
        store.resolve(pointer("s3://store/datasets-v2/1.h5", fmt="json-text+frame/2"), dataset_id=7)


@pytest.mark.parametrize("nx_format", [None, "other/1"])
def test_object_format_must_match_the_record(tmp_path, nx_format):
    _, sha256 = write_text_file(str(tmp_path), nx_format=nx_format)
    store = DatasetStore(cache_dir=str(tmp_path / "cache"), sources=LocalSources(str(tmp_path)))
    with pytest.raises(DatasetStoreError, match="nx_format"):
        store.resolve(pointer("s3://store/datasets-v2/1.h5", sha256=sha256, fmt=TEXT_FORMAT), dataset_id=1)


def test_other_values_are_returned_untouched(tmp_path):
    store = DatasetStore(cache_dir=str(tmp_path / "cache"), sources=LocalSources(str(tmp_path)))
    for value in (None, 3, "3.5", '{"0": {"a": 1}}'):
        assert store.resolve(value) == value


def test_cached_file_is_used_without_the_source(tmp_path):
    df, path, sha256 = write_store_file(str(tmp_path))
    ptr = pointer("s3://store/datasets/1.h5", sha256=sha256)
    DatasetStore(cache_dir=str(tmp_path / "cache"), sources=LocalSources(str(tmp_path))).resolve(ptr)
    os.remove(path)
    # A new store (no texts in memory) reads the disk cache.
    store = DatasetStore(cache_dir=str(tmp_path / "cache"), sources=LocalSources(str(tmp_path)))
    assert store.resolve(ptr) == df.to_json()


def test_hash_mismatch_is_an_error_and_nothing_is_cached(tmp_path):
    write_store_file(str(tmp_path))
    store = DatasetStore(cache_dir=str(tmp_path / "cache"), sources=LocalSources(str(tmp_path)))
    with pytest.raises(DatasetStoreError, match=r"Dataset 7 .*content hash"):
        store.resolve(pointer("s3://store/datasets/1.h5", sha256="b" * 64), dataset_id=7)
    assert os.listdir(tmp_path / "cache") == []


def test_unknown_bucket_is_an_error(tmp_path):
    store = DatasetStore(cache_dir=str(tmp_path / "cache"), sources=LocalSources(str(tmp_path)))
    with pytest.raises(DatasetStoreError, match="bucket 'elsewhere'"):
        store.resolve(pointer("s3://elsewhere/datasets/1.h5"), dataset_id=7)


def test_missing_object_is_an_error(tmp_path):
    store = DatasetStore(cache_dir=str(tmp_path / "cache"), sources=LocalSources(str(tmp_path)))
    with pytest.raises(DatasetStoreError, match="FileNotFoundError"):
        store.resolve(pointer("s3://store/datasets/404.h5"))


def test_without_a_map_a_pointer_is_an_error(tmp_path):
    """ Steve's review of #343, point 6: never the pointer as if it were the value. """
    store = DatasetStore(cache_dir=str(tmp_path / "cache"), sources=NoMap())
    with pytest.raises(DatasetStoreError, match=r"Dataset 5 \(s3://store/datasets/1.h5\): .*no S3 map"):
        store.resolve(pointer("s3://store/datasets/1.h5"), dataset_id=5)
    assert store.resolve("12.5") == "12.5"  # other values don't need a map


def test_cache_keeps_to_its_size(tmp_path):
    store = DatasetStore(cache_dir=str(tmp_path / "cache"), cache_max_mb=1, sources=LocalSources(str(tmp_path)))
    store.cache_max_bytes = 1  # anything over one byte: only the newest file stays
    for i in (1, 2):
        _, _, sha256 = write_store_file(str(tmp_path), name=f"datasets/{i}.h5", group=f"dataset_{i}")
        store.resolve(pointer(f"s3://store/datasets/{i}.h5", group=f"dataset_{i}", sha256=sha256))
    assert len(os.listdir(tmp_path / "cache")) == 1


def test_s3_source_map(tmp_path):
    buckets = tmp_path / "s3-buckets.json"
    creds = tmp_path / "s3-credentials.json"
    buckets.write_text(json.dumps({"buckets": {
        "waterstrategy-datasets": {"role": "datasets", "access": "ro", "region": "uk",
                                   "endpoint": "https://s3.example.org", "credentials_id": "c2"},
        "named-in-records": {"bucket": "real-name", "role": "results", "credentials_id": "c1"}}}))
    creds.write_text(json.dumps({"c1": {"aws_access_key_id": "A1", "aws_secret_access_key": "S1"},
                                 "c2": {"aws_access_key_id": "A2", "aws_secret_access_key": "S2"}}))
    m = S3SourceMap(str(buckets), str(creds))
    assert m.active

    url, opts = m.storage_options("s3://waterstrategy-datasets/datasets/1.h5")
    assert url == "s3://waterstrategy-datasets/datasets/1.h5"
    assert opts["key"] == "A2" and opts["client_kwargs"] == {"endpoint_url": "https://s3.example.org", "region_name": "uk"}

    url, opts = m.storage_options("s3://named-in-records/x/y.h5")
    assert url == "s3://real-name/x/y.h5" and opts["key"] == "A1" and opts["client_kwargs"] == {}

    assert m.storage_options("file:///tmp/x.h5") == ("file:///tmp/x.h5", None)
    # Buckets not in the map keep the previous behaviour, unless the map is required.
    assert m.storage_options("s3://public-bucket/x.h5") == ("s3://public-bucket/x.h5", None)
    with pytest.raises(S3SourceError):
        m.storage_options("s3://public-bucket/x.h5", required=True)


def test_no_map_file_means_no_map(tmp_path):
    m = S3SourceMap(buckets_file=None, credentials_file=None)
    m.buckets_file = None
    assert not m.active
    assert m.storage_options("s3://any/x.h5") == ("s3://any/x.h5", None)
    with pytest.raises(S3SourceError):
        m.storage_options("s3://any/x.h5", required=True)


def write_map(tmp_path, buckets, creds=None):
    bfile = tmp_path / "s3-buckets.json"
    bfile.write_text(json.dumps({"buckets": buckets}))
    cfile = None
    if creds is not None:
        cfile = tmp_path / "s3-credentials.json"
        cfile.write_text(json.dumps(creds))
    return str(bfile), (str(cfile) if cfile else None)


def test_auth_modes_without_a_key_file(tmp_path):
    # A deployer without a credentials file (no nx-vault, no hcli) describes each bucket's auth.
    bfile, _ = write_map(tmp_path, {
        "aws-default": {"auth": "default", "region": "us-east-1"},
        "aws-profile": {"auth": "profile", "profile": "results-reader"},
        "public-data": {"auth": "anonymous", "endpoint": "https://s3.example.org"}})
    m = S3SourceMap(bfile, None, strict=False)

    _, opts = m.storage_options("s3://aws-default/x.h5")
    assert opts["anon"] is False and "key" not in opts and "secret" not in opts
    assert opts["client_kwargs"] == {"region_name": "us-east-1"}

    _, opts = m.storage_options("s3://aws-profile/x.h5")
    assert opts["anon"] is False and opts["profile"] == "results-reader" and "key" not in opts

    _, opts = m.storage_options("s3://public-data/x.h5")
    assert opts["anon"] is True and opts["client_kwargs"] == {"endpoint_url": "https://s3.example.org"}


@pytest.mark.parametrize("entry, words", [
    ({"region": "uk"}, "no credentials_id or auth"),
    ({"auth": "token"}, "unknown auth"),
    ({"auth": "profile"}, "needs a 'profile' name"),
    ({"credentials_id": "missing"}, "No key for bucket"),
])
def test_bad_auth_is_an_error(tmp_path, entry, words):
    bfile, cfile = write_map(tmp_path, {"b": entry}, creds={})
    m = S3SourceMap(bfile, cfile, strict=False)
    with pytest.raises(S3SourceError, match=words):
        m.storage_options("s3://b/x.h5")


def test_strict_mode_refuses_buckets_outside_the_map(tmp_path):
    bfile, cfile = write_map(tmp_path, {"listed": {"auth": "default"}})
    m = S3SourceMap(bfile, cfile, strict=True)
    assert m.storage_options("s3://listed/x.h5")[1]["anon"] is False
    # Without strict mode an unlisted bucket keeps the default identity; with it, an error.
    with pytest.raises(S3SourceError, match=r"'unlisted' is not in this deployment's S3 map \(strict mode\)"):
        m.storage_options("s3://unlisted/x.h5")
    # Only s3:// urls are concerned.
    assert m.storage_options("file:///tmp/x.h5") == ("file:///tmp/x.h5", None)
    assert m.storage_options("/tmp/x.h5") == ("/tmp/x.h5", None)


def test_strict_mode_without_a_map(tmp_path):
    m = S3SourceMap(buckets_file=None, credentials_file=None, strict=True)
    m.buckets_file = None
    with pytest.raises(S3SourceError, match="no S3 map \\(strict mode\\)"):
        m.storage_options("s3://any/x.h5")


def test_strict_mode_from_the_environment(tmp_path, monkeypatch):
    bfile, _ = write_map(tmp_path, {"listed": {"auth": "default"}})
    monkeypatch.setenv("HYDRA_S3_STRICT", "true")
    assert S3SourceMap(bfile, None).strict
    monkeypatch.setenv("HYDRA_S3_STRICT", "no")
    assert not S3SourceMap(bfile, None).strict


class StrictNoMap():
    active = False
    strict = True


def test_store_pointer_in_strict_mode_without_a_map(tmp_path):
    store = DatasetStore(cache_dir=str(tmp_path / "cache"), sources=StrictNoMap())
    with pytest.raises(DatasetStoreError, match="strict mode"):
        store.resolve(pointer("s3://store/datasets/1.h5"), dataset_id=1)


def test_hdf_adapter_follows_the_map(tmp_path, monkeypatch):
    from hydra_base.lib.storage import HdfStorageAdapter
    bfile, _ = write_map(tmp_path, {"results": {"auth": "default", "endpoint": "https://s3.example.org"}})
    monkeypatch.setattr(S3SourceMap, "_instance", S3SourceMap(bfile, None, strict=True))
    try:
        a = HdfStorageAdapter()
        url, args = a._url_args("s3://results/run/simulated_volume.h5")
        assert args["client_kwargs"] == {"endpoint_url": "https://s3.example.org"} and args["mode"] == "rb"
        with pytest.raises(S3SourceError, match="strict mode"):
            a._url_args("s3://pywr-results/run/simulated_volume.h5")
    finally:
        S3SourceMap.reset()


# --- Where values are resolved (Steve's review of #343, point 1) ---------------------------------

import threading

from hydra_base.lib.objects import JSONObject
from hydra_base.lib.storage.datasetstore import refuse_store_pointer, resolve_store_values_in


def test_bucket_without_the_datasets_role_is_not_read(tmp_path):
    _, sha256 = write_text_file(str(tmp_path))
    sources = LocalSources(str(tmp_path), roles={"store": "results"})
    store = DatasetStore(cache_dir=str(tmp_path / "cache"), sources=sources)
    ptr = pointer("s3://store/datasets-v2/1.h5", sha256=sha256, fmt=TEXT_FORMAT)
    with pytest.raises(DatasetStoreError, match="role 'results'"):
        store.resolve(ptr, dataset_id=1)
    assert not os.path.exists(tmp_path / "cache" / f"{sha256}.h5")


def text_pointers(tmp_path, n):
    """ n store objects with different texts, and their pointers. """
    ptrs = []
    for i in range(1, n + 1):
        _, sha256 = write_text_file(str(tmp_path), name=f"datasets-v2/{i}.h5", group=f"dataset_{i}",
                                    text=json.dumps({"n": i}))
        ptrs.append(pointer(f"s3://store/datasets-v2/{i}.h5", group=f"dataset_{i}", sha256=sha256, fmt=TEXT_FORMAT))
    return ptrs


class CountingStore(DatasetStore):
    """ Counts the fetches; with a barrier, a fetch waits for <parties> of them to run at once. """
    def __init__(self, *args, barrier=None, **kwargs):
        super().__init__(*args, **kwargs)
        self.fetched = []
        self.barrier = barrier

    def _local_file(self, url, sha256):
        self.fetched.append(url)
        if self.barrier is not None:
            self.barrier.wait()
        return super()._local_file(url, sha256)


def test_resolve_many_keeps_order_and_other_values(tmp_path):
    p1, p2 = text_pointers(tmp_path, 2)
    store = DatasetStore(cache_dir=str(tmp_path / "cache"), sources=LocalSources(str(tmp_path)))
    values = store.resolve_many([(1, p1), (2, "12.5"), (3, None), (4, p2)])
    assert values == ['{"n": 1}', "12.5", None, '{"n": 2}']


def test_resolve_many_fetches_each_object_once(tmp_path):
    (p1,) = text_pointers(tmp_path, 1)
    store = CountingStore(cache_dir=str(tmp_path / "cache"), sources=LocalSources(str(tmp_path)))
    assert store.resolve_many([(1, p1), (2, p1), (3, p1)]) == ['{"n": 1}'] * 3
    assert len(store.fetched) == 1


def test_resolve_many_fetches_in_parallel(tmp_path):
    ptrs = text_pointers(tmp_path, 3)
    # Each fetch waits for the other two: this only completes if all three run at once.
    store = CountingStore(cache_dir=str(tmp_path / "cache"), sources=LocalSources(str(tmp_path)),
                          fetch_workers=3, barrier=threading.Barrier(3, timeout=10))
    assert store.resolve_many(list(enumerate(ptrs, 1))) == ['{"n": 1}', '{"n": 2}', '{"n": 3}']


def test_resolve_many_tries_every_pointer_then_names_all_failures(tmp_path):
    (good,) = text_pointers(tmp_path, 1)
    missing_a = pointer("s3://store/datasets-v2/71.h5", sha256="b" * 64, fmt=TEXT_FORMAT)
    missing_b = pointer("s3://store/datasets-v2/72.h5", sha256="c" * 64, fmt=TEXT_FORMAT)
    store = DatasetStore(cache_dir=str(tmp_path / "cache"), sources=LocalSources(str(tmp_path)))
    with pytest.raises(DatasetStoreError) as err:
        store.resolve_many([(71, missing_a), (1, good), (72, missing_b)])
    assert "2 of 3" in str(err.value)
    assert "Dataset 71" in str(err.value) and "Dataset 72" in str(err.value)
    # The good one was still fetched (and is cached for next time).
    assert store.resolve(good, dataset_id=1) == '{"n": 1}'


def test_resolve_store_values_in_dicts(tmp_path, monkeypatch):
    (p1,) = text_pointers(tmp_path, 1)
    store = DatasetStore(cache_dir=str(tmp_path / "cache"), sources=LocalSources(str(tmp_path)))
    monkeypatch.setattr(DatasetStore, "_instance", store)
    rows = [{"id": 1, "value": p1}, {"id": 2, "value": "3"}, {"id": 3}]
    resolve_store_values_in(rows, id_key="id")
    assert rows == [{"id": 1, "value": '{"n": 1}'}, {"id": 2, "value": "3"}, {"id": 3}]


class ExplodingStore():
    def resolve(self, *args, **kwargs):
        raise AssertionError("the datasets store must not be called")

    resolve_many = resolve


@pytest.mark.parametrize("make", [
    lambda ptr: {"id": 1, "dataset_id": 1, "type": "dataframe", "value": ptr},  # the dict branch
    lambda ptr: json.dumps({"id": 1, "type": "dataframe", "value": ptr}),       # the str branch
])
def test_jsonobject_never_resolves_pointers(monkeypatch, make):
    """ What a client sends goes through JSONObject: a pointer in it must stay a pointer. """
    monkeypatch.setattr(DatasetStore, "get", classmethod(lambda cls: ExplodingStore()))
    ptr = pointer("s3://store/datasets-v2/1.h5", fmt=TEXT_FORMAT)
    assert JSONObject(make(ptr)).value == ptr


def test_writing_a_pointer_is_refused():
    ptr = pointer("s3://store/datasets-v2/1.h5", fmt=TEXT_FORMAT)
    with pytest.raises(DatasetStoreError, match="can't be a datasets store pointer"):
        refuse_store_pointer(ptr)
    refuse_store_pointer('{"data": {"url": "s3://r/x.h5", "group": "g"}}')  # a model result: fine
    refuse_store_pointer(None)

    from hydra_base.db.model import Dataset
    with pytest.raises(DatasetStoreError, match="can't be a datasets store pointer"):
        Dataset(name="d", type="dataframe").value = ptr


# --- Steve's re-review of #343 (2026-12-08), points 2 to 5 -----------------------------------------

def test_hdf_adapter_keeps_its_contracts_when_the_map_refuses(tmp_path, monkeypatch):
    """ Point 2: open_hdf_url raises ValueError, file_exists_at_url returns False, as before the map. """
    from hydra_base.lib.storage import HdfStorageAdapter
    bfile, _ = write_map(tmp_path, {"results": {"auth": "default"}})
    monkeypatch.setattr(S3SourceMap, "_instance", S3SourceMap(bfile, None, strict=True))
    try:
        assert issubclass(S3SourceError, ValueError)
        a = HdfStorageAdapter()
        with pytest.raises(ValueError, match="Unable to access url: s3://unlisted/x.h5: .*strict mode"):
            a.open_hdf_url("s3://unlisted/x.h5")
        assert a.file_exists_at_url("s3://unlisted/x.h5") is False
        with pytest.raises(ValueError, match="strict mode"):
            a.file_size("s3://unlisted/x.h5")
    finally:
        S3SourceMap.reset()


def test_a_map_that_fails_to_load_is_not_read_again(tmp_path, monkeypatch):
    """ Point 2: S3SourceMap.get() keeps the load error until reset(). """
    bad = tmp_path / "s3-buckets.json"
    bad.write_text("{not json")
    monkeypatch.setenv("HYDRA_S3_BUCKETS_FILE", str(bad))
    S3SourceMap.reset()
    try:
        with pytest.raises(S3SourceError, match="Unable to read the S3 buckets map") as first:
            S3SourceMap.get()
        bad.write_text(json.dumps({"buckets": {}}))  # fixed, but not read again
        with pytest.raises(S3SourceError) as second:
            S3SourceMap.get()
        assert str(second.value) == str(first.value)
        assert second.value is not first.value  # a new error each time: the stored one's traceback doesn't grow
        S3SourceMap.reset()
        assert S3SourceMap.get().active
    finally:
        S3SourceMap.reset()


def test_texts_in_memory_keep_to_a_size(tmp_path):
    """ Point 3: a character budget, and no text over a quarter of it. """
    big = json.dumps({"v": "x" * 400})
    small = [json.dumps({"n": i}) for i in range(3)]
    store = DatasetStore(cache_dir=str(tmp_path / "cache"), sources=LocalSources(str(tmp_path)))
    store.memory_max_chars = 1000
    ptrs = []
    for i, text in enumerate([big] + small):
        _, sha256 = write_text_file(str(tmp_path), name=f"datasets-v2/{i}.h5", group=f"dataset_{i}", text=text)
        ptrs.append(pointer(f"s3://store/datasets-v2/{i}.h5", group=f"dataset_{i}", sha256=sha256, fmt=TEXT_FORMAT))
    for ptr, text in zip(ptrs, [big] + small):
        assert store.resolve(ptr) == text
    kept = list(store._texts.values())
    assert big not in kept and kept == small
    assert store._texts_chars == sum(len(t) for t in small) <= store.memory_max_chars
    # Over the budget, the least recently used go first.
    store = DatasetStore(cache_dir=str(tmp_path / "cache2"), sources=LocalSources(str(tmp_path)))
    store.memory_max_chars = 4 * len(small[0])
    for i in range(6):
        store._remember((str(i), "g", TEXT_FORMAT), small[0])
    assert [k[0] for k in store._texts] == ["2", "3", "4", "5"]
    assert store._texts_chars == 4 * len(small[0])


def test_a_memory_hit_marks_the_file_as_recently_used(tmp_path):
    """ Point 3: otherwise _trim would remove the datasets read most often. """
    (ptr,) = text_pointers(tmp_path, 1)
    store = DatasetStore(cache_dir=str(tmp_path / "cache"), sources=LocalSources(str(tmp_path)))
    store.resolve(ptr)
    (path,) = [os.path.join(tmp_path / "cache", f) for f in os.listdir(tmp_path / "cache")]
    os.utime(path, (1, 1))
    store.resolve(ptr)  # from memory
    assert os.stat(path).st_mtime > 1


class BrokenSources(LocalSources):
    @property
    def active(self):
        raise S3SourceError("Unable to read the S3 buckets map /x/s3-buckets.json: bad")


def test_a_map_that_cant_be_read_is_a_store_error(tmp_path):
    """ Point 4: S3SourceError from the map itself. """
    store = DatasetStore(cache_dir=str(tmp_path / "cache"), sources=BrokenSources(str(tmp_path)))
    with pytest.raises(DatasetStoreError, match=r"Dataset 3 .*S3SourceError: Unable to read the S3 buckets map"):
        store.resolve(pointer("s3://store/datasets/1.h5"), dataset_id=3)


class NoCredentialsError(Exception):
    """ Stands in for botocore's (not an OSError). """


@pytest.mark.parametrize("fail_in", ["_fetch", "_read"])
def test_library_errors_are_store_errors_and_bulk_reads_go_on(tmp_path, monkeypatch, fail_in):
    """ Point 4: botocore (fetch) or PyTables/h5py (read) errors don't abort resolve_many. """
    p1, p2 = text_pointers(tmp_path, 2)
    store = DatasetStore(cache_dir=str(tmp_path / "cache"), sources=LocalSources(str(tmp_path)), fetch_workers=2)
    real = getattr(store, fail_in)

    def failing(*args):
        if "datasets-v2/1.h5" in str(args) or "dataset_1" in args:
            raise NoCredentialsError("Unable to locate credentials")
        return real(*args)
    monkeypatch.setattr(store, fail_in, failing)
    with pytest.raises(DatasetStoreError) as err:
        store.resolve_many([(1, p1), (2, p2)])
    assert "1 of 2" in str(err.value) and "Dataset 1" in str(err.value) and "NoCredentialsError" in str(err.value)
    assert store.resolve(p2, dataset_id=2) == '{"n": 2}'


def test_trim_never_removes_a_file_in_use(tmp_path):
    """ Point 5: a file another thread has fetched and is about to read stays. """
    p1, p2 = text_pointers(tmp_path, 2)
    store = DatasetStore(cache_dir=str(tmp_path / "cache"), sources=LocalSources(str(tmp_path)))
    store.cache_max_bytes = 1
    sha1 = json.loads(p1)["data"]["sha256"]
    path1 = store._local_file("s3://store/datasets-v2/1.h5", sha1)
    store._hold(path1)  # as resolve does, from before the fetch to after the read
    try:
        store.resolve(p2)  # fetches 2 and trims: 1 is over the size but in use
        assert os.path.exists(path1)
    finally:
        store._release(path1)
    store.resolve(json.dumps({"other": 1}))
    store._trim()
    assert not os.path.exists(path1)


class SlowFetchStore(DatasetStore):
    """ Counts real downloads; each takes a while, so concurrent reads overlap. """
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.downloads = 0

    def _fetch(self, url, sha256, path):
        self.downloads += 1
        import time
        time.sleep(0.2)
        return super()._fetch(url, sha256, path)


def test_concurrent_reads_of_one_object_download_it_once(tmp_path):
    """ Point 5: concurrent calls (not only one resolve_many) share one download. """
    (ptr,) = text_pointers(tmp_path, 1)
    store = SlowFetchStore(cache_dir=str(tmp_path / "cache"), sources=LocalSources(str(tmp_path)))
    results = []
    threads = [threading.Thread(target=lambda: results.append(store.resolve(ptr))) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(10)
    assert results == ['{"n": 1}'] * 4
    assert store.downloads == 1
    assert store._in_use == {} and store._fetching == {}


def test_a_file_removed_by_another_process_is_fetched_again(tmp_path, monkeypatch):
    """ Point 5: another process sharing the cache may trim between the fetch and the read. """
    (ptr,) = text_pointers(tmp_path, 1)
    store = SlowFetchStore(cache_dir=str(tmp_path / "cache"), sources=LocalSources(str(tmp_path)))
    real = DatasetStore._read
    calls = []

    def read(path, group, fmt=None):
        if not calls:
            os.remove(path)
        calls.append(path)
        return real(path, group, fmt)
    monkeypatch.setattr(store, "_read", read)
    assert store.resolve(ptr) == '{"n": 1}'
    assert store.downloads == 2


# --- Through the API, on a database (local connection) -------------------------------------------

@pytest.fixture()
def stored(client, network_with_data, tmp_path, monkeypatch):
    """
      One of the network's datasets moved to a store (a local stand-in), the way the migration
      does it: its value replaced by a pointer straight in the database.
    """
    import hydra_base
    from sqlalchemy import text as sql
    _, sha256 = write_text_file(str(tmp_path))
    store = DatasetStore(cache_dir=str(tmp_path / "cache"), sources=LocalSources(str(tmp_path)))
    monkeypatch.setattr(DatasetStore, "_instance", store)

    scenario = network_with_data.scenarios[0]
    rs = scenario.resourcescenarios[0]
    dataset_id = rs.dataset.id
    ptr = pointer("s3://store/datasets-v2/1.h5", sha256=sha256, fmt=TEXT_FORMAT)
    original = hydra_base.db.DBSession.execute(sql("SELECT value FROM tDataset WHERE id = :id"),
                                               {"id": dataset_id}).scalar()
    hydra_base.db.DBSession.execute(sql("UPDATE tDataset SET value = :v WHERE id = :id"),
                                    {"v": ptr, "id": dataset_id})
    hydra_base.db.DBSession.flush()
    hydra_base.db.DBSession.expire_all()

    class Stored:
        pass
    s = Stored()
    s.network, s.scenario, s.rs, s.dataset_id, s.pointer = network_with_data, scenario, rs, dataset_id, ptr
    yield s
    # The database is shared by the module's tests, and the next network reuses this dataset
    # (same value, same hash): put the value back before the real store (no map) can meet it.
    hydra_base.db.DBSession.rollback()
    hydra_base.db.DBSession.execute(sql("UPDATE tDataset SET value = :v WHERE id = :id"),
                                    {"v": original, "id": dataset_id})
    hydra_base.db.DBSession.flush()
    hydra_base.db.DBSession.expire_all()


@pytest.mark.local_only
class TestStoredValuesThroughTheAPI:

    def test_get_dataset(self, client, stored):
        assert client.get_dataset(stored.dataset_id).value == ORIGINAL

    def test_get_datasets(self, client, stored):
        (d,) = client.get_datasets([stored.dataset_id])
        assert d.value == ORIGINAL

    def test_search_datasets(self, client, stored):
        (d,) = client.search_datasets(dataset_id=stored.dataset_id, inc_val='Y')
        assert d.value == ORIGINAL
        (d,) = client.search_datasets(dataset_id=stored.dataset_id, inc_val='N')
        assert d.value is None

    def test_get_all_resource_data(self, client, stored):
        rows = [r for r in client.get_all_resource_data(stored.scenario.id) if r.dataset_id == stored.dataset_id]
        assert rows and all(r.value == ORIGINAL for r in rows)

    def test_get_scenario_attribute_data(self, client, stored):
        attr_id = stored.rs.resourceattr.attr_id
        rows = client.get_scenario_attribute_data(stored.scenario.id, [attr_id])
        ra_id = stored.rs.resource_attr_id
        assert [r.value for r in rows if r.id == ra_id] == [ORIGINAL]

    def test_get_network_with_data(self, client, stored):
        net = client.get_network(stored.network.id, include_data=True, scenario_ids=[stored.scenario.id])
        values = [rs.dataset.value for rs in net.scenarios[0].resourcescenarios
                  if rs.dataset.id == stored.dataset_id]
        assert values and all(v == ORIGINAL for v in values)

    def test_get_scenario_data(self, client, stored):
        values = [d.value for d in client.get_scenario_data(stored.scenario.id) if d.id == stored.dataset_id]
        assert values == [ORIGINAL]

    def test_a_failed_read_names_the_dataset(self, client, stored, tmp_path):
        os.remove(tmp_path / "store" / "datasets-v2" / "1.h5")
        with pytest.raises(Exception, match=f"Dataset {stored.dataset_id}"):
            client.get_all_resource_data(stored.scenario.id)

    def test_a_client_cant_write_a_pointer(self, client, stored):
        with pytest.raises(Exception, match="can't be a datasets store pointer"):
            client.add_dataset('dataframe', stored.pointer, None, {}, 'sneaky', flush=True)
        import hydra_base
        hydra_base.db.DBSession.rollback()

    def test_a_client_cant_bulk_write_a_pointer(self, client, stored):
        from hydra_base.lib.objects import Dataset as JSONDataset
        d = JSONDataset({"type": "dataframe", "name": "sneaky", "value": stored.pointer, "unit_id": None,
                         "metadata": {}})
        with pytest.raises(Exception, match="can't be a datasets store pointer"):
            client.bulk_insert_data([d])
        import hydra_base
        hydra_base.db.DBSession.rollback()


# Review of 6233ee11 ------------------------------------------------------------------------------

def _traceback_length(err):
    n, tb = 0, err.__traceback__
    while tb is not None:
        n, tb = n + 1, tb.tb_next
    return n


def test_a_stored_load_error_does_not_grow_its_traceback(tmp_path, monkeypatch):
    bad = tmp_path / "s3-buckets.json"
    bad.write_text("{not json")
    monkeypatch.setenv("HYDRA_S3_BUCKETS_FILE", str(bad))
    S3SourceMap.reset()
    try:
        with pytest.raises(S3SourceError) as first:
            S3SourceMap.get()
        stored = S3SourceMap._error
        length = _traceback_length(stored)
        for _ in range(5):
            with pytest.raises(S3SourceError):
                S3SourceMap.get()
        assert _traceback_length(stored) == length
        assert str(first.value) == str(stored)
    finally:
        S3SourceMap.reset()


@pytest.mark.parametrize("buckets", ["[]", '{"buckets": []}', '{"buckets": {"b": 1}}', '{"buckets": "x"}'])
def test_a_buckets_file_of_the_wrong_shape_is_an_error(tmp_path, buckets):
    f = tmp_path / "s3-buckets.json"
    f.write_text(buckets)
    with pytest.raises(S3SourceError, match="buckets map"):
        S3SourceMap(str(f), None)


@pytest.mark.parametrize("credentials", ["[]", '"x"', '{"c1": 1}'])
def test_a_credentials_file_of_the_wrong_shape_is_an_error(tmp_path, credentials):
    b, c = tmp_path / "s3-buckets.json", tmp_path / "s3-credentials.json"
    b.write_text(json.dumps({"buckets": {"b": {"credentials_id": "c1"}}}))
    c.write_text(credentials)
    with pytest.raises(S3SourceError, match="credentials file"):
        S3SourceMap(str(b), str(c))


def test_resolve_many_names_every_dataset_that_shares_a_failed_pointer(tmp_path):
    missing = pointer("s3://store/datasets-v2/71.h5", sha256="b" * 64, fmt=TEXT_FORMAT)
    store = DatasetStore(cache_dir=str(tmp_path / "cache"), sources=LocalSources(str(tmp_path)))
    with pytest.raises(DatasetStoreError) as err:
        store.resolve_many([(71, missing), (72, missing), (73, missing)])
    assert "Datasets 71, 72, 73" in str(err.value)
    with pytest.raises(DatasetStoreError, match=r"Dataset 5 \("):
        store.resolve_many([(5, missing)])
    # One dataset used by several resource scenarios is named once.
    with pytest.raises(DatasetStoreError, match=r"Dataset 5 \("):
        store.resolve_many([(5, missing), (5, missing), (5, missing)])


def test_a_value_that_is_not_a_pointer_needs_no_store(monkeypatch):
    from hydra_base.lib.storage.datasetstore import resolve_store_value

    def no_store():
        raise AssertionError("the store is not needed to read a value that is not a pointer")
    monkeypatch.setattr(DatasetStore, "get", staticmethod(no_store))
    for value in ("12.5", "[1, 2]", None, 3, b"bytes"):
        assert resolve_store_value(value, dataset_id=1) == value


@pytest.mark.skipif(not hasattr(os, "getuid"), reason="POSIX ownership and modes")
class TestCacheDirectory:

    def test_default_is_per_user_and_private(self, tmp_path, monkeypatch):
        monkeypatch.setattr("tempfile.tempdir", str(tmp_path))
        store = DatasetStore(sources=LocalSources(str(tmp_path)))
        assert store.cache_dir == str(tmp_path / f"hydra-datasets-cache-{os.getuid()}")
        _, _, sha256 = write_store_file(str(tmp_path))
        store.resolve(pointer("s3://store/datasets/1.h5", sha256=sha256))
        assert (os.stat(store.cache_dir).st_mode & 0o777) == 0o700

    @pytest.mark.parametrize("mode", [0o777, 0o770, 0o720, 0o702])
    def test_a_directory_others_can_write_to_is_refused(self, tmp_path, mode):
        cache = tmp_path / "cache"
        cache.mkdir()
        os.chmod(cache, mode)
        _, _, sha256 = write_store_file(str(tmp_path))
        # A file planted under the name of a hash is not used.
        (cache / f"{sha256}.h5").write_bytes(b"planted")
        store = DatasetStore(cache_dir=str(cache), sources=LocalSources(str(tmp_path)))
        with pytest.raises(DatasetStoreError, match="must be owned by"):
            store.resolve(pointer("s3://store/datasets/1.h5", sha256=sha256), dataset_id=1)

    def test_a_directory_of_another_user_is_refused(self, tmp_path, monkeypatch):
        cache = tmp_path / "cache"
        cache.mkdir(mode=0o700)
        _, _, sha256 = write_store_file(str(tmp_path))
        monkeypatch.setattr(os, "getuid", lambda: os.stat(cache).st_uid + 1)
        store = DatasetStore(cache_dir=str(cache), sources=LocalSources(str(tmp_path)))
        with pytest.raises(DatasetStoreError, match="must be owned by"):
            store.resolve(pointer("s3://store/datasets/1.h5", sha256=sha256))


def test_trim_removes_stale_partial_downloads_only(tmp_path):
    import time
    store = DatasetStore(cache_dir=str(tmp_path / "cache"), sources=LocalSources(str(tmp_path)))
    os.makedirs(store.cache_dir)
    stale, fresh = tmp_path / "cache" / "tmpold.part", tmp_path / "cache" / "tmpnew.part"
    stale.write_bytes(b"x")
    fresh.write_bytes(b"x")
    old = time.time() - 2 * 3600
    os.utime(stale, (old, old))
    store._trim()
    assert not stale.exists() and fresh.exists()
