import pytest

from hydra_base.api import registry as reg
from hydra_base.api.registry import Registry, RegistryError, describe
from hydra_base.api import manifest
from hydra_base.api.errors import to_fault, AuthenticationFailed, UnknownFunction
from hydra_base.exceptions import HydraError, ResourceNotFoundError, PermissionError
from hydra_base.util.permissions import required_perms


@pytest.fixture()
def fresh(monkeypatch):
    r = Registry()
    monkeypatch.setattr(reg, 'registry', r)
    return r


def _expose_into(r, func, **opts):
    r.register(describe(func, **opts))
    return func


def test_describe_excludes_kwargs_and_user_id():
    def get_thing(thing_id, include_x=False, user_id=None, **kwargs):
        pass
    e = describe(get_thing)
    assert e.param_names == ('thing_id', 'include_x')
    assert e.params[0].required and not e.params[1].required
    assert e.params[1].default is False
    assert e.accepts_user_id


def test_describe_sees_through_decorators():
    @required_perms('get_project')
    def get_thing(thing_id, **kwargs):
        pass
    assert describe(get_thing).param_names == ('thing_id',)


def test_auth_function_must_accept_user_id():
    def nokw(a):
        pass
    with pytest.raises(RegistryError):
        describe(nokw)
    assert describe(nokw, auth=False).auth is False


def test_varargs_rejected():
    def f(*args, **kwargs):
        pass
    with pytest.raises(RegistryError):
        describe(f)


def test_expose_returns_function_unchanged(fresh):
    def f(a, **kwargs):
        return a
    assert reg.expose(f) is f
    assert f(3) == 3
    assert 'f' in fresh


def test_duplicate_name_rejected(fresh):
    def f(a, **kw): pass
    def g(a, **kw): pass
    _expose_into(fresh, f, name='x')
    with pytest.raises(RegistryError):
        _expose_into(fresh, g, name='x')


def test_aliases_and_entries(fresh):
    def f(a, **kw): pass
    _expose_into(fresh, f, aliases=('old_f',))
    assert fresh.get('old_f') is fresh.get('f')
    assert len(fresh) == 1
    assert fresh.names() == ['f', 'old_f']


def test_legacy_params_must_exist():
    def f(a, **kw): pass
    with pytest.raises(RegistryError):
        describe(f, legacy_params={'old': 'missing'})


def _m(**fns):
    return {'manifest_version': 1, 'functions': fns}


def _fn(params, aliases=(), legacy=None):
    return {'params': params, 'auth': True, 'aliases': list(aliases),
            'legacy_params': legacy or {}, 'deprecated': None}


def _p(name, required=False, default=None):
    return {'name': name, 'required': required, 'default': default}


def test_manifest_roundtrip(fresh):
    def f(a, b=2, **kw): pass
    _expose_into(fresh, f)
    m = manifest.build_manifest(fresh)
    assert m['functions']['f']['params'] == [_p('a', True), _p('b', False, 2)]
    assert manifest.dumps(m).endswith('\n')


def test_additions_are_not_breaking():
    old = _m(f=_fn([_p('a', True)]))
    new = _m(f=_fn([_p('a', True), _p('b', False, 1)]), g=_fn([]))
    assert manifest.breaking_changes(old, new) == []


def test_breaking_changes_detected():
    old = _m(f=_fn([_p('a', True), _p('b', False, 1)]), gone=_fn([]))
    new = _m(f=_fn([_p('c', True), _p('b', False, 2)]))
    problems = manifest.breaking_changes(old, new)
    assert len(problems) == 4
    assert any('removed function: gone' in p for p in problems)
    assert any('parameter removed or renamed: a' in p for p in problems)
    assert any('new required parameter: c' in p for p in problems)
    assert any('default of b changed' in p for p in problems)


def test_rename_with_legacy_params_is_compatible():
    old = _m(f=_fn([_p('a', True)]))
    new = _m(f=_fn([_p('c', True)], legacy={'a': 'c'}))
    assert manifest.breaking_changes(old, new) == []


def test_removed_function_ok_if_alias():
    old = _m(f=_fn([]))
    new = _m(g=_fn([], aliases=['f']))
    assert manifest.breaking_changes(old, new) == []


def test_fault_mapping():
    assert to_fault(AuthenticationFailed()).status == 401
    assert to_fault(UnknownFunction('x')).status == 404
    assert to_fault(PermissionError('x')).status == 403
    nf = to_fault(ResourceNotFoundError('missing'))
    assert nf.status == 404 and nf.body() == {'faultcode': 'NoObjectFoundError',
                                              'faultstring': 'missing'}
    h = to_fault(HydraError('boom'))
    assert h.faultcode.startswith('HydraError ') and h.faultstring == 'boom'
    generic = to_fault(RuntimeError('secret detail'))
    assert generic.status == 500 and 'secret' not in generic.faultstring
