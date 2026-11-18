"""
Mapping of exceptions to the wire error format.

Existing clients read ``faultcode`` and ``faultstring`` from the body of a
non-2xx response, so this format is part of the compatibility contract:

    {"faultcode": "HydraError 1234", "faultstring": "message"}
"""
from dataclasses import dataclass

from ..exceptions import HydraError, ResourceNotFoundError, PermissionError


@dataclass(frozen=True)
class Fault:
    status: int
    faultcode: str
    faultstring: str

    def body(self) -> dict:
        return {'faultcode': self.faultcode, 'faultstring': self.faultstring}


class AuthenticationFailed(Exception):
    """No valid session, or bad credentials."""


class UnknownFunction(Exception):
    pass


class BadRequest(Exception):
    """Arguments do not match the function's signature."""


def to_fault(exc: Exception) -> Fault:
    """
    Convert an exception raised while serving a request into a Fault. Anything
    unrecognised becomes a generic 500 so internal details are not leaked.
    """
    if isinstance(exc, AuthenticationFailed):
        return Fault(401, 'Client.AuthenticationError', 'Invalid authentication request')
    if isinstance(exc, UnknownFunction):
        return Fault(404, 'Client.UnknownFunction', str(exc))
    if isinstance(exc, BadRequest):
        return Fault(400, 'Client.BadRequest', str(exc))
    if isinstance(exc, PermissionError):
        return Fault(403, 'Client.AuthorizationError',
                     'You are not authorized to access this resource.')
    if isinstance(exc, ResourceNotFoundError):
        return Fault(404, 'NoObjectFoundError', exc.message)
    if isinstance(exc, HydraError):
        return Fault(500, 'HydraError %s' % exc.code, exc.message)
    return Fault(500, 'Server', 'Internal server error')
