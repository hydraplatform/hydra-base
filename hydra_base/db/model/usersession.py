from .base import *

__all__ = ['UserSession']


class UserSession(Base):
    """
        A login session. The session token itself is never stored: only its
        SHA-256 hash, so a copy of the database cannot be used to log in.
        Deleting a row revokes the session.
    """

    __tablename__ = 'tUserSession'

    token_hash = Column(String(64), primary_key=True, nullable=False)
    user_id = Column(Integer(), ForeignKey('tUser.id', ondelete='CASCADE'), nullable=False, index=True)
    cr_date = Column(DateTime, nullable=False)
    last_seen = Column(DateTime, nullable=False)
    expires_at = Column(DateTime, nullable=True, index=True)  #absolute limit; NULL = none
