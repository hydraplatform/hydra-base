"""user_sessions

Opaque login sessions (hashed tokens) replacing the pickled Beaker session
cache. Existing Beaker sessions are not migrated: users log in again.

Revision ID: c3a91d5e7f20
Revises: b7f3e1a92c44
Create Date: 2026-11-18 00:00:00.000000

"""
from alembic import op
import sqlalchemy as sa

revision = 'c3a91d5e7f20'
down_revision = 'b7f3e1a92c44'
branch_labels = None
depends_on = None


def upgrade():
    inspector = sa.inspect(op.get_bind())
    if 'tUserSession' in inspector.get_table_names():
        return  #already created by the application's create_all
    op.create_table(
        'tUserSession',
        sa.Column('token_hash', sa.String(64), primary_key=True, nullable=False),
        sa.Column('user_id', sa.Integer(), sa.ForeignKey('tUser.id', ondelete='CASCADE'), nullable=False),
        sa.Column('cr_date', sa.DateTime(), nullable=False),
        sa.Column('last_seen', sa.DateTime(), nullable=False),
        sa.Column('expires_at', sa.DateTime(), nullable=True),
    )
    op.create_index('ix_tUserSession_user_id', 'tUserSession', ['user_id'])
    op.create_index('ix_tUserSession_expires_at', 'tUserSession', ['expires_at'])


def downgrade():
    op.drop_table('tUserSession')
