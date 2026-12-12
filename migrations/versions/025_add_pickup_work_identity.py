"""Stable pickup identity, correction delivery lock and invoice review."""
from alembic import op
import sqlalchemy as sa

revision = '025'
down_revision = '024'
branch_labels = None
depends_on = None


def upgrade():
    inspector = sa.inspect(op.get_bind())
    columns = {c['name'] for c in inspector.get_columns('works')}
    additions = [
        sa.Column('pickup_submission_key', sa.String(36), nullable=True),
        sa.Column('volume_sync_pending', sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column('invoice_review_required', sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column('invoice_review_details', sa.Text(), nullable=True),
        sa.Column('invoice_review_signature', sa.String(64), nullable=True),
        sa.Column('invoice_review_resolved_at', sa.DateTime(), nullable=True),
        sa.Column('invoice_review_resolved_by', sa.BigInteger(), nullable=True),
        sa.Column('invoice_review_resolution', sa.Text(), nullable=True),
    ]
    for column in additions:
        if column.name not in columns:
            op.add_column('works', column)
    inspector = sa.inspect(op.get_bind())
    names = {i['name'] for i in inspector.get_indexes('works')} | {i['name'] for i in inspector.get_unique_constraints('works')}
    if 'uq_works_pickup_submission' not in names:
        op.create_index('uq_works_pickup_submission', 'works', ['pickup_submission_key'], unique=True)
    if 'idx_works_invoice_ready' not in names:
        op.create_index('idx_works_invoice_ready', 'works', ['invoice_id', 'volume_sync_pending', 'counterparty_name', 'date'])
    if 'idx_works_invoice_review' not in names:
        op.create_index('idx_works_invoice_review', 'works', ['invoice_review_required'])


def downgrade():
    # Preserve correction state and historical identity during a code rollback.
    pass
