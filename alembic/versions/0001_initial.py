"""Initial schema: events, processed_events, event_attempts,
dead_letter_events, event_handlers, outbox_events, payment_ledger,
order_projections, replay_history (with unique constraints + indexes
defined on the SQLAlchemy models)."""
from alembic import op

from app.models import Base

revision = "0001_initial"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    Base.metadata.create_all(bind=op.get_bind())


def downgrade() -> None:
    Base.metadata.drop_all(bind=op.get_bind())
