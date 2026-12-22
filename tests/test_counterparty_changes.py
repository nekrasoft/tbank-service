from datetime import datetime, timedelta
import hashlib

from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

from src.sheets.counterparty_changes import rows_awaiting_counterparty_delivery


def test_stale_and_pending_snapshots_do_not_duplicate_reassigned_work():
    engine = create_engine('sqlite://')
    row = dict(date='14.12.2026', counterparty_name='New', source_note='Note [ПЛ:token]',
               structure='Structure', operation='Operation', object_count='1')
    def hash_for(name):
        return hashlib.sha256(f"14.12.2026|{name}|Note [ПЛ:token]|Structure|Operation|1".encode()).hexdigest()
    row['sheet_row_hash'] = hash_for('New')
    read_at = datetime(2026, 12, 22, 12)
    with Session(engine) as session:
        session.execute(text('CREATE TABLE work_counterparty_changes(id INTEGER PRIMARY KEY, from_name TEXT, to_name TEXT, from_row_hash TEXT, to_row_hash TEXT, status TEXT, delivered_at DATETIME)'))
        session.execute(text("INSERT INTO work_counterparty_changes VALUES(1,'Old','New',:old,NULL,'sending',NULL)"), {'old': hash_for('Old')})
        assert rows_awaiting_counterparty_delivery(session, [row], read_at) == {row['sheet_row_hash']}
        session.execute(text("UPDATE work_counterparty_changes SET status='sent',to_row_hash=:new,delivered_at=:at"), {'new': row['sheet_row_hash'], 'at': read_at + timedelta(seconds=1)})
        assert rows_awaiting_counterparty_delivery(session, [row], read_at) == {row['sheet_row_hash']}
        assert rows_awaiting_counterparty_delivery(session, [row], read_at + timedelta(seconds=2)) == set()
        row['counterparty_name'] = 'Old'; row['sheet_row_hash'] = hash_for('Old')
        assert rows_awaiting_counterparty_delivery(session, [row], read_at + timedelta(seconds=2)) == {row['sheet_row_hash']}
