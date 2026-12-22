"""Keep stale Sheets snapshots from duplicating a reassigned work."""
import hashlib
from sqlalchemy import column, table, select, inspect, DateTime


def rows_awaiting_counterparty_delivery(session, rows, read_at):
    if not inspect(session.connection()).has_table('work_counterparty_changes'):
        return set()
    changes = table('work_counterparty_changes', column('id'), column('from_name'), column('to_name'),
                    column('from_row_hash'), column('to_row_hash'), column('status'), column('delivered_at', DateTime()))
    found = {}
    # Separate indexed probes avoid a full scan across several OR conditions.
    for field, values in ((changes.c.from_row_hash, {r['sheet_row_hash'] for r in rows}),
                          (changes.c.to_row_hash, {r['sheet_row_hash'] for r in rows}),
                          (changes.c.to_name, {r['counterparty_name'] for r in rows})):
        values = sorted(values)
        for offset in range(0, len(values), 500):
            query = select(changes).where(field.in_(values[offset:offset + 500]))
            if field is changes.c.to_name:
                query = query.where(changes.c.status != 'sent')
            # A current, locking read sees ACKs committed after the initial Sheets read.
            for change in session.execute(query.order_by(changes.c.id).with_for_update()).mappings():
                found[change['id']] = change
    by_hash, pending_by_name = {}, {}
    for change in found.values():
        for value in (change['from_row_hash'], change['to_row_hash']):
            if value:
                by_hash.setdefault(value, {})[change['id']] = change
        if change['status'] != 'sent':
            pending_by_name.setdefault(change['to_name'], {}).update({change['id']: change})
    blocked = set()
    for row in rows:
        candidates = dict(by_hash.get(row['sheet_row_hash'], {}))
        candidates.update(pending_by_name.get(row['counterparty_name'], {}))
        for change in candidates.values():
            if row['sheet_row_hash'] == change['from_row_hash']:
                blocked.add(row['sheet_row_hash'])
            elif row['sheet_row_hash'] == change['to_row_hash']:
                if change['status'] != 'sent' or change['delivered_at'] >= read_at.replace(microsecond=0):
                    blocked.add(row['sheet_row_hash'])
            elif change['status'] != 'sent' and row['counterparty_name'] == change['to_name']:
                values = [row['date'], change['from_name'], row.get('source_note', row.get('note') or ''),
                          row.get('structure') or '', row.get('operation') or '', row.get('object_count') or '1']
                if hashlib.sha256('|'.join(values).encode()).hexdigest() == change['from_row_hash']:
                    blocked.add(row['sheet_row_hash'])
    return blocked
