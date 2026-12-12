"""Import direct sheet volume edits into the report's audit trail."""
import json
import hashlib
from src.sheets.reader import _clean_cell
from datetime import datetime
from decimal import Decimal
from sqlalchemy import text, table, column, select, and_, DateTime, func


def lock_reports(session, keys):
    reports = table('bunker_pickup_reports', *[column(name) for name in (
        'id', 'submission_key', 'report_type', 'trip_volume_m3', 'corrected_volume_m3', 'volume_revision', 'sheet_row', 'sheets_status')])
    corrections = table('bunker_pickup_volume_corrections', column('report_id'), column('revision'), column('delivered_at', DateTime()))
    items = table('bunker_pickup_items', column('report_id'), column('estimated_volume_m3'))
    bunker_volume = select(func.sum(items.c.estimated_volume_m3)).where(items.c.report_id == reports.c.id).scalar_subquery().label('bunker_volume_m3')
    joined = reports.outerjoin(corrections, and_(reports.c.id == corrections.c.report_id, reports.c.volume_revision == corrections.c.revision))
    found = {}
    for offset in range(0, len(keys), 500):
        rows = session.execute(select(reports, corrections.c.delivered_at.label('volume_updated_at'), bunker_volume).select_from(joined).where(reports.c.submission_key.in_(keys[offset:offset + 500])).order_by(reports.c.submission_key).with_for_update()).mappings()
        found.update((row['submission_key'], row) for row in rows)
    return found


def record_source_volume(session, report, volume):
    if report is None or report['report_type'] not in ('trip', 'bunker') or volume is None:
        return
    previous = report['corrected_volume_m3'] if report['corrected_volume_m3'] is not None else report['trip_volume_m3']
    if previous is None and report['report_type'] == 'bunker':
        previous = report['bunker_volume_m3']
    if previous is None or Decimal(str(previous)) == volume:
        return
    if report['sheets_status'] != 'sent':
        return
    revision = report['volume_revision'] + 1
    row = json.loads(report['sheet_row'])
    row['Объём, м³'] = str(volume)
    session.execute(text("UPDATE bunker_pickup_reports SET corrected_volume_m3 = :volume, volume_revision = :revision, sheet_row = :row WHERE id = :id"),
                    {'volume': str(volume), 'revision': revision, 'row': json.dumps(row, ensure_ascii=False), 'id': report['id']})
    session.execute(text("INSERT INTO bunker_pickup_volume_corrections (report_id, revision, from_volume, to_volume, source, reason, created_at, delivered_at) "
                         "VALUES (:report, :revision, :previous, :volume, 'sheets', :reason, :now, :now)"),
                    {'report': report['id'], 'revision': revision, 'previous': str(previous), 'volume': str(volume),
                     'reason': 'Изменение объёма в Google-таблице', 'now': datetime.now()})


def original_work_hash(report, key):
    row = json.loads(report['sheet_row'])
    if not all(name in row for name in ('Дата', 'Контрагент', 'Структура', 'Операция', 'Объект')):
        return None
    note = str(row.get('Примечание') or '').strip() + f' [ВЫВОЗ:{key}]'
    values = [row['Дата'], row['Контрагент'], note.strip(), row['Структура'], row['Операция'], row['Объект']]
    return hashlib.sha256('|'.join(_clean_cell(value) for value in values).encode()).hexdigest()
