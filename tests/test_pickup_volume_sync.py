import importlib.util
import json
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch, Mock

import pytest
from sqlalchemy import create_engine, text, select, func, inspect
from sqlalchemy.orm import Session

from src.db.models import Work
from src.db.repos.works import get_uninvoiced_by_counterparty, get_uninvoiced_by_counterparty_for_update, update_invoice_id
from src.sheets.sync import sync_sheets_to_mysql
from src.sheets.reader import read_works

KEY = '12345678-1234-1234-1234-123456789abc'


@pytest.fixture
def session():
    engine = create_engine('sqlite://')
    Work.__table__.create(engine)
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE bunker_pickup_items(report_id INT, estimated_volume_m3 NUMERIC)"))
        conn.execute(text("CREATE TABLE bunker_pickup_reports(id INTEGER PRIMARY KEY, submission_key TEXT UNIQUE, report_type TEXT, trip_volume_m3 NUMERIC, corrected_volume_m3 NUMERIC, volume_revision INT DEFAULT 0, sheet_row TEXT, sheets_status TEXT)"))
        conn.execute(text("CREATE TABLE bunker_pickup_volume_corrections(id INTEGER PRIMARY KEY, report_id INT, revision INT, from_volume NUMERIC, to_volume NUMERIC, source TEXT, reason TEXT, created_at TEXT, delivered_at TEXT, UNIQUE(report_id,revision))"))
        conn.execute(text("INSERT INTO bunker_pickup_reports(id,submission_key,report_type,trip_volume_m3,sheet_row,sheets_status) VALUES(1,:key,'trip',30,:row,'sent')"),
                     {'key': KEY, 'row': json.dumps({'Объём, м³': '30'})})
    with Session(engine) as session:
        yield session


def row(volume='36', hash='original'):
    return {'date': '01.10.2026', 'counterparty_name': 'Клиент', 'structure': 'ЮЛ - Вывоз мусора',
            'operation': 'Поступление по основной деятельности', 'object_count': '1', 'sheet_row_hash': hash,
            'pickup_submission_key': KEY, 'note': 'Площадка', 'volume': volume, 'billing_unit': 'м³', 'tariff': '1200',
            'revenue': str(Decimal(volume) * 1200)}


def seed(session, **changes):
    data = dict(id=1, date=date(2026, 10, 1), counterparty_name='Клиент', volume=Decimal('30'), tariff=Decimal('1200'),
                revenue=Decimal('36000'), sheet_row_hash='original', invoice_id=None, billing_unit='м³')
    data.update(changes)
    session.add(Work(**data))
    session.commit()


def sync(session, record):
    session.execute(text("UPDATE bunker_pickup_volume_corrections SET delivered_at='2000-01-01 00:00:00'"))
    session.commit()
    with patch('src.sheets.sync.get_session', return_value=session), patch('src.sheets.sync.read_counterparties', return_value=[]), \
         patch('src.sheets.sync.read_works', return_value=[record]):
        return sync_sheets_to_mysql()


def test_legacy_work_links_once_then_note_changes_do_not_duplicate_it(session):
    seed(session)
    assert sync(session, row()) == 0
    assert sync(session, dict(row('40', 'changed-note-hash'), note='Уточнённая площадка')) == 0
    work = session.get(Work, 1)
    assert work.pickup_submission_key == KEY
    assert work.volume == Decimal('40') and work.revenue == Decimal('48000')
    assert work.sheet_row_hash == 'changed-note-hash'
    assert session.scalar(select(func.count()).select_from(Work)) == 1
    history = session.execute(text('SELECT * FROM bunker_pickup_volume_corrections ORDER BY revision')).mappings().all()
    assert len(history) == 2 and history[0]['source'] == 'sheets'
    assert history[0]['from_volume'] == 30 and history[1]['to_volume'] == 40


def test_issued_volume_stays_frozen_and_new_source_change_reopens_review(session):
    seed(session, invoice_id=7)
    sync(session, row())
    work = session.get(Work, 1)
    assert work.volume == Decimal('30') and work.revenue == Decimal('36000')
    assert work.invoice_review_required
    assert json.loads(work.invoice_review_details)['revenue_after'] == '43200.00'
    work.invoice_review_required = False
    session.commit()
    sync(session, row())
    assert not session.get(Work, 1).invoice_review_required
    sync(session, row('30'))  # Back to the issued snapshot.
    sync(session, row())  # A new edit to the previously reviewed value must warn again.
    assert session.get(Work, 1).invoice_review_required


def test_queued_correction_is_not_overwritten_or_eligible_for_invoicing(session):
    seed(session, pickup_submission_key=KEY, volume_sync_pending=True)
    sync(session, row())
    assert session.get(Work, 1).volume == Decimal('30')
    assert get_uninvoiced_by_counterparty(session, 'Клиент') == []
    assert get_uninvoiced_by_counterparty_for_update(session, 'Клиент') == []
    assert update_invoice_id(session, [1], 7) == 0


def test_reader_revisits_old_marked_reports_and_rejects_duplicate_ids():
    headers = ['Дата', 'Контрагент', 'Примечание', 'Структура', 'Операция', 'Объект', 'Выручка', 'Объём, м³', 'Единица тарифа', 'Тариф на дату вывоза']
    values = ['01.10.2026', 'Клиент', f'Площадка [ВЫВОЗ:{KEY}]', 'ЮЛ - Вывоз мусора', 'Поступление по основной деятельности', '1', '43200', '36', 'м³', '1200']
    client = Mock()
    sheet = client.open_by_key.return_value.get_worksheet_by_id.return_value
    sheet.get_all_records.side_effect = ValueError("Header fallback")
    sheet.get_all_values.return_value = [headers, values]
    with patch('src.sheets.reader.get_sheets_client', return_value=client), patch('src.sheets.reader._load_schema', return_value={'google_sheet_url': 'https://docs.google.com/spreadsheets/d/s/edit#gid=7'}):
        records = read_works(last_date=date(2026, 12, 12))
        assert len(records) == 1 and records[0]['pickup_submission_key'] == KEY
        sheet.get_all_values.return_value = [headers, values, values]
        with pytest.raises(ValueError, match='повторные'):
            read_works()


def test_migration_adds_indexed_identity_idempotently():
    from alembic.migration import MigrationContext
    from alembic.operations import Operations
    path = Path(__file__).parents[1] / 'migrations/versions/025_add_pickup_work_identity.py'
    spec = importlib.util.spec_from_file_location('pickup_identity_migration', path)
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)
    engine = create_engine('sqlite://')
    with engine.begin() as conn:
        conn.execute(text('CREATE TABLE works(id INTEGER PRIMARY KEY, counterparty_name TEXT, date DATE, invoice_id INT)'))
        migration.op = Operations(MigrationContext.configure(conn))
        migration.upgrade()
        migration.upgrade()
        assert {'uq_works_pickup_submission', 'idx_works_invoice_review'} <= {i['name'] for i in inspect(conn).get_indexes('works')}


def test_source_snapshot_read_before_delivery_cannot_undo_that_correction(session):
    seed(session, pickup_submission_key=KEY)
    def read_old_snapshot(**kwargs):
        session.execute(text("INSERT INTO bunker_pickup_volume_corrections(report_id,revision,from_volume,to_volume,delivered_at) VALUES(1,1,30,36,:time)"),
                        {'time': (datetime.now() + timedelta(seconds=5)).isoformat(' ')})
        session.execute(text("UPDATE bunker_pickup_reports SET volume_revision=1,corrected_volume_m3=36 WHERE id=1"))
        session.execute(text("UPDATE works SET volume=36,revenue=43200 WHERE id=1"))
        return [row('30')]
    with patch('src.sheets.sync.get_session', return_value=session), patch('src.sheets.sync.read_counterparties', return_value=[]), \
         patch('src.sheets.sync.read_works', side_effect=read_old_snapshot):
        sync_sheets_to_mysql()
    assert session.get(Work,1).volume == Decimal('36')
    assert session.get(Work,1).revenue == Decimal('43200')


def test_first_stable_link_survives_note_edit_before_the_first_sync(session):
    import hashlib
    original = {'Дата': '01.10.2026', 'Контрагент': 'Клиент', 'Примечание': 'Площадка',
                'Структура': 'ЮЛ - Вывоз мусора', 'Операция': 'Поступление по основной деятельности', 'Объект': '1'}
    values = [original['Дата'], original['Контрагент'], f'Площадка [ВЫВОЗ:{KEY}]', original['Структура'], original['Операция'], '1']
    old_hash = hashlib.sha256('|'.join(values).encode()).hexdigest()
    seed(session, sheet_row_hash=old_hash)
    session.execute(text('UPDATE bunker_pickup_reports SET sheet_row=:row WHERE id=1'), {'row': json.dumps(original)})
    session.commit()
    assert sync(session, dict(row(hash='note-edited-in-sheets'), note='Уточнённая площадка')) == 0
    assert session.scalar(select(func.count()).select_from(Work)) == 1
    assert session.get(Work,1).pickup_submission_key == KEY


def test_bunker_explicit_volume_survives_sync_without_changing_billing(session):
    seed(session, volume=Decimal('8'), revenue=Decimal('2000'), tariff=None, billing_unit=None, object_count='1')
    session.execute(text("UPDATE bunker_pickup_reports SET report_type='bunker',trip_volume_m3=NULL WHERE id=1"))
    session.execute(text('INSERT INTO bunker_pickup_items VALUES(1,8)'))
    session.commit()
    record = dict(row('10'), structure='ЮЛ - Контейнеры', billing_unit='', tariff='', revenue='2000')
    sync(session,record)
    work=session.get(Work,1)
    assert work.volume==Decimal('10') and work.revenue==Decimal('2000')
    assert work.tariff is None and work.billing_unit is None and work.object_count=='1'
    session.execute(text('UPDATE works SET invoice_id=7 WHERE id=1'))
    session.commit()
    sync(session,dict(record,volume='12'))
    work=session.get(Work,1)
    assert work.volume==Decimal('10') and work.revenue==Decimal('2000')
    assert work.invoice_review_required
    assert json.loads(work.invoice_review_details)['revenue_after']=='2000.00'
    work.invoice_review_required=False;session.commit()
    sync(session,dict(record,volume='12'))
    assert not session.get(Work,1).invoice_review_required


@pytest.mark.parametrize('kind', ['report_counterparty', 'work_counterparty', 'work_report_link'])
def test_identity_conflict_is_logged_and_other_rows_commit(session, caplog, kind):
    seed(session, invoice_id=7)
    expected='Клиент'
    if kind=='report_counterparty':
        expected='Контрагент фотоотчёта'
        session.execute(text('UPDATE bunker_pickup_reports SET sheet_row=:row WHERE id=1'), {'row':json.dumps({'Контрагент':expected,'Объём, м³':'30'})})
    elif kind=='work_counterparty':
        expected='Контрагент работы'
        session.execute(text('UPDATE works SET counterparty_name=:name WHERE id=1'),{'name':expected})
    else:
        session.execute(text("UPDATE works SET pickup_submission_key='22345678-1234-1234-1234-123456789abc' WHERE id=1"))
    session.add(Work(id=2,date=date(2026,10,1),counterparty_name='Клиент',sheet_row_hash='valid-existing',volume=30,tariff=1200,revenue=36000))
    session.commit()
    before=dict(session.execute(text('SELECT * FROM works WHERE id=1')).mappings().one())
    records=[dict(row('40'),sheet_row_number=1238), dict(row('36','valid-existing'),pickup_submission_key=None,sheet_row_number=1239),
             dict(row('40','valid-new'),pickup_submission_key=None,sheet_row_number=1240)]
    with patch('src.sheets.sync.get_session',return_value=session), patch('src.sheets.sync.read_counterparties',return_value=[]), \
         patch('src.sheets.sync.read_works',return_value=records),caplog.at_level('INFO'):
        added=sync_sheets_to_mysql()
    assert added==1
    assert dict(session.execute(text('SELECT * FROM works WHERE id=1')).mappings().one())==before
    assert session.get(Work,2).volume==Decimal('36')
    assert session.scalar(select(func.count()).select_from(Work))==3
    assert session.scalar(text('SELECT COUNT(*) FROM bunker_pickup_volume_corrections'))==0
    assert session.scalar(text('SELECT corrected_volume_m3 FROM bunker_pickup_reports WHERE id=1')) is None
    assert '1238' in caplog.text and 'фотоотчёт=1' in caplog.text
    assert "контрагент таблицы='Клиент'" in caplog.text
    assert expected in caplog.text
    assert 'конфликтных строк пропущено 1' in caplog.text


def test_unexpected_database_error_still_aborts_and_rolls_back(session):
    seed(session)
    with patch('src.sheets.sync.get_session',return_value=session), patch('src.sheets.sync.read_counterparties',return_value=[]), \
         patch('src.sheets.sync.read_works',return_value=[row()]), patch('src.sheets.sync.record_source_volume',side_effect=RuntimeError('unexpected database failure')):
        with pytest.raises(RuntimeError,match='unexpected database failure'):
            sync_sheets_to_mysql()
    assert session.get(Work,1).volume==Decimal('30')


@pytest.mark.parametrize('fallback,expected_row', [(False,3),(True,4)])
def test_reader_preserves_physical_sheet_row_numbers(fallback, expected_row):
    headers=['Дата','Контрагент','Примечание','Структура','Операция','Объект','Выручка','Объём, м³','Единица тарифа','Тариф на дату вывоза']
    values=['23.11.2026','Клиент','Площадка','ЮЛ - Контейнеры','Поступление по основной деятельности','1','2000','8','','']
    client=Mock()
    sheet=client.open_by_key.return_value.get_worksheet_by_id.return_value
    if fallback:
        sheet.get_all_records.side_effect=ValueError('Header on second row')
        sheet.get_all_values.return_value=[['Сводная таблица'],headers,[],values]
    else:
        sheet.get_all_records.return_value=[dict.fromkeys(headers,''),dict(zip(headers,values))]
    with patch('src.sheets.reader.get_sheets_client',return_value=client),patch('src.sheets.reader._load_schema',return_value={'google_sheet_url':'https://docs.google.com/spreadsheets/d/s/edit#gid=7'}):
        result=read_works()
    assert len(result)==1 and result[0]['sheet_row_number']==expected_row


def test_conflict_log_quotes_counterparty_names_without_log_injection(caplog):
    from src.sheets.sync import _log_identity_conflict
    with caplog.at_level('WARNING'):
        _log_identity_conflict(dict(row(),counterparty_name='Клиент\nПоддельная запись',sheet_row_number=15),
                               'Контрагент не совпадает',expected_counterparty='Исходный клиент')
    message=caplog.records[-1].getMessage()
    assert len(message.splitlines())==1
    assert 'Клиент\\nПоддельная запись' in message and 'Исходный клиент' in message


@pytest.mark.parametrize('before,after', [
    ('ЮЛ - Почасовая работа', 'ЮЛ - Аренда техники'),
    ('ЮЛ - Аренда техники', 'ЮЛ - Почасовая работа'),
])
def test_rental_structure_rename_without_marker_keeps_invoiced_work_identity(session, before, after):
    import hashlib
    raw_note = 'Площадка [ПЛ:abc12345678]'
    def identity(structure):
        return hashlib.sha256(f'11.12.2026|Клиент|{raw_note}|{structure}|Поступление по основной деятельности|2.5'.encode()).hexdigest()
    seed(session, structure=before, operation='Поступление по основной деятельности', object_count='2.5',
         date=date(2026, 12, 11), volume=None, tariff=Decimal('4000'), revenue=Decimal('10000'),
         billing_unit='ч', sheet_row_hash=identity(before), invoice_id=99)
    record = dict(date='11.12.2026', counterparty_name='Клиент', source_note=raw_note, note='Площадка',
                  structure=after, operation='Поступление по основной деятельности', object_count='2.5',
                  sheet_row_hash=identity(after), billing_unit='ч', tariff='4000', revenue='10000')
    assert sync(session, record) == 0
    assert sync(session, record) == 0
    work = session.get(Work, 1)
    assert work.structure == 'ЮЛ - Аренда техники'
    assert work.sheet_row_hash == identity(after)
    assert work.invoice_id == 99 and work.revenue == Decimal('10000')
    assert session.scalar(select(func.count()).select_from(Work)) == 1
