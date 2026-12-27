from datetime import date
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from src.db.models import Work
from src.invoice.builder import build_invoice_items, build_invoice_comment
from src.sheets.sync import _prepare_work_note_and_volume


def hourly(id=1, hours='2.5', tariff='1500'):
    return Work(id=id, date=date(2026, 12, 11), counterparty_name='Клиент',
                structure='ЮЛ - Почасовая работа', operation='Поступление по основной деятельности',
                object_count=hours, sheet_row_hash=str(id), billing_unit='ч',
                tariff=Decimal(tariff), revenue=Decimal(hours)*Decimal(tariff), note='Площадка')


@pytest.mark.parametrize('structure', ['ЮЛ - Почасовая работа', 'ЮЛ - Аренда техники'])
def test_hourly_invoice_uses_hours_and_snapshot_tariff(structure):
    works = [hourly(), hourly(2, '1.25')]
    for work in works:
        work.structure = structure
    with patch('src.invoice.builder.prices_repo.get_by_counterparty_and_operation', return_value=SimpleNamespace(price=999, vat='None')):
        items = build_invoice_items(MagicMock(), works, counterparty_id=1)
    assert len(items) == 1
    assert items[0]['name'] == 'Аренда техники'
    assert items[0]['amount'] == 3.75
    assert items[0]['price'] == 1500
    assert items[0]['unit'] == 'ч'
    assert items[0]['amount'] * items[0]['price'] == 5625


def test_hourly_tariff_changes_split_invoice_items():
    with patch('src.invoice.builder.prices_repo.get_by_counterparty_and_operation', return_value=None):
        items = build_invoice_items(MagicMock(), [hourly(), hourly(2, '1', '2000')], counterparty_id=1)
    assert [(i['amount'], i['price']) for i in items] == [(2.5, 1500), (1, 2000)]


@pytest.mark.parametrize('name,value', [('object_count', None), ('object_count', '-1'), ('tariff', None), ('revenue', None), ('revenue', Decimal('1')), ('billing_unit', None)])
def test_missing_or_inconsistent_snapshot_blocks_invoice(name, value):
    work = hourly()
    setattr(work, name, value)
    with pytest.raises(ValueError):
        build_invoice_items(MagicMock(), [work], counterparty_id=1)


def test_hourly_sync_does_not_invent_volume():
    assert _prepare_work_note_and_volume({'structure': 'ЮЛ - Почасовая работа', 'note': 'Площадка', 'billing_unit': 'ч', 'object_count': '2.5'}) == ('Площадка', None)


def test_hourly_comment_uses_hours_without_cubic_meters():
    comment = build_invoice_comment([hourly()], report_period_from=date(2026, 12, 1), report_period_to=date(2026, 12, 11))
    assert '2.5 ч' in comment
    assert 'м3' not in comment
