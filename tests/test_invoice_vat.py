from datetime import date
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from src.db.models import Work
from src.invoice.builder import build_invoice_items
from src.tbank.client import send_invoice


@pytest.mark.parametrize('structure,unit', [
    ('ЮЛ - Контейнеры', None),
    ('ЮЛ - Вывоз мусора', 'м³'),
    ('ЮЛ - Почасовая работа', 'ч'),
])
@pytest.mark.parametrize('previous_vat', [None, 'None', '0', '20', '5'])
def test_new_invoice_items_use_five_percent_vat(structure, unit, previous_vat, monkeypatch):
    work = Work(id=1, date=date(2026, 12, 17), counterparty_name='Test',
                structure=structure, operation='Поступление по основной деятельности',
                object_count='2', sheet_row_hash='test', billing_unit=unit,
                volume=Decimal('2') if unit == 'м³' else None,
                tariff=Decimal('1000') if unit else None, revenue=Decimal('2000'))
    record = SimpleNamespace(price=Decimal('1000'), vat=previous_vat) if previous_vat is not None else None
    with patch('src.invoice.builder.prices_repo.get_by_counterparty_and_operation', return_value=record):
        items = build_invoice_items(MagicMock(), [work], counterparty_id=1)
    assert items
    assert all(item['vat'] == '5' for item in items)
    assert sum(Decimal(str(item['price'])) * Decimal(str(item['amount'])) for item in items) == Decimal('2000')
    monkeypatch.setenv('TBANK_TOKEN', 'test-token')
    monkeypatch.setenv('TBANK_API_URL', 'https://bank.example/api/v1')
    with patch('src.tbank.client.httpx.Client') as factory:
        client = factory.return_value.__enter__.return_value
        client.post.return_value.is_error = False
        client.post.return_value.json.return_value = {'invoiceId': 'test-id'}
        send_invoice(invoice_number='1', due_date=date(2026, 12, 20),
                     payer_name='Test', payer_inn='1234567890', payer_kpp='', items=items)
    payload = client.post.call_args.kwargs['json']
    assert all(item['vat'] == '5' for item in payload['items'])
    assert sum(Decimal(str(item['price'])) * Decimal(str(item['amount'])) for item in payload['items']) == Decimal('2000')
