"""Detect source changes without changing issued financial snapshots."""
import hashlib
import json
from decimal import Decimal


def record_invoice_difference(work, volume, tariff, revenue):
    values = [format(Decimal(str(v)), '.2f') if v is not None else None for v in (volume, tariff, revenue)]
    signature = hashlib.sha256('|'.join([str(work.invoice_id), *[v if v is not None else 'null' for v in values]]).encode()).hexdigest()
    baseline = [work.volume, work.tariff, work.revenue]
    if all(v is not None for v in baseline) and values == [format(Decimal(str(v)), '.2f') for v in baseline]:
        work.invoice_review_signature = signature
        return
    if work.invoice_review_signature == signature:
        return
    work.invoice_review_required = True
    work.invoice_review_signature = signature
    work.invoice_review_details = json.dumps({
        'invoice_id': work.invoice_id,
        'volume_before': str(work.volume), 'volume_after': values[0],
        'tariff_before': str(work.tariff), 'tariff_after': values[1],
        'revenue_before': str(work.revenue), 'revenue_after': values[2],
    }, ensure_ascii=False)
