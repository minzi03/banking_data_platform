"""Publish a deterministic simulated settlement to the demo SFTP inbox."""

from contextlib import closing, suppress
from io import BytesIO
from uuid import uuid4

from data_generator.daily import bounds

QUERY = """
COPY (
    WITH totals AS (
        SELECT merchant_id, currency,
               coalesce(sum(amount) FILTER (WHERE status='SUCCESS'),0) AS gross,
               count(*) FILTER (WHERE status='SUCCESS') AS cnt
        FROM digital_banking.online_transaction
        WHERE merchant_id IS NOT NULL AND payment_channel IN ('QR','POS')
          AND transaction_date >= %s AND transaction_date < %s
        GROUP BY merchant_id, currency
    )
    SELECT 'STL' || %s || merchant_id || currency AS settlement_id,
           merchant_id, %s AS settlement_date,
           'ACQ' || %s || merchant_id || currency AS acquirer_ref,
           gross AS gross_amount, 0.00 AS fee_amount, gross AS net_amount,
           currency, cnt AS txn_count, 'SETTLED' AS status
    FROM totals ORDER BY merchant_id, currency
) TO STDOUT WITH (FORMAT CSV, HEADER, ENCODING 'UTF8')
"""


def render(conn, day):
    stamp = day.strftime("%Y%m%d")
    data = BytesIO()
    with conn.cursor() as cursor:
        sql = cursor.mogrify(QUERY, (*bounds(day), stamp, day, stamp))
        cursor.copy_expert(sql, data)
    if data.getvalue().count(b"\n") < 2:
        raise ValueError(f"No QR/POS settlement for {day}")
    return data.getvalue()


def publish(client, day, data):
    dest = f"/upload/pos_settlement_{day:%Y%m%d}.csv"
    try:
        with client.open(dest, "rb") as existing:
            if existing.read() != data:
                raise ValueError(f"Settlement conflict at {dest}")
            return False
    except FileNotFoundError:
        pass
    temp = f"/upload/.{uuid4().hex}.part"
    try:
        client.putfo(BytesIO(data), temp, confirm=True)
        client.rename(temp, dest)
    finally:
        with suppress(FileNotFoundError):
            client.remove(temp)
    return True


def deliver(day):
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    from airflow.providers.sftp.hooks.sftp import SFTPHook

    with closing(PostgresHook(postgres_conn_id="postgres-etl").get_conn()) as conn:
        data = render(conn, day)
    with closing(SFTPHook(ssh_conn_id="sftp_settlement").get_conn()) as client:
        created = publish(client, day, data)
    print(f"Settlement {day} rows={data.count(bytes([10])) - 1} created={created}")
