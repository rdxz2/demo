import argparse
import multiprocessing
import os
import random
import signal
import string
import sys
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP

import psycopg
import sentry_sdk
from loguru import logger
from sentry_sdk.integrations.loguru import LoggingLevels, LoguruIntegration

LOAN_DURATION_CHOICES = [n * 30 for n in range(1, 13)]  # 1 ~ 12 months
CENT = Decimal('0.01')
METRICS = (
    'user_insert',
    'user_update',
    'user_soft_delete',
    'user_delete',
    'loan_insert',
    'repayment_insert',
    'loan_paid_off',
)
METRIC_IDX = {name: i for i, name in enumerate(METRICS)}


def init_sentry() -> None:
    dsn = os.environ.get('SENTRY_DSN')
    if not dsn:
        return
    env = os.environ.get('SENTRY_ENVIRONMENT', 'development')
    sentry_sdk.init(
        dsn=dsn,
        environment=env,
        release=os.environ.get('SENTRY_RELEASE') or None,
        traces_sample_rate=1.0 if env != 'production' else 0.1,
        integrations=[
            LoguruIntegration(
                level=LoggingLevels.INFO.value,
                breadcrumb_level=LoggingLevels.INFO.value,
                event_level=LoggingLevels.ERROR.value,
            ),
        ],
    )
    sentry_sdk.set_tag('service', 'producer')


def generate_random_string(length: int = 8, alphanum: bool = False) -> str:
    chars = string.ascii_letters + string.digits
    if not alphanum:
        chars += r'!@#$%^&*()-=_+[]{};\':",./<>?'
    return ''.join(random.choice(chars) for _ in range(length))


def connect_pg(application_name: str) -> psycopg.Connection:
    return psycopg.connect(
        host=os.environ.get('PGHOST', 'localhost'),
        port=int(os.environ.get('PGPORT', '5432')),
        dbname=os.environ.get('PGDATABASE', 'dummydb'),
        user=os.environ.get('PGUSER', 'dummy'),
        password=os.environ.get('PGPASSWORD', '12321'),
        application_name=application_name,
        autocommit=True,
    )


def init_schema(conn: psycopg.Connection) -> None:
    with conn.cursor() as cur:
        cur.execute(
            '''
            CREATE TABLE IF NOT EXISTS public.user (
                id serial NOT NULL PRIMARY KEY,
                created_at timestamptz NOT NULL DEFAULT current_timestamp,
                updated_at timestamptz NOT NULL DEFAULT current_timestamp,
                username varchar(20) NOT NULL,
                email varchar(50) NOT NULL,
                password varchar(200) NOT NULL,
                last_login timestamptz,
                is_active boolean NOT NULL
            );
            ALTER TABLE public.user REPLICA IDENTITY FULL;
            CREATE INDEX IF NOT EXISTS ix_user_is_active
                ON public.user (is_active);
            CREATE INDEX IF NOT EXISTS ix_user_loan_eligible
                ON public.user (id)
                WHERE is_active = true AND last_login IS NOT NULL;

            CREATE TABLE IF NOT EXISTS public.loan (
                id bigserial NOT NULL PRIMARY KEY,
                created_at timestamptz NOT NULL DEFAULT current_timestamp,
                updated_at timestamptz NOT NULL DEFAULT current_timestamp,
                user_id int NOT NULL REFERENCES public.user(id),
                product_id smallint NOT NULL,
                interest_rate int NOT NULL,
                amount decimal(10, 2) NOT NULL,
                interest decimal(10, 2) NOT NULL,
                duration int NOT NULL,
                first_due_date date NOT NULL,
                last_due_date date NOT NULL,
                is_paid_off boolean NOT NULL
            );
            ALTER TABLE public.loan REPLICA IDENTITY FULL;
            CREATE INDEX IF NOT EXISTS ix_loan_unpaid
                ON public.loan (id)
                WHERE is_paid_off = false;
            CREATE INDEX IF NOT EXISTS ix_loan_user_id
                ON public.loan (user_id);

            CREATE TABLE IF NOT EXISTS public.repayment (
                id serial NOT NULL PRIMARY KEY,
                created_at timestamptz NOT NULL DEFAULT current_timestamp,
                updated_at timestamptz NOT NULL DEFAULT current_timestamp,
                loan_id bigint NOT NULL REFERENCES public.loan(id),
                amount decimal(10, 2) NOT NULL
            );
            ALTER TABLE public.repayment REPLICA IDENTITY FULL;
            CREATE INDEX IF NOT EXISTS ix_repayment_loan_id
                ON public.repayment (loan_id);
            '''
        )
    logger.info('Schema and indexes verified')


def make_user_row(logged_in: bool = False) -> tuple:
    username = generate_random_string(random.randint(5, 20), alphanum=True)
    email = (
        f'{generate_random_string(random.randint(5, 30), alphanum=True)}'
        f'@{generate_random_string(random.randint(5, 10), alphanum=True)}'
        f'.{generate_random_string(3, alphanum=True)}'
    )
    password = generate_random_string(50)
    last_login = datetime.now(timezone.utc) if logged_in else None
    return (username, email, password, last_login, True)


def seed_initial_users(conn: psycopg.Connection, target_count: int) -> None:
    if target_count <= 0:
        return
    with conn.cursor() as cur:
        cur.execute('SELECT count(*) FROM public.user')
        existing = cur.fetchone()[0]
        needed = target_count - existing
        if needed <= 0:
            return
        rows = [make_user_row(logged_in=True) for _ in range(needed)]
        cur.executemany(
            'INSERT INTO public.user (username, email, password, last_login, is_active) VALUES (%s, %s, %s, %s, %s)',
            rows,
        )
    logger.info(f'Seeded {needed} initial users (total: {target_count})')


def pick_random_ids(
    cur: psycopg.Cursor,
    table: str,
    where_sql: str,
    params: tuple,
    limit: int = 1,
    bounds_where_sql: str | None = None,
    bounds_params: tuple = (),
) -> list[int]:
    if bounds_where_sql:
        cur.execute(f'SELECT min(id), max(id) FROM {table} WHERE {bounds_where_sql}', bounds_params)
    else:
        cur.execute(f'SELECT min(id), max(id) FROM {table}')
    min_id, max_id = cur.fetchone()
    if min_id is None:
        return []

    target = random.randint(min_id, max_id)
    cur.execute(
        f'SELECT id FROM {table} WHERE id >= %s AND ({where_sql}) ORDER BY id LIMIT %s',
        (target, *params, limit),
    )
    ids = [row[0] for row in cur.fetchall()]
    if len(ids) < limit and target > min_id:
        cur.execute(
            f'SELECT id FROM {table} WHERE id < %s AND ({where_sql}) ORDER BY id LIMIT %s',
            (target, *params, limit - len(ids)),
        )
        ids.extend(row[0] for row in cur.fetchall())
    return ids


def do_user_event(cur: psycopg.Cursor, batch_size: int, counts: dict[str, int]) -> None:
    roll = random.randint(1, 100)
    if roll <= 60:
        rows = [make_user_row(logged_in=False) for _ in range(batch_size)]
        cur.executemany(
            'INSERT INTO public.user (username, email, password, last_login, is_active) VALUES (%s, %s, %s, %s, %s)',
            rows,
        )
        counts['user_insert'] += batch_size
        logger.debug(f'user: inserted {batch_size}')
    elif roll <= 95:
        ids = pick_random_ids(cur, 'public.user', 'is_active = %s', (True,), limit=random.randint(1, 5))
        if not ids:
            return
        cur.execute(
            'UPDATE public.user SET updated_at = current_timestamp, last_login = current_timestamp WHERE id = ANY(%s)',
            (ids,),
        )
        counts['user_update'] += cur.rowcount
        logger.debug(f'user: updated {ids}')
    elif roll <= 98:
        ids = pick_random_ids(cur, 'public.user', 'is_active = %s', (True,), limit=1)
        if not ids:
            return
        cur.execute(
            'UPDATE public.user SET updated_at = current_timestamp, is_active = false WHERE id = %s',
            (ids[0],),
        )
        counts['user_soft_delete'] += cur.rowcount
        logger.debug(f'user: soft-deleted {ids[0]}')
    else:
        ids = pick_random_ids(
            cur,
            'public.user',
            '(is_active = false OR last_login IS NULL) AND NOT EXISTS (SELECT 1 FROM public.loan l WHERE l.user_id = public.user.id)',
            (),
            limit=1,
        )
        if not ids:
            return
        try:
            cur.execute(
                'DELETE FROM public.user WHERE id = %s AND NOT EXISTS (SELECT 1 FROM public.loan l WHERE l.user_id = %s)',
                (ids[0], ids[0]),
            )
            counts['user_delete'] += cur.rowcount
            logger.debug(f'user: hard-deleted {ids[0]}')
        except psycopg.errors.ForeignKeyViolation:
            logger.debug(f'user: skipped hard-delete {ids[0]} (loan created concurrently)')


def do_loan_event(cur: psycopg.Cursor, batch_size: int, counts: dict[str, int]) -> None:
    user_ids = pick_random_ids(
        cur,
        'public.user',
        'is_active = true AND last_login IS NOT NULL',
        (),
        limit=batch_size,
        bounds_where_sql='is_active = true AND last_login IS NOT NULL',
    )
    if not user_ids:
        return

    today = datetime.now(timezone.utc).date()
    rows = []
    for user_id in user_ids:
        amount = Decimal(str(round(random.uniform(10.0, 10000.0), 2)))
        interest_rate = random.randint(1, 10)
        interest = (amount * Decimal(interest_rate) / Decimal(100)).quantize(CENT, rounding=ROUND_HALF_UP)
        duration = random.choice(LOAN_DURATION_CHOICES)
        rows.append((
            user_id,
            random.randint(1, 5),
            interest_rate,
            amount,
            interest,
            duration,
            today,
            today + timedelta(days=duration),
            False,
        ))

    cur.executemany(
        '''
        INSERT INTO public.loan (
            user_id, product_id, interest_rate, amount, interest,
            duration, first_due_date, last_due_date, is_paid_off
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        ''',
        rows,
    )
    counts['loan_insert'] += len(rows)
    logger.debug(f'loan: inserted {len(rows)}')


def do_repayment_event(conn: psycopg.Connection, min_age_s: int, counts: dict[str, int]) -> None:
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute('SELECT min(id), max(id) FROM public.loan WHERE is_paid_off = false')
            min_id, max_id = cur.fetchone()
            if min_id is None:
                return

            target = random.randint(min_id, max_id)
            lock_sql = '''
                SELECT id, amount + interest
                FROM public.loan
                WHERE is_paid_off = false
                  AND id {op} %s
                  AND created_at <= current_timestamp - (%s * interval '1 second')
                ORDER BY id
                LIMIT 1
                FOR UPDATE SKIP LOCKED
            '''
            cur.execute(lock_sql.format(op='>='), (target, min_age_s))
            row = cur.fetchone()
            if row is None and target > min_id:
                cur.execute(lock_sql.format(op='<'), (target, min_age_s))
                row = cur.fetchone()
            if row is None:
                return

            loan_id, total_amount = row
            cur.execute('SELECT COALESCE(SUM(amount), 0) FROM public.repayment WHERE loan_id = %s', (loan_id,))
            paid_amount = cur.fetchone()[0]
            outstanding = (total_amount - paid_amount).quantize(CENT, rounding=ROUND_HALF_UP)

            if outstanding <= Decimal('0.00'):
                cur.execute(
                    'UPDATE public.loan SET updated_at = current_timestamp, is_paid_off = true WHERE id = %s',
                    (loan_id,),
                )
                counts['loan_paid_off'] += 1
                return

            if random.randint(1, 100) <= 80:
                repayment_amount = outstanding
            else:
                fraction = Decimal(str(random.uniform(0.05, 0.95)))
                repayment_amount = max(CENT, (outstanding * fraction).quantize(CENT, rounding=ROUND_HALF_UP))
                repayment_amount = min(repayment_amount, outstanding)

            cur.execute(
                'INSERT INTO public.repayment (loan_id, amount) VALUES (%s, %s)',
                (loan_id, repayment_amount),
            )
            counts['repayment_insert'] += 1

            if paid_amount + repayment_amount >= total_amount:
                cur.execute(
                    'UPDATE public.loan SET updated_at = current_timestamp, is_paid_off = true WHERE id = %s',
                    (loan_id,),
                )
                counts['loan_paid_off'] += 1
                logger.debug(f'repayment: paid off loan {loan_id}')


def flush_stats(local_counts: dict[str, int], shared_stats) -> None:
    if not any(local_counts.values()):
        return
    with shared_stats.get_lock():
        for name, val in local_counts.items():
            if val:
                shared_stats[METRIC_IDX[name]] += val
                local_counts[name] = 0


def worker_loop(
    worker_id: int,
    worker_rate: float,
    batch_size: int,
    repayment_min_age_s: int,
    debug: bool,
    stop_event: multiprocessing.Event,
    shared_stats,
) -> None:
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    signal.signal(signal.SIGTERM, signal.SIG_IGN)

    logger.remove()
    logger.add(sys.stderr, level='DEBUG' if debug else 'INFO')
    init_sentry()

    conn = connect_pg(f'producer-worker-{worker_id}')
    interval = (1.0 / worker_rate) if worker_rate > 0 else 0.0
    local_counts = {name: 0 for name in METRICS}
    last_flush = time.monotonic()
    next_tick = last_flush

    logger.debug(f'worker-{worker_id}: started (rate={worker_rate:.2f}/s, batch={batch_size})')
    try:
        while not stop_event.is_set():
            roll = random.randint(1, 100)
            if roll <= 30:
                with conn.cursor() as cur:
                    do_user_event(cur, batch_size, local_counts)
            elif roll <= 65:
                with conn.cursor() as cur:
                    do_loan_event(cur, batch_size, local_counts)
            else:
                do_repayment_event(conn, repayment_min_age_s, local_counts)

            now = time.monotonic()
            if now - last_flush >= 1.0:
                flush_stats(local_counts, shared_stats)
                last_flush = now

            if interval > 0:
                next_tick += interval
                delay = next_tick - time.monotonic()
                if delay > 0:
                    stop_event.wait(delay)
                elif delay < -1.0:
                    next_tick = time.monotonic()
    finally:
        flush_stats(local_counts, shared_stats)
        conn.close()
        logger.debug(f'worker-{worker_id}: stopped')


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description='Postgres CDC load producer')
    parser.add_argument(
        '--rate',
        type=float,
        default=float(os.environ.get('PRODUCER_RATE', '5')),
        help='Target events per second across all workers (0 = unlimited). Env: PRODUCER_RATE',
    )
    parser.add_argument(
        '--workers',
        type=int,
        default=int(os.environ.get('PRODUCER_WORKERS', '2')),
        help='Number of worker processes. Env: PRODUCER_WORKERS',
    )
    parser.add_argument(
        '--batch-size',
        type=int,
        default=int(os.environ.get('PRODUCER_BATCH_SIZE', '1')),
        help='Rows per batch for user/loan inserts. Env: PRODUCER_BATCH_SIZE',
    )
    parser.add_argument(
        '--seed-users',
        type=int,
        default=int(os.environ.get('PRODUCER_SEED_USERS', '20')),
        help='Minimum users to seed on startup. Env: PRODUCER_SEED_USERS',
    )
    parser.add_argument(
        '--repayment-min-age',
        type=int,
        default=int(os.environ.get('PRODUCER_REPAYMENT_MIN_AGE_S', '0')),
        help='Minimum loan age in seconds before repayment. Env: PRODUCER_REPAYMENT_MIN_AGE_S',
    )
    parser.add_argument(
        '--stats-interval',
        type=float,
        default=float(os.environ.get('PRODUCER_STATS_INTERVAL_S', '10')),
        help='Seconds between throughput summary logs. Env: PRODUCER_STATS_INTERVAL_S',
    )
    parser.add_argument(
        '--debug',
        action='store_true',
        default=os.environ.get('DEBUG', '0') == '1',
        help='Enable debug logging. Env: DEBUG=1',
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    if args.workers < 1:
        raise ValueError('--workers must be >= 1')
    if args.rate < 0:
        raise ValueError('--rate must be >= 0')
    if args.batch_size < 1:
        raise ValueError('--batch-size must be >= 1')

    logger.remove()
    logger.add(sys.stderr, level='DEBUG' if args.debug else 'INFO')
    init_sentry()

    with connect_pg('producer-init') as conn:
        init_schema(conn)
        seed_initial_users(conn, args.seed_users)

    stop_event = multiprocessing.Event()
    shared_stats = multiprocessing.Array('q', len(METRICS))

    def handle_signal(signum, _frame):
        logger.info(f'Received signal {signal.Signals(signum).name}, shutting down...')
        stop_event.set()

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    worker_rate = args.rate / args.workers if args.rate > 0 else 0.0
    workers = [
        multiprocessing.Process(
            target=worker_loop,
            args=(i, worker_rate, args.batch_size, args.repayment_min_age, args.debug, stop_event, shared_stats),
            name=f'producer-worker-{i}',
        )
        for i in range(args.workers)
    ]

    rate_desc = f'{args.rate}/s' if args.rate > 0 else 'unlimited'
    logger.info(f'Starting {args.workers} worker(s) (rate={rate_desc}, batch={args.batch_size})')
    for w in workers:
        w.start()

    prev = [0] * len(METRICS)
    last_log = time.monotonic()

    try:
        while not stop_event.is_set():
            stop_event.wait(min(1.0, args.stats_interval))
            if any(not w.is_alive() for w in workers) and not stop_event.is_set():
                logger.error('A worker exited unexpectedly, stopping remaining workers')
                stop_event.set()
                break

            now = time.monotonic()
            elapsed = now - last_log
            if elapsed >= args.stats_interval:
                with shared_stats.get_lock():
                    curr = list(shared_stats)
                deltas = [curr[i] - prev[i] for i in range(len(METRICS))]
                total_delta = sum(deltas)
                breakdown = ', '.join(f'{METRICS[i]}={deltas[i]}' for i in range(len(METRICS)) if deltas[i])
                logger.info(f'Throughput: {total_delta / elapsed:.1f} ops/s ({breakdown or "idle"})')
                prev = curr
                last_log = now
    finally:
        stop_event.set()
        for w in workers:
            w.join(timeout=10)
            if w.is_alive():
                w.terminate()
                w.join()

        with shared_stats.get_lock():
            totals = {METRICS[i]: shared_stats[i] for i in range(len(METRICS))}
        summary = ', '.join(f'{k}={v}' for k, v in totals.items())
        logger.info(f'Producer stopped. Totals: {summary}')


if __name__ == '__main__':
    main()
