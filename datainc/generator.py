from __future__ import annotations

"""Synthetic raw-data generator for the Data Incorporations portfolio project.

This module writes *source-like* raw files intended for ingestion into DuckDB/dbt.

Design goals:

- Deterministic: the same inputs (seed/accounts/anchor-date) yield the same data.
- Production-like: daily partitions, late-arriving usage events, churn/plan changes.
- Testable: optional dirty data injection via the `badness` parameter.

Output layout (under `data/raw/<env>/` by default):

- `catalog/plans/plans.csv` (stable, not partitioned)
- `app/accounts/dt=YYYY-MM-DD/accounts.csv`
- `app/users/dt=YYYY-MM-DD/users.csv`
- `billing/subscriptions/dt=YYYY-MM-DD/subscriptions.csv`
- `product/usage_events/dt=YYYY-MM-DD/usage_events.csv`
"""

import csv
import hashlib
import json
import math
import random
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path


UTC = timezone.utc


def _parse_date(s: str) -> date:
    """Parse an ISO date string (YYYY-MM-DD)."""
    return date.fromisoformat(s)


def _iso_dt(dt: datetime) -> str:
    """Render a datetime in UTC ISO-8601 with a trailing 'Z'."""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _stable_int_seed(*parts: object) -> int:
    """Create a stable integer seed from multiple parts.

    Used to derive per-entity RNG streams so generation is deterministic and
    doesn't depend on iteration order.
    """
    h = hashlib.blake2b(digest_size=8)
    for p in parts:
        h.update(str(p).encode("utf-8"))
        h.update(b"\x1f")
    return int.from_bytes(h.digest(), byteorder="big", signed=False)


def _clamp(n: int, lo: int, hi: int) -> int:
    """Clamp an integer to the inclusive range [lo, hi]."""
    return max(lo, min(hi, n))


def _rand_choice(rng: random.Random, items: list[str]) -> str:
    """Choose one item uniformly using the provided RNG."""
    return items[rng.randrange(0, len(items))]


def _sample_count(rng: random.Random, mean: float, dispersion: float = 0.6) -> int:
    """Non-negative integer around mean.

    Uses a gamma distribution to create realistic variation without numpy.
    dispersion: 0..1 roughly controls variance (higher => more spiky).
    """

    if mean <= 0:
        return 0
    shape = max(0.2, 1.0 / max(1e-6, dispersion))
    scale = mean / shape
    x = rng.gammavariate(shape, scale)
    return int(x + 0.5)


INDUSTRIES = [
    "Software",
    "Fintech",
    "Healthcare",
    "Retail",
    "Manufacturing",
    "Education",
    "Media",
    "Logistics",
    "Energy",
    "Public Sector",
]

COUNTRIES = [
    "US",
    "CA",
    "GB",
    "DE",
    "SE",
    "NL",
    "FR",
    "AU",
    "BR",
    "IN",
    "SG",
]

COMPANY_PREFIX = [
    "North",
    "Blue",
    "Bright",
    "Summit",
    "Clear",
    "Cedar",
    "Iron",
    "Rapid",
    "Solar",
    "Atlas",
    "Coastal",
    "Urban",
    "Ever",
]

COMPANY_SUFFIX = [
    "Labs",
    "Systems",
    "Group",
    "Holdings",
    "Works",
    "Networks",
    "Analytics",
    "Services",
    "Solutions",
    "Industries",
]

ROLES = ["owner", "admin", "member", "viewer"]

EVENT_TYPES = [
    "api_call",
    "compute_minute",
    "ingest_mb",
]

SOURCES = ["sdk", "api", "webhook"]


@dataclass(frozen=True)
class Plan:
    """Commercial plan definition used for subscriptions and entitlements."""

    plan_id: str
    plan_name: str
    monthly_base_fee_usd: int
    included_api_calls: int
    included_compute_minutes: int
    included_ingest_mb: int
    overage_api_call_usd: float
    overage_compute_minute_usd: float
    overage_ingest_mb_usd: float
    max_seats: int


PLANS: list[Plan] = [
    Plan(
        plan_id="free",
        plan_name="Free",
        monthly_base_fee_usd=0,
        included_api_calls=50_000,
        included_compute_minutes=500,
        included_ingest_mb=10_000,
        overage_api_call_usd=0.0006,
        overage_compute_minute_usd=0.02,
        overage_ingest_mb_usd=0.0008,
        max_seats=3,
    ),
    Plan(
        plan_id="team",
        plan_name="Team",
        monthly_base_fee_usd=99,
        included_api_calls=500_000,
        included_compute_minutes=10_000,
        included_ingest_mb=200_000,
        overage_api_call_usd=0.0004,
        overage_compute_minute_usd=0.015,
        overage_ingest_mb_usd=0.0006,
        max_seats=15,
    ),
    Plan(
        plan_id="business",
        plan_name="Business",
        monthly_base_fee_usd=499,
        included_api_calls=5_000_000,
        included_compute_minutes=120_000,
        included_ingest_mb=2_000_000,
        overage_api_call_usd=0.00025,
        overage_compute_minute_usd=0.012,
        overage_ingest_mb_usd=0.0004,
        max_seats=75,
    ),
    Plan(
        plan_id="enterprise",
        plan_name="Enterprise",
        monthly_base_fee_usd=2000,
        included_api_calls=50_000_000,
        included_compute_minutes=1_000_000,
        included_ingest_mb=25_000_000,
        overage_api_call_usd=0.00015,
        overage_compute_minute_usd=0.009,
        overage_ingest_mb_usd=0.00025,
        max_seats=500,
    ),
]

_PLAN_BY_ID = {p.plan_id: p for p in PLANS}


@dataclass(frozen=True)
class AccountProfile:
    """Deterministic account attributes and lifecycle controls."""

    account_id: str
    account_name: str
    created_at: datetime
    size_score: int
    industry: str
    country: str
    segment: str
    churn_after_days: int | None


def _account_id(i: int) -> str:
    """Format a stable account identifier."""
    return f"acc_{i:06d}"


def _user_id(account_i: int, user_i: int) -> str:
    """Format a stable user identifier scoped to an account."""
    return f"usr_{account_i:06d}_{user_i:04d}"


def _subscription_id(account_i: int) -> str:
    """Format a stable subscription identifier for an account."""
    return f"sub_{account_i:06d}"


def _account_profile(*, seed: int, anchor: date, account_i: int) -> AccountProfile:
    """Compute a stable account profile.

    - `anchor` provides a reference for account creation dates.
    - Profiles may predate the anchor (so early baselines aren't empty).
    - Some accounts are deterministically assigned a churn date.
    """
    rng = random.Random(_stable_int_seed("acct", seed, account_i))

    # Allow some accounts to predate the anchor so early baselines aren't empty.
    created_offset = rng.randrange(-90, 180)
    created_at = datetime.combine(
        anchor + timedelta(days=created_offset), datetime.min.time(), tzinfo=UTC
    )

    size_score = int(rng.triangular(5, 95, 20))  # skew small
    industry = _rand_choice(rng, INDUSTRIES)
    country = _rand_choice(rng, COUNTRIES)

    name = f"{_rand_choice(rng, COMPANY_PREFIX)} {_rand_choice(rng, COMPANY_SUFFIX)}"
    segment = "smb" if size_score < 35 else "mid" if size_score < 70 else "ent"

    churn_roll = rng.random()
    churn_after_days: int | None = None
    if churn_roll < 0.12:
        churn_after_days = rng.randrange(30, 240)

    return AccountProfile(
        account_id=_account_id(account_i),
        account_name=name,
        created_at=created_at,
        size_score=size_score,
        industry=industry,
        country=country,
        segment=segment,
        churn_after_days=churn_after_days,
    )


def _plan_for_date(*, seed: int, anchor: date, account_i: int, d: date) -> str | None:
    """Return the account's plan on date `d`.

    Returns None if the account doesn't exist yet or has churned by `d`.
    """
    prof = _account_profile(seed=seed, anchor=anchor, account_i=account_i)
    created_d = prof.created_at.date()
    if d < created_d:
        return None

    if prof.churn_after_days is not None and d >= created_d + timedelta(
        days=prof.churn_after_days
    ):
        return None

    size = prof.size_score
    days_live = (d - created_d).days

    # Start small; upgrade as the account "matures".
    if size < 18:
        base = "free"
    elif size < 45:
        base = "team"
    elif size < 75:
        base = "business"
    else:
        base = "enterprise"

    # Some upgrades happen over time, deterministically.
    rng = random.Random(_stable_int_seed("plan", seed, account_i, d.toordinal() // 30))
    if base == "free" and days_live > 21 and rng.random() < 0.35:
        return "team"
    if base == "team" and days_live > 120 and rng.random() < 0.25:
        return "business"
    if base == "business" and days_live > 240 and rng.random() < 0.18:
        return "enterprise"
    return base


def _seats_for_date(
    *, seed: int, anchor: date, account_i: int, d: date, plan_id: str
) -> int:
    """Compute a deterministic seat count for the account on date `d`."""
    prof = _account_profile(seed=seed, anchor=anchor, account_i=account_i)
    size = prof.size_score
    plan = _PLAN_BY_ID[plan_id]

    rng = random.Random(_stable_int_seed("seats", seed, account_i, d.toordinal() // 7))
    base = int(size * 0.35) + (2 if plan_id == "free" else 5)
    wobble = int(rng.triangular(-2, 6, 0))
    seats = _clamp(base + wobble, 1, plan.max_seats)
    return seats


def _account_status(*, seed: int, anchor: date, account_i: int, d: date) -> str | None:
    """Return lifecycle status on date `d` (trialing/active/churned) or None pre-creation."""
    prof = _account_profile(seed=seed, anchor=anchor, account_i=account_i)
    created_d = prof.created_at.date()
    if d < created_d:
        return None
    if _plan_for_date(seed=seed, anchor=anchor, account_i=account_i, d=d) is None:
        return "churned"
    if (d - created_d).days < 14:
        return "trialing"
    return "active"


def _write_csv(
    path: Path, fieldnames: list[str], rows: list[dict[str, object]]
) -> None:
    """Write a list of dict rows to CSV, creating parent directories."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        for r in rows:
            w.writerow(r)


def _ensure_plans_written(out_env_root: Path) -> None:
    """Write the static plan catalog once per environment."""
    # Write plans into a stable location (no dt partition) so dbt sources can reference it easily.
    path = out_env_root / "catalog" / "plans" / "plans.csv"
    if path.exists():
        return
    rows: list[dict[str, object]] = []
    for p in PLANS:
        rows.append(
            {
                "plan_id": p.plan_id,
                "plan_name": p.plan_name,
                "monthly_base_fee_usd": p.monthly_base_fee_usd,
                "included_api_calls": p.included_api_calls,
                "included_compute_minutes": p.included_compute_minutes,
                "included_ingest_mb": p.included_ingest_mb,
                "overage_api_call_usd": p.overage_api_call_usd,
                "overage_compute_minute_usd": p.overage_compute_minute_usd,
                "overage_ingest_mb_usd": p.overage_ingest_mb_usd,
                "max_seats": p.max_seats,
            }
        )
    _write_csv(
        path,
        [
            "plan_id",
            "plan_name",
            "monthly_base_fee_usd",
            "included_api_calls",
            "included_compute_minutes",
            "included_ingest_mb",
            "overage_api_call_usd",
            "overage_compute_minute_usd",
            "overage_ingest_mb_usd",
            "max_seats",
        ],
        rows,
    )


def _generate_accounts_snapshot(
    *, seed: int, anchor: date, d: date, accounts: int
) -> list[dict[str, object]]:
    """Generate an accounts snapshot as-of date `d`.

    This is a daily snapshot table: accounts can be created, trial, become active,
    and churn.
    """
    rows: list[dict[str, object]] = []
    for account_i in range(1, accounts + 1):
        prof = _account_profile(seed=seed, anchor=anchor, account_i=account_i)
        if d < prof.created_at.date():
            continue

        status = _account_status(seed=seed, anchor=anchor, account_i=account_i, d=d)
        if status is None:
            continue

        rows.append(
            {
                "account_id": prof.account_id,
                "account_name": prof.account_name,
                "created_at": _iso_dt(prof.created_at),
                "status": status,
                "industry": prof.industry,
                "country": prof.country,
                "segment": prof.segment,
                "size_score": prof.size_score,
            }
        )
    return rows


def _generate_users_snapshot(
    *, seed: int, anchor: date, d: date, accounts: int
) -> list[dict[str, object]]:
    """Generate a users snapshot as-of date `d`.

    Users are provisioned based on the computed seat count for the account.
    Some seats are inactive; users can be created after the account creation date.
    """
    rows: list[dict[str, object]] = []
    for account_i in range(1, accounts + 1):
        prof = _account_profile(seed=seed, anchor=anchor, account_i=account_i)
        if d < prof.created_at.date():
            continue

        plan_id = _plan_for_date(seed=seed, anchor=anchor, account_i=account_i, d=d)
        if plan_id is None:
            continue

        seats = _seats_for_date(
            seed=seed, anchor=anchor, account_i=account_i, d=d, plan_id=plan_id
        )
        rng = random.Random(
            _stable_int_seed("users", seed, account_i, d.toordinal() // 30)
        )
        # Some seats are provisioned but inactive.
        active = _clamp(seats - rng.randrange(0, max(1, seats // 5)), 1, seats)

        for user_i in range(1, seats + 1):
            user_is_active = user_i <= active
            # Keep a stable email per user id.
            email_rng = random.Random(
                _stable_int_seed("email", seed, account_i, user_i)
            )
            handle = f"u{account_i:06d}{user_i:04d}"
            domain = f"{_rand_choice(email_rng, ['example.com', 'example.org', 'corp.test'])}"
            role = "owner" if user_i == 1 else _rand_choice(rng, ROLES[1:])
            user_day_offset = 0 if user_i == 1 else email_rng.randrange(0, 60)
            created_at = prof.created_at + timedelta(
                days=user_day_offset,
                hours=email_rng.randrange(0, 24),
                minutes=email_rng.randrange(0, 60),
            )
            if created_at.date() > d:
                continue

            rows.append(
                {
                    "user_id": _user_id(account_i, user_i),
                    "account_id": _account_id(account_i),
                    "email": f"{handle}@{domain}",
                    "role": role,
                    "is_active": "true" if user_is_active else "false",
                    "created_at": _iso_dt(created_at),
                }
            )
    return rows


def _generate_subscriptions_snapshot(
    *, seed: int, anchor: date, d: date, accounts: int
) -> list[dict[str, object]]:
    """Generate subscription state as-of date `d`.

    This is a snapshot of the subscription for each account including current plan,
    seat count, and the current billing period boundaries.
    """
    rows: list[dict[str, object]] = []
    for account_i in range(1, accounts + 1):
        plan_id = _plan_for_date(seed=seed, anchor=anchor, account_i=account_i, d=d)
        prof = _account_profile(seed=seed, anchor=anchor, account_i=account_i)
        if d < prof.created_at.date():
            continue

        sub_id = _subscription_id(account_i)
        started_at = prof.created_at + timedelta(days=1)

        churned_at = None
        if prof.churn_after_days is not None:
            churn_d = prof.created_at.date() + timedelta(days=prof.churn_after_days)
            if churn_d <= d:
                churned_at = datetime.combine(churn_d, datetime.min.time(), tzinfo=UTC)

        if plan_id is None:
            status = "canceled"
            canceled_at = churned_at or datetime.combine(
                d, datetime.min.time(), tzinfo=UTC
            )
            seats = 0
        else:
            status = "active"
            canceled_at = ""
            seats = _seats_for_date(
                seed=seed, anchor=anchor, account_i=account_i, d=d, plan_id=plan_id
            )

        # Billing periods (simple month boundaries in UTC)
        period_start = datetime(d.year, d.month, 1, tzinfo=UTC)
        if d.month == 12:
            next_month = datetime(d.year + 1, 1, 1, tzinfo=UTC)
        else:
            next_month = datetime(d.year, d.month + 1, 1, tzinfo=UTC)
        period_end = next_month

        rows.append(
            {
                "subscription_id": sub_id,
                "account_id": _account_id(account_i),
                "plan_id": plan_id or "",
                "status": status,
                "seats": seats,
                "started_at": _iso_dt(started_at),
                "canceled_at": canceled_at
                if isinstance(canceled_at, str)
                else _iso_dt(canceled_at),
                "current_period_start": _iso_dt(period_start),
                "current_period_end": _iso_dt(period_end),
            }
        )
    return rows


def _event_delay_hours(rng: random.Random) -> int:
    """Return a realistic ingestion delay in hours for a usage event."""
    # Most events land quickly; a small tail arrives 1-2 days late.
    x = rng.random()
    if x < 0.88:
        return rng.randrange(0, 4)
    if x < 0.98:
        return rng.randrange(4, 24)
    return rng.randrange(24, 49)


def _generate_occurred_events_for_day(
    *,
    seed: int,
    anchor: date,
    occurred_d: date,
    accounts: int,
    badness: float,
) -> list[dict[str, object]]:
    """Generate usage events by *occurred* date.

    The returned rows include both occurred_at and received_at; received_at may be
    on a later date (late arrivals).
    """
    rows: list[dict[str, object]] = []
    for account_i in range(1, accounts + 1):
        plan_id = _plan_for_date(
            seed=seed, anchor=anchor, account_i=account_i, d=occurred_d
        )
        if plan_id is None:
            continue

        seats = _seats_for_date(
            seed=seed, anchor=anchor, account_i=account_i, d=occurred_d, plan_id=plan_id
        )
        active_users = max(1, int(seats * 0.85))
        plan = _PLAN_BY_ID[plan_id]
        prof = _account_profile(seed=seed, anchor=anchor, account_i=account_i)
        size = prof.size_score

        # Account-level activity, then spread across users.
        acct_rng = random.Random(
            _stable_int_seed("usage", seed, account_i, occurred_d.toordinal())
        )
        base_events = (
            50
            if plan_id == "free"
            else 250
            if plan_id == "team"
            else 1200
            if plan_id == "business"
            else 6000
        )
        mean = base_events * (0.4 + size / 120)
        total = _sample_count(acct_rng, mean=mean, dispersion=0.8)
        total = _clamp(total, 0, 200_000)

        # Spread over day with simple diurnal pattern.
        for n in range(total):
            user_i = 1 + acct_rng.randrange(0, active_users)
            user_id = _user_id(account_i, user_i)
            event_rng = random.Random(
                _stable_int_seed("event", seed, account_i, occurred_d.toordinal(), n)
            )

            hour = int((math.sin((n / max(1, total)) * math.tau - 1.2) + 1.2) * 10) % 24
            minute = event_rng.randrange(0, 60)
            second = event_rng.randrange(0, 60)
            occurred_at = datetime(
                occurred_d.year,
                occurred_d.month,
                occurred_d.day,
                hour,
                minute,
                second,
                tzinfo=UTC,
            )

            event_type = _rand_choice(event_rng, EVENT_TYPES)
            if event_type == "api_call":
                units = 1
            elif event_type == "compute_minute":
                units = _clamp(
                    _sample_count(event_rng, mean=2.5, dispersion=0.9), 1, 90
                )
            else:
                units = _clamp(
                    _sample_count(event_rng, mean=12.0, dispersion=0.9), 1, 10_000
                )

            delay = _event_delay_hours(event_rng)
            received_at = occurred_at + timedelta(
                hours=delay, minutes=event_rng.randrange(0, 60)
            )

            event_id = f"evt_{account_i:06d}_{occurred_d:%Y%m%d}_{n:07d}"
            idempotency_key = hashlib.blake2b(
                f"{event_id}:{seed}".encode("utf-8"), digest_size=12
            ).hexdigest()

            source = _rand_choice(event_rng, SOURCES)
            metadata: dict[str, object] = {
                "ip": f"192.0.2.{event_rng.randrange(1, 255)}",
                "region": _rand_choice(
                    event_rng, ["us-east-1", "us-west-2", "eu-west-1", "ap-southeast-1"]
                ),
                "sdk_version": f"{event_rng.randrange(1, 4)}.{event_rng.randrange(0, 10)}.{event_rng.randrange(0, 10)}",
                "endpoint": _rand_choice(
                    event_rng,
                    [
                        "/v1/ingest",
                        "/v1/query",
                        "/v1/export",
                        "/v1/jobs",
                        "/v1/projects",
                    ],
                ),
            }

            # Inject dirty data.
            if badness > 0:
                if event_rng.random() < badness * 0.03:
                    event_type = "api_callx"  # invalid enum
                if event_rng.random() < badness * 0.02:
                    units = -units
                if event_rng.random() < badness * 0.01:
                    user_id = ""  # missing user
                if event_rng.random() < badness * 0.006:
                    metadata["sdk_version"] = ""

            row = {
                "event_id": event_id,
                "occurred_at": _iso_dt(occurred_at),
                "received_at": _iso_dt(received_at),
                "account_id": _account_id(account_i),
                "user_id": user_id,
                "event_type": event_type,
                "units": units,
                "idempotency_key": idempotency_key,
                "source": source,
                "metadata_json": json.dumps(
                    metadata, separators=(",", ":"), ensure_ascii=True
                ),
            }
            rows.append(row)

            if badness > 0 and event_rng.random() < badness * 0.02:
                # Duplicate (same idempotency key, slightly different received_at).
                dup = dict(row)
                dup["received_at"] = _iso_dt(
                    received_at + timedelta(minutes=event_rng.randrange(1, 30))
                )
                rows.append(dup)

    return rows


def _generate_usage_events_ingested_on_day(
    *,
    seed: int,
    anchor: date,
    ingestion_d: date,
    accounts: int,
    badness: float,
) -> list[dict[str, object]]:
    """Generate usage events *received* on a given ingestion day.

    We generate candidates for occurred_d in [ingestion_d-2, ingestion_d] and then
    filter to rows whose received_at date equals ingestion_d.
    """
    candidates: list[dict[str, object]] = []
    for occurred_d in [
        ingestion_d - timedelta(days=2),
        ingestion_d - timedelta(days=1),
        ingestion_d,
    ]:
        candidates.extend(
            _generate_occurred_events_for_day(
                seed=seed,
                anchor=anchor,
                occurred_d=occurred_d,
                accounts=accounts,
                badness=badness,
            )
        )
    # Filter to those received on ingestion day.
    rows: list[dict[str, object]] = []
    for r in candidates:
        recv = datetime.fromisoformat(
            str(r["received_at"]).replace("Z", "+00:00")
        ).date()
        if recv == ingestion_d:
            rows.append(r)
    return rows


def generate_single_day(
    *,
    out_root: str,
    env: str,
    seed: int,
    anchor_date: str,
    date: str,
    accounts: int,
    badness: float,
) -> None:
    """Generate all raw tables for a single ingestion day (`dt=...`).

    This writes daily partitions for accounts/users/subscriptions and usage_events.
    """
    badness = float(badness)
    if badness < 0 or badness > 1:
        raise ValueError("badness must be in [0, 1]")

    out_env_root = Path(out_root) / env
    d = _parse_date(date)
    anchor = _parse_date(anchor_date)

    _ensure_plans_written(out_env_root)

    dt_part = f"dt={d.isoformat()}"

    accounts_rows = _generate_accounts_snapshot(
        seed=seed, anchor=anchor, d=d, accounts=accounts
    )
    _write_csv(
        out_env_root / "app" / "accounts" / dt_part / "accounts.csv",
        [
            "account_id",
            "account_name",
            "created_at",
            "status",
            "industry",
            "country",
            "segment",
            "size_score",
        ],
        accounts_rows,
    )

    users_rows = _generate_users_snapshot(
        seed=seed, anchor=anchor, d=d, accounts=accounts
    )
    _write_csv(
        out_env_root / "app" / "users" / dt_part / "users.csv",
        ["user_id", "account_id", "email", "role", "is_active", "created_at"],
        users_rows,
    )

    subs_rows = _generate_subscriptions_snapshot(
        seed=seed, anchor=anchor, d=d, accounts=accounts
    )
    _write_csv(
        out_env_root / "billing" / "subscriptions" / dt_part / "subscriptions.csv",
        [
            "subscription_id",
            "account_id",
            "plan_id",
            "status",
            "seats",
            "started_at",
            "canceled_at",
            "current_period_start",
            "current_period_end",
        ],
        subs_rows,
    )

    usage_rows = _generate_usage_events_ingested_on_day(
        seed=seed,
        anchor=anchor,
        ingestion_d=d,
        accounts=accounts,
        badness=badness,
    )
    _write_csv(
        out_env_root / "product" / "usage_events" / dt_part / "usage_events.csv",
        [
            "event_id",
            "occurred_at",
            "received_at",
            "account_id",
            "user_id",
            "event_type",
            "units",
            "idempotency_key",
            "source",
            "metadata_json",
        ],
        usage_rows,
    )


def generate_range(
    *,
    out_root: str,
    env: str,
    seed: int,
    anchor_date: str,
    start_date: str,
    end_date: str,
    accounts: int,
    badness: float,
) -> None:
    """Generate a baseline range by calling `generate_single_day` for each date."""
    start = _parse_date(start_date)
    end = _parse_date(end_date)
    if end < start:
        raise ValueError("end-date must be >= start-date")

    d = start
    while d <= end:
        generate_single_day(
            out_root=out_root,
            env=env,
            seed=seed,
            anchor_date=anchor_date,
            date=d.isoformat(),
            accounts=accounts,
            badness=badness,
        )
        d += timedelta(days=1)
