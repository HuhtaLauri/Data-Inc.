import argparse
from datainc.generator import generate_range, generate_single_day


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="datainc",
        description=(
            "Synthetic raw-data generator for the Data Incorporations portfolio project. "
            "Writes partitioned CSV files suitable for DuckDB/dbt ingestion."
        ),
    )
    sub = p.add_subparsers(dest="command", required=True)

    common = argparse.ArgumentParser(add_help=False)
    common.add_argument(
        "--out",
        default="data/raw",
        help="Output root directory (default: data/raw)",
    )
    common.add_argument(
        "--env",
        default="dev",
        choices=["dev", "staging", "prod"],
        help="Environment subfolder under --out (default: dev)",
    )
    common.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Global seed for deterministic generation (default: 42)",
    )
    common.add_argument(
        "--anchor-date",
        default="2025-01-01",
        help=(
            "Anchor date used for account creation and lifecycle (YYYY-MM-DD). "
            "Use the same anchor across baseline + daily runs."
        ),
    )
    common.add_argument(
        "--accounts",
        type=int,
        default=200,
        help="Max number of customer accounts to simulate (default: 200)",
    )
    common.add_argument(
        "--badness",
        type=float,
        default=0.0,
        help="Inject bad/dirty data (0..1). Recommended dev: 0.05 (default: 0)",
    )

    p_range = sub.add_parser(
        "baseline",
        parents=[common],
        help="Generate a baseline date range (daily partitions)",
    )
    p_range.add_argument("--start-date", required=True, help="YYYY-MM-DD")
    p_range.add_argument("--end-date", required=True, help="YYYY-MM-DD")

    p_day = sub.add_parser(
        "day",
        parents=[common],
        help="Generate a single ingestion day (dt partition)",
    )
    p_day.add_argument("--date", required=True, help="YYYY-MM-DD")

    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)

    if args.command == "baseline":
        generate_range(
            out_root=args.out,
            env=args.env,
            seed=args.seed,
            anchor_date=args.anchor_date,
            start_date=args.start_date,
            end_date=args.end_date,
            accounts=args.accounts,
            badness=args.badness,
        )
        return 0

    if args.command == "day":
        generate_single_day(
            out_root=args.out,
            env=args.env,
            seed=args.seed,
            anchor_date=args.anchor_date,
            date=args.date,
            accounts=args.accounts,
            badness=args.badness,
        )
        return 0

    raise AssertionError(f"Unhandled command: {args.command}")
