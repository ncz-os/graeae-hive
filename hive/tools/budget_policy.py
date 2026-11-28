"""Preview or install reconciled, absolute policy ceilings for bus reservations."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path

from hive.bus import budget
from hive.bus.budget import MICRO, window
from hive.persistence.factory import get_hive_repository

HANDOFF = Path(__file__).resolve().parents[1] / "core" / "budget-caps-20261127.json"
EFFECTIVE = "2026-11-27"
UNBOUNDED_END = 253402300799  # Used only to inspect credits whose end is not yet specified.


class PolicyError(ValueError):
    """A safe diagnostic for an invalid operator baseline."""


def read_json(path):
    def unique(pairs):
        out = {}
        for key, value in pairs:
            if key in out:
                raise PolicyError(f"duplicate JSON key {key}")
            out[key] = value
        return out

    return json.loads(Path(path).read_text(), parse_float=Decimal, object_pairs_hook=unique)


def money(value, *, maximum_micro=200 * MICRO):
    """Exact nonnegative USD in microdollars; never round an operator's limit."""
    if not isinstance(value, (str, int, Decimal)) or isinstance(value, bool):
        raise PolicyError("expected an explicit USD amount")
    try:
        usd = Decimal(value)
        if not usd.is_finite() or not 0 <= usd <= Decimal(maximum_micro) / MICRO:
            raise PolicyError("USD amount outside supported policy range")
        if usd != usd.quantize(Decimal("0.000001")):
            raise PolicyError("amount has sub-microdollar precision")
        return int(usd * MICRO)
    except InvalidOperation as exc:
        raise PolicyError("invalid USD amount") from exc


def utc_date(value):
    parsed = datetime.strptime(value, "%Y-%m-%d").replace(tzinfo=UTC)
    if parsed.date().isoformat() != value:
        raise PolicyError("expected YYYY-MM-DD")
    return int(parsed.timestamp())


def date_text(stamp):
    return datetime.fromtimestamp(stamp, UTC).date().isoformat()


def utc_time(value):
    fmt = "%Y-%m-%dT%H:%M:%SZ"
    if not isinstance(value, str):
        raise PolicyError("expected a UTC timestamp ending in Z")
    parsed = datetime.strptime(value, fmt).replace(tzinfo=UTC)
    if parsed.strftime(fmt) != value:
        raise PolicyError("expected a UTC timestamp with whole seconds")
    return int(parsed.timestamp())


def external_fields(account, micro, as_of):
    if account != "fleet":
        return {}
    return {
        "external_micro": micro,
        "external_as_of": datetime.fromtimestamp(as_of, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        if as_of is not None
        else None,
    }


@dataclass(frozen=True)
class Bucket:
    account: str
    period: str
    start: int
    end: int | None
    maximum: int


def buckets(handoff, now):
    providers = handoff["providers"]
    fleet = handoff["fleet"]
    deep = providers["deepseek-direct"]
    anth = providers["anthropic-credit"]
    openai = providers["openai-api-credit"]
    mimo = providers["mimo-direct"]
    meta = providers["meta-muse-api"]
    if fleet["window"] != "week" or "window" in deep or "ceiling_usd" in deep:
        raise PolicyError("unsupported handoff window")
    if money(fleet["ceiling_usd"]) != budget.WEEKLY_CEILING or fleet["warn_at_pct"] != 70:
        raise PolicyError("unsupported weekly ceiling or warning threshold")
    if any(type(provider.get("counts_toward_fleet_ceiling")) is not bool for provider in providers.values()):
        raise PolicyError("each provider must declare counts_toward_fleet_ceiling")
    counted = {name for name, provider in providers.items() if provider["counts_toward_fleet_ceiling"]}
    excluded = set(providers) - counted
    if counted != set(budget.FLEET_COUNTED) or excluded != set(budget.FLEET_EXCLUDED):
        raise PolicyError("handoff and reservation fleet accounts disagree")
    if (anth["credit_start_date"], openai["expires"], meta["until"]) != (EFFECTIVE, "2026-12-26", "2026-12-01"):
        raise PolicyError("unsupported handoff dates")
    if money(anth["hard_stop_remaining_usd"]) != 10 * MICRO or money(anth["warn_remaining_usd"]) != 60 * MICRO:
        raise PolicyError("unsupported Anthropic reserve or warning")
    effective = utc_date(EFFECTIVE)
    if now < effective:
        raise PolicyError("handoff is not effective yet")
    limits = {
        ("fleet", "week"): budget.WEEKLY_CEILING,
        ("anthropic-credit", "credit"): min(175 * MICRO, money(anth["credit_start_usd"]) - 10 * MICRO),
        ("anthropic-credit", "day_soft"): min(20 * MICRO, money(anth["soft_daily_usd"])),
        ("openai-api-credit", "credit"): min(100 * MICRO, money(openai["grant_usd"])),
        ("mimo-direct", "credit"): min(40 * MICRO, money(mimo["credit_usd"]), money(mimo["fleet_backstop_usd"])),
        ("meta-muse-api", "week"): 0 if now < utc_date(meta["until"]) else money(meta["ceiling_usd"]),
    }
    result = {}
    for (account, period), maximum in limits.items():
        if maximum < 0:
            raise PolicyError("reserve exceeds grant")
        if period == "credit":
            start, end = effective, utc_date(openai["expires"]) if account == "openai-api-credit" else None
        else:
            start, end = window(now, period)
        if end is None or now < end:
            result[account, period] = Bucket(account, period, start, end, maximum)
    return result


def template(rules):
    return {
        "apply_before": None,
        "buckets": [
            {
                "account": rule.account,
                "period": rule.period,
                "begins_at": date_text(rule.start),
                "ends_at": date_text(rule.end) if rule.end else None,
                "maximum_usd": str(Decimal(rule.maximum) / MICRO),
                "expected_revision": None,
                "net_cap_usd": None,
                **({"external_counted_usd": None, "external_as_of": None} if rule.account == "fleet" else {}),
            }
            for rule in rules.values()
        ],
    }


def proposals(handoff, baseline, now):
    rules = buckets(handoff, now)
    if not isinstance(baseline.get("buckets"), list) or not baseline["buckets"]:
        raise PolicyError("expected at least one reconciled bucket")
    if now >= utc_time(baseline["apply_before"]):
        raise PolicyError("reconciliation expired")
    result = {}
    for row in baseline["buckets"]:
        key = row["account"], row["period"]
        if key not in rules or key in result:
            raise PolicyError(f"unknown, inactive or duplicate bucket {key}")
        rule = rules[key]
        start, end = utc_date(row["begins_at"]), utc_date(row["ends_at"])
        if start != rule.start or not start <= now < end or (rule.end is not None and end != rule.end):
            raise PolicyError(f"invalid or inactive UTC bounds for {key}")
        cap = money(row["net_cap_usd"])
        revision = row["expected_revision"]
        if revision is not None and (type(revision) is not int or revision < 0):
            raise PolicyError(f"invalid expected revision for {key}")
        external, as_of = 0, None
        if rule.account == "fleet":
            external = money(row.get("external_counted_usd"), maximum_micro=2**63 - 1)
            as_of = utc_time(row.get("external_as_of"))
            if not start <= as_of <= now:
                raise PolicyError("external_as_of must be within the active week and at or before now")
        elif "external_counted_usd" in row or "external_as_of" in row:
            raise PolicyError("external counted spend belongs to the fleet week")
        if cap > max(0, rule.maximum - external):
            raise PolicyError(f"net cap exceeds handoff for {key}")
        result[key] = (start, end, cap, revision, external, as_of)
    return result


async def existing(tx, account, period, start, end):
    async with tx.execute(
        "SELECT begins_at,ends_at,cap_micro,revision,external_micro,external_as_of FROM hive_budget_limits "
        "WHERE account=? AND period=? AND begins_at<? AND ends_at>?",
        (account, period, end, start),
    ) as cursor:
        rows = await cursor.fetchall()
    if len(rows) > 1 or (rows and rows[0][0] != start):
        raise PolicyError(f"overlapping budget policy for {account}/{period}")
    return tuple(rows[0]) if rows else None


async def apply_policy(repo, handoff, baseline, *, clock=time.time):
    async with repo.connection() as tx:
        try:
            await repo.lock_provider_slots(tx)
            now = clock()
            changes = proposals(handoff, baseline, now)
            outcomes = []
            for (account, period), (start, end, cap, expected, external, as_of) in changes.items():
                old = await existing(tx, account, period, start, end)
                next_revision = 1 if expected is None else expected + 1
                if old and as_of is not None and old[5] is not None and as_of < old[5]:
                    raise PolicyError(f"external_as_of precedes the recorded observation for {account}/{period}")
                if (
                    old
                    and old[1:3] == (end, cap)
                    and old[4:] == (external, as_of)
                    and old[3] in (expected, next_revision)
                ):
                    action = "unchanged"
                    revision = old[3]
                elif expected is None and not old:
                    await tx.execute(
                        "INSERT INTO hive_budget_limits "
                        "(account,period,begins_at,ends_at,cap_micro,revision,external_micro,external_as_of) "
                        "VALUES (?,?,?,?,?,?,?,?)",
                        (account, period, start, end, cap, next_revision, external, as_of),
                    )
                    action, revision = "inserted", next_revision
                elif old and old[3] == expected:
                    await tx.execute(
                        "UPDATE hive_budget_limits SET ends_at=?,cap_micro=?,revision=?,external_micro=?,external_as_of=? "
                        "WHERE account=? AND period=? AND begins_at=? AND revision=?",
                        (end, cap, next_revision, external, as_of, account, period, start, expected),
                    )
                    action, revision = "updated", next_revision
                else:
                    raise PolicyError(f"revision conflict for {account}/{period}; inspect and reconcile again")
                outcomes.append(
                    dict(
                        account=account,
                        period=period,
                        action=action,
                        revision=revision,
                        cap_micro=cap,
                        **external_fields(account, external, as_of),
                    )
                )
            from hive.bus.budget_alerts import commit_status

            await commit_status(repo, tx, now)
            return outcomes
        except BaseException:
            await tx.rollback()
            raise


async def inspect_policy(repo, handoff, *, clock=time.time):
    async with repo.connection() as tx:
        try:
            await repo.lock_provider_slots(tx)
            now = clock()
            result = []
            for rule in buckets(handoff, now).values():
                end = rule.end or UNBOUNDED_END
                old = await existing(tx, rule.account, rule.period, rule.start, end)
                if old:
                    end = old[1]
                args = [rule.start, end]
                where = "created_at>=? AND created_at<?"
                if rule.account == "fleet":
                    where += " AND " + budget.COUNTED_SQL
                    args.extend(budget.FLEET_EXCLUDED)
                else:
                    where += " AND account=?"
                    args.append(rule.account)
                async with tx.execute(
                    f"SELECT state,SUM(amount_micro) FROM hive_budget_calls WHERE {where} GROUP BY state", tuple(args)
                ) as cur:
                    totals = {state: int(amount) for state, amount in await cur.fetchall()}
                result.append(
                    {
                        "account": rule.account,
                        "period": rule.period,
                        "begins_at": date_text(rule.start),
                        "ends_at": date_text(end) if end != UNBOUNDED_END else None,
                        "active": bool(old and rule.start <= now < end),
                        "revision": old[3] if old else None,
                        "cap_micro": old[2] if old else None,
                        **external_fields(rule.account, old[4] if old else None, old[5] if old else None),
                        "recorded_micro_by_state": totals,
                    }
                )
            return result
        finally:
            await tx.rollback()


async def reconcile_receipt(repo, evidence, *, clock=time.time):
    """Close an orphaned charge only with an operator-verified billing receipt."""
    attempt = evidence["attempt_id"]
    digest = evidence["receipt_sha256"]
    inputs, outputs = evidence["input_tokens"], evidence["output_tokens"]
    if not isinstance(attempt, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", attempt):
        raise PolicyError("invalid attempt ID")
    if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
        raise PolicyError("expected SHA-256 of billing evidence")
    if any(type(value) is not int or not 0 <= value <= 2**31 - 1 for value in (inputs, outputs)):
        raise PolicyError("expected measured input and output token counts")
    async with repo.connection() as tx:
        await repo.lock_provider_slots(tx)
        now = clock()
        await budget.expire(tx, now)
        row = await budget.one(
            tx,
            "SELECT state,account,in_price,out_price,dispatched_at,receipt_sha256,"
            "used_in,used_out,amount_micro FROM hive_budget_calls WHERE attempt_id=?",
            (attempt,),
        )
        if row and row[0] == "settled" and tuple(row[5:8]) == (digest, inputs, outputs):
            return {"state": "settled", "charged_micro": row[8]}
        if not row or row[0] != "uncertain":
            raise PolicyError("attempt is not awaiting billing evidence")
        if await budget.one(tx, "SELECT attempt_id FROM hive_budget_calls WHERE receipt_sha256=?", (digest,)):
            raise PolicyError("billing evidence already reconciled")
        result = await budget.settle_usage(tx, attempt, *row[1:5], now, inputs, outputs, receipt=digest)
        from hive.bus.budget_alerts import commit_status

        await commit_status(repo, tx, now)
        return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", nargs="?", type=Path)
    parser.add_argument("--handoff", type=Path, default=HANDOFF)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--apply", action="store_true")
    mode.add_argument("--inspect", action="store_true")
    mode.add_argument(
        "--reconcile-receipt", action="store_true", help="reconcile an expired sent call from verified billing evidence"
    )
    parser.add_argument("--backend", choices=("sqlite", "postgres", "mysql", "db2", "oracle"))
    parser.add_argument("--database", type=Path, help="existing SQLite bus database")
    args = parser.parse_args(argv)
    try:
        handoff = read_json(args.handoff)
        if ((args.apply or args.reconcile_receipt) and not args.baseline) or (args.inspect and args.baseline):
            raise PolicyError("apply requires a baseline; inspect takes no baseline")
        baseline = read_json(args.baseline) if args.baseline else None
        if not (args.apply or args.inspect or args.reconcile_receipt):
            if args.baseline:
                rows = proposals(handoff, baseline, time.time())
                output = [
                    {
                        "account": key[0],
                        "period": key[1],
                        "cap_micro": row[2],
                        **external_fields(key[0], row[4], row[5]),
                    }
                    for key, row in rows.items()
                ]
            else:
                output = template(buckets(handoff, time.time()))
        else:
            if not args.backend or (args.backend == "sqlite" and not (args.database and args.database.is_file())):
                raise PolicyError("name the backend and an existing --database for SQLite")
            if args.database and args.backend != "sqlite":
                raise PolicyError("--database only applies to SQLite")
            dsn_names = {
                "postgres": ("POSTGRES_DSN", "HIVE_PG_DSN"),
                "mysql": ("MYSQL_DSN", "MARIADB_DSN"),
                "oracle": ("ORACLE_DSN",),
                "db2": ("DB2_DSN", "HIVE_DB2_DSN"),
            }
            if args.backend in dsn_names and not any(os.environ.get(name) for name in dsn_names[args.backend]):
                raise PolicyError("configure an explicit DSN for the selected backend")

            async def run():
                try:
                    repo = get_hive_repository(args.backend, db_path=str(args.database) if args.database else None)
                    try:
                        if args.reconcile_receipt:
                            return await reconcile_receipt(repo, baseline, clock=time.time)
                        return await (
                            apply_policy(repo, handoff, baseline, clock=time.time)
                            if args.apply
                            else inspect_policy(repo, handoff, clock=time.time)
                        )
                    finally:
                        await repo.close()
                except PolicyError:
                    raise
                except Exception:
                    # Driver diagnostics can include a credential-bearing DSN.
                    parser.exit(1, "Budget database unavailable or operation failed. Inspect policy before retrying.\n")

            output = asyncio.run(run())
    except (ValueError, TypeError, KeyError, OSError) as exc:
        parser.exit(1, f"Budget policy refused: {exc}\n")
    except Exception:
        parser.exit(1, "Budget database unavailable or not migrated; no policy update committed.\n")
    print(json.dumps(output, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
