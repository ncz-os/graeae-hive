"""Commit funding changes and one fleet.alert message per weekly red episode."""

import json

from hive.bus import budget
from hive.bus.deps import commit_events
from hive.core.ids import uuidv7


async def commit_status(repo, tx, now):
    """Caller holds the provider-slot transaction lock while updating financial records."""
    snapshot = await budget.fleet_week(tx, now)
    week = snapshot["week_start"]
    state = snapshot["state"]
    active = await budget.one(tx, "SELECT week_start FROM hive_budget_alerts WHERE week_start=?", (week,))
    if active and state in ("amber", "ok"):
        await tx.execute("DELETE FROM hive_budget_alerts WHERE week_start=?", (week,))
    if state != "red" or active:
        await tx.commit()
        return

    await tx.execute("INSERT INTO hive_budget_alerts (week_start,raised_at) VALUES (?,?)", (week, now))
    msg_id = uuidv7()
    amount = snapshot["counted_total_micro"] / budget.MICRO
    cap = snapshot["ceiling_micro"] / budget.MICRO
    payload = {
        "kind": "weekly-budget",
        "severity": "critical",
        "text": f"Weekly fleet spending and open reservations have reached ${amount:,.2f} of the ${cap:,.2f} ceiling.",
        "week_start": week,
        "counted_total_micro": snapshot["counted_total_micro"],
        "ceiling_micro": snapshot["ceiling_micro"],
    }
    sender = "urn:hive:bus:budget"
    # post_message commits internally. The source writes, latch, message, and notification
    # must share one transaction or a crashed collector can lose or duplicate the alert.
    await tx.execute(
        "INSERT INTO messages(id,from_urn,to_urn,in_reply_to,topic,payload,ts) VALUES(?,?,?,?,?,?,?)",
        (msg_id, sender, None, None, "fleet.alert", json.dumps(payload), now),
    )
    event = {"id": msg_id, "from": sender, "to": None, "topic": "fleet.alert", "payload": payload}
    await commit_events(tx, [("message", event)])
