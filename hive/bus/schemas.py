"""Request/response schemas (Phase 1a extraction from agent_bus.py)."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator, model_validator

#: The routing lanes a job may ask for (2026-11-27): the lanes
#: ``GET /v1/route/select`` accepts. ``hard`` is the lane the worker asks for
#: when the submitter declares a heavy/critical authoring job.
JOB_LANES = ("coding", "hard", "bulk", "review")


class AgentRegister(BaseModel):
    # OPEN REGISTRATION + RUNTIME→KIND ENFORCEMENT (per Kimi advisory 2026-05-23).
    # Any agent registers; identity is recorded for transparency. Kind must align
    # with runtime (prevents opencode-misregistering-as-claude). Soft fields
    # below default to "unknown" if not declared.
    #
    #   runtime          = TOOL/ORCHESTRATOR (claude-code, opencode, codex, hermes, zeroclaw, openclaw, ic-engine, mnemos, human)
    #   model            = LLM (claude-opus-4-7, grok-4.3, kimi-k2.6, deepseek-v4-pro, gpt-5.5, gemini-3.1-pro, ...)
    #   provider         = INFERENCE HOST (anthropic, xai, ngc, openai, deepseek, together, groq, gemini, local-llamacpp, ...)
    #   kind             = URN routing segment — MUST be in RUNTIME_KIND_MAP[runtime] if runtime known
    #   autonomy_level   = autonomous / confirm-risky / interactive / unknown
    runtime: str = Field("unknown", pattern=r"^[a-z][a-z0-9-]{0,31}$")
    model: str = "unknown"
    provider: str = "unknown"
    host: str
    kind: str | None = Field(
        None,
        pattern=r"^[a-z][a-z0-9-]{0,31}$",
        description="URN routing segment — defaults to runtime",
    )
    autonomy_level: str = Field("unknown", description="autonomous / confirm-risky / interactive / unknown")
    auth_method: str = Field(
        "unknown",
        description="subscription (Max plan), api (pay-per-token), free, unknown",
    )
    plan_cap_usd: float | None = None  # monthly cap; defaults from DEFAULT_PLAN_CAPS by auth_method
    pid: int | None = None
    capabilities: list[str] | None = None
    version: str | None = None
    metadata: dict | None = None
    subscription_pools: list[str] | None = Field(default_factory=list)
    # Client advisory clock (2026-11-09 phantom-agent guard). The server stamps
    # started_at/last_heartbeat itself and IGNORES this value; it exists so a
    # caller that sends a clock can be REJECTED when it is absurdly in the
    # future instead of being silently dropped (a 2027 test-fixture clock once
    # minted never-stale agent rows through a direct persistence call).
    last_heartbeat: float | None = Field(
        None, description="advisory only; rejected when far in the future, never stored"
    )
    # Stable per-worker-instance identity for registration dedup (2026-06-15).
    # Workers run as systemd units `zeroclaw-wss-worker@N` / `zc-worker@N` with a
    # %i identity that is STABLE across restarts (unlike pid/session_id). When a
    # worker restarts and re-registers with the same (host, kind, instance), the
    # bus REPLACES its prior row instead of minting a new uuid4 URN -> ends the
    # dashboard duplicate-registration/inflation. OPTIONAL: agents that don't send
    # `instance` (claude/codex/system/mnemos/old workers) keep the original
    # mint-a-new-URN behavior, so this is fully backward-compatible and never
    # breaks an existing agent kind. Bounded pattern: prevents pathological keys.
    instance: str | None = Field(
        None,
        pattern=r"^[A-Za-z0-9._:@-]{1,64}$",
        description="stable per-worker-instance id for register dedup",
    )
    # Every model this worker is configured to dispatch on, beyond the single
    # host-default ``model`` column. The codex worker sends its ladder
    # (gpt-6-luna, gpt-6.1-terra, gpt-6.2-sol) here so submit-time admission
    # sees each rung as served; authorization-gated models are never listed.
    models: list[str] | None = None


class AgentHeartbeat(BaseModel):
    urn: str
    status: str = "online"
    metadata: dict | None = None
    # Advisory client clocks (2026-11-09 phantom-agent guard): rejected when far
    # in the future; the server stamps ts itself and ignores these values.
    ts: float | None = Field(None, description="advisory only; rejected when far in the future, never stored")
    last_heartbeat: float | None = Field(
        None, description="advisory only; rejected when far in the future, never stored"
    )


class AgentDeregister(BaseModel):
    reason: str | None = None


class HostMaintenance(BaseModel):
    """A maintenance request for one host's Hive workers (operator 2026-11-03).

    ``reap``: run the host's scratch reaper at the next safe point (between
    jobs, no build or pipeline running). ``drain``: write the host's drain
    marker, so it claims nothing new until someone removes it."""

    reap: bool = False
    drain: bool = False
    deadline_minutes: int | None = Field(default=None, ge=1, le=1440)
    resume: bool = False
    reason: str | None = None


class JobCreate(BaseModel):
    submitter_urn: str  # who is asking (user OR delegating agent)
    parent_job_id: str | None = None
    kind: str  # work type (code-edit/research/review/build/etc)
    description: str | None = None
    priority: int = 0  # higher = more urgent (default 0)
    deadline: float | None = None  # unix ts, optional SLA
    required_capabilities: list[str] | None = None  # worker must have ALL of these
    eligible_kinds: list[str] | None = None  # restrict to agent kinds; null = any
    eligible_hosts: list[str] | None = None  # restrict to agent hosts (e.g. ["cixmini"]); null = any
    pin_reason: str | None = None  # why eligible_hosts is set; omitting it makes the bus warn
    target_workspace: str | None = (
        None  # GRAEAE permanent-fix: bus-side first-class workspace (replaces worker KIND_WORKSPACE_MAP guessing)
    )
    # #10 FIX (review 2026-05-23): project tag — separate from worker capabilities.
    # 'riskyeats'/'investorclaw' are PROJECTS, not capabilities. Workers don't gain/lose
    # the ability to do work because of a project label; the label is for filter+routing.
    project: str | None = None
    max_retries: int = Field(2, ge=0, le=100, strict=True)
    zero_retry_reason: str | None = Field(None, max_length=2000)
    # Compatibility trap: this is never accepted as authorization. The create
    # route returns a clear 400 for non-empty attempts; only the admin route
    # records authorization server-side.
    codex_model_authorization: str | None = None

    @model_validator(mode="after")
    def require_zero_retry_reason(self):
        if self.max_retries == 0 and not (self.zero_retry_reason or "").strip():
            raise ValueError("max_retries=0 requires a nonblank zero_retry_reason")
        return self


    # COST DISCIPLINE (per CLAUDE.md llm-usage-policy):
    max_cost_tier: str = "B"  # adaptive tier cap: A=local/NGC first (free), B=Groq/xAI overflow (paid), C=reserve. Default B=Tier A preferred, Tier B fallback when Tier A overloaded.
    preferred_providers: list[str] | None = None  # ranked preference (first match wins among tier-eligible)
    preferred_models: list[str] | None = None  # ranked model preference
    # MNEMOS provenance:
    mnemos_refs: list[str] | None = None  # mem_XXX ids — context/handoffs/related work the worker should consult
    # DAG support:
    depends_on: list[str] | None = None  # job ids that must be status='done' before this job is dequeueable
    idempotency_key: str | None = None  # forced-rerun escape: a unique value is never coalesced
    # PR-fix routing (operator 2026-06-17): forge + repo + branch/PR to check out.
    site: str | None = None  # git_sites.json key (github/gitlab-ncz/codeberg/internal)
    repo: str | None = None  # owner/name path on that site
    head_branch: str | None = None  # branch / PR head to check out
    #: A work record (2026-11-25): who authored a branch pushed outside a Hive
    #: worker. Accepted ONLY on ``POST /v1/jobs/record``, where it becomes
    #: ``claimed_model`` and ``result.models.author``. A top-level
    #: ``author_model`` on ordinary ``POST /v1/jobs`` is refused with 422 rather
    #: than silently dropped, so a submitter never believes it was recorded.
    author_model: str | None = None
    # base_branch (PR-fix-extension 2026-10-21): optional upstream branch the
    # worker CLONES when `head_branch` doesn't exist upstream. The worker
    # creates `head_branch` locally off `base_branch`, mirroring how
    # deploy/hive-canonical-20261003 agent_bus.py carries the same key — see
    # `hive_worker.py`'s `job.get("base_branch")` reader on 4d4fc85. Optional
    # and nullable: existing callers that omit it stay backward-compatible;
    # the live HIVE_JOBS row carries NULL on pre-existing rows (the migration
    # only adds the column, never back-fills).
    base_branch: str | None = None
    review_head_sha: str | None = None
    pr_number: int | None = None
    #: The submitter's declared complexity of the work (2026-11-27):
    #: ``light | standard | heavy | critical`` (``hive/cp/complexity.py``).
    #: The worker routes a heavy/critical job onto the ``hard`` lane instead of
    #: the default coding lane, so complex work does not start on the free
    #: local rung. Optional: omitted means NULL, and today's behaviour.
    complexity_tier: str | None = None
    #: The routing lane the job asks for (2026-11-27): ``coding | hard | bulk |
    #: review`` (the lanes ``GET /v1/route/select`` accepts). Optional: omitted
    #: means the worker's own default (coding, or ``hard`` for a heavy/critical
    #: tier).
    lane: str | None = None

    @field_validator("complexity_tier")
    @classmethod
    def _check_complexity_tier(cls, value: str | None) -> str | None:
        """The tier must be one of ``complexity.TAGS``; anything else is a 422.

        A typo'd tier silently became "no tier" before: the job then routed on
        the default coding lane, which is exactly the failure this field
        exists to fix.
        """
        if value is None:
            return None
        from hive.cp import complexity as _complexity

        text = str(value).strip().lower()
        if text not in _complexity.TAGS:
            raise ValueError(f"complexity_tier must be one of {list(_complexity.TAGS)}, got {value!r}")
        return text

    @field_validator("lane")
    @classmethod
    def _check_lane(cls, value: str | None) -> str | None:
        """The lane must be one ``GET /v1/route/select`` accepts."""
        if value is None:
            return None
        text = str(value).strip().lower()
        if text not in JOB_LANES:
            raise ValueError(f"lane must be one of {list(JOB_LANES)}, got {value!r}")
        return text


class AuthorRecordRequest(BaseModel):
    """A work record for a branch pushed outside a Hive worker (2026-11-25).

    ``POST /v1/jobs/record`` stores a DONE row that says who wrote the branch:
    nothing claims a record, so the no-eligible-worker admission does not apply,
    and the reviewer / merge-train rules read the author from ``claimed_model``
    exactly as they do for an ordinary delivery. ``author_model`` is required
    here (an unknown model is refused, never silently dropped) and
    ``harness`` names the runtime that pushed the branch.
    """

    project: str | None = None
    repo: str
    base_branch: str
    head_branch: str
    head_sha: str
    commits: list[str] = Field(default_factory=list)
    author_model: str
    harness: str
    tests: Any = None
    description: str | None = None
    priority: int = 0
    #: Who is recording. Optional: the route takes the X-Hive-Actor header when
    #: this is omitted, and refuses when the two disagree.
    submitter_urn: str | None = None
    #: The files the push touched, when the commits do not carry them.
    files_changed: list[str] | None = None
    #: Model family the submitter believes the author is in. Advisory only: the
    #: bus resolves the family itself and never trusts this value.
    author_family: str | None = None


class CodexAuthorizationRequest(BaseModel):
    model: str = Field(min_length=1, max_length=128)
    billing: Literal["plan", "credits"] = "plan"


class JobOut(BaseModel):
    """The job response model (GET /v1/jobs, GET /v1/jobs/{id}).

    PREFERRED_* / DEPENDS_ON ROUND-TRIP FIX (fault 2026-10-17): JobCreate
    accepted ``preferred_models``/``preferred_providers``/``depends_on`` and the
    repository persisted them, but the read serializers never returned them —
    submitters' model preferences looked silently ignored and dependency
    ordering could not be verified from the API. They are DECLARED here (not
    just added to a dict) so a future serializer change that drops a field
    fails a test instead of silently regressing.

    Optional with a ``None`` default: rows written before this fix carry NULL,
    and ``preferred_*``/``depends_on`` are stored/returned as JSON arrays.
    """

    id: str
    submitter_urn: str
    parent_job_id: str | None = None
    kind: str
    description: str | None = None
    priority: int = 0
    status: str
    claimed_by: str | None = None
    started_at: float | None = None
    ended_at: float | None = None
    result: dict | None = None
    estimated_cost_usd: float | None = None
    required_capabilities: list[str] | None = None
    eligible_kinds: list[str] | None = None
    eligible_hosts: list[str] | None = None
    project: str | None = None
    max_cost_tier: str | None = None
    preferred_providers: list[str] | None = None
    preferred_models: list[str] | None = None
    depends_on: list[str] | None = None
    mnemos_refs: list[str] | None = None
    site: str | None = None
    repo: str | None = None
    head_branch: str | None = None
    base_branch: str | None = None
    # Submit-time branch admission (2026-10-25): the base_branch the worker
    # will create head_branch FROM, set only when head_branch was absent on
    # origin and base_branch existed there. NULL = nothing to create.
    branch_created_from: str | None = None
    pr_number: int | None = None
    #: The submitter's declared complexity tier (2026-11-27): light | standard
    #: | heavy | critical. NULL on rows written before the field existed.
    complexity_tier: str | None = None
    #: The routing lane the submitter asked for (2026-11-27): coding | hard |
    #: bulk | review. NULL = the worker's own default.
    lane: str | None = None
    max_retries: int | None = None
    retry_count: int | None = None
    claimed_at: float | None = None
    claim_lease_expires_at: float | None = None
    last_update_at: float | None = None
    claimed_model: str | None = None
    claimed_provider: str | None = None
    claimed_runtime: str | None = None
    claimed_cost_tier: str | None = None
    codex_model_authorization: str | None = None


class JobCleanupWarning(BaseModel):
    claimed_by: str = Field(min_length=1, max_length=255)
    retry_count: int | None = Field(None, ge=0)
    path: str = Field(min_length=1, max_length=4096)
    errno: int | None = None
    error: str = Field(min_length=1, max_length=128)


class JobUpdate(BaseModel):
    status: str
    result: dict | None = None
    claimed_by: str | None = None
    # SUBMITTER CANCELLATION (2026-10-25). A claimed job could only be updated
    # by its claimant, so a submitter could not cancel or supersede its own job
    # (an orchestrator had to force-DELETE the row and kill the worker). These
    # two fields are the ONLY extra input that path accepts:
    #
    #   reason       -- why the job is being stopped; recorded on the audit row
    #                   and in the job.cancelled event, so the claimant's
    #                   operator can see who stopped it and why.
    #   cancel_actor -- the urn claiming the cancellation. It is an identity
    #                   CLAIM, authorized against the job's submitter_urn or,
    #                   for an agent registered with the 'orchestrator'
    #                   capability, cross-job authority. It never widens what a
    #                   caller may write: any other field in the same request
    #                   is refused for a non-claimant cancel.
    #
    # Both are optional and NULL for every existing caller (workers send
    # neither), so this is backward-compatible.
    reason: str | None = Field(None, max_length=2000)
    cancel_actor: str | None = Field(None, max_length=255)
    tokens_in: int | None = None  # workers SHOULD report token usage on done/failed for cost audit
    tokens_out: int | None = None
    tokens_cached: int | None = None  # stored with usage in result JSON
    result_mnemos_id: str | None = None  # mem_XXX id where worker stored the outcome — closes provenance loop
    # Optional compare-and-set on the result (doctor autonomy, 2026-11-02):
    # every listed top-level result key must still hold the given value, and
    # the write is a result compare-and-set, else 409. Absent = old behaviour.
    expected_result_fields: dict | None = None
    # Optional status precondition (2026-11-07): when set, the PATCH is refused
    # with 409 unless the row is still in exactly this status. A caller that
    # must send ``status`` only to annotate a row (the hive-reviewer timer)
    # sends the status it read here too, so a stale read can never move the
    # row back to that status.
    expected_status: str | None = Field(None, max_length=32)
    # Routing re-assignment (queued/offered jobs only — use status=queued to re-route)
    eligible_kinds: list[str] | None = None
    eligible_hosts: list[str] | None = None
    # INFRASTRUCTURE RELEASE REASON (2026-11-19). An ADDITIVE, optional field:
    # a worker that claims a job but cannot start it (daemon preflight failed,
    # every ladder rung full, host paused) sends status="queued" with
    # release_reason="infra_release" (or the full reason string) so the bus
    # re-queues the row WITHOUT spending the submitter's retry budget. Absent
    # (None) is exactly the previous behaviour for every existing caller:
    # failed-status retries and expiry still increment retry_count, and a
    # queued release without this field behaves exactly as before. Bounded the
    # same way as ``reason``.
    release_reason: str | None = Field(None, max_length=2000)
    # MODEL PROVENANCE (2026-10-16). Workers report the runtime/model/provider/
    # cost-tier they ACTUALLY used when an attempt starts and on lease renewal.
    # Previously these keys were silently dropped (pydantic ignores extras), so
    # the bus kept showing the agent's registration model (e.g. 'zoder')
    # forever. Optional + strip + bounded: unset/None never clobbers the row.
    claimed_model: str | None = Field(None, max_length=128)
    claimed_provider: str | None = Field(None, max_length=128)
    claimed_runtime: str | None = Field(None, max_length=128)
    claimed_cost_tier: str | None = Field(None, max_length=128)

    @field_validator("reason", "cancel_actor", "release_reason", mode="before")
    @classmethod
    def _strip_cancel_fields(cls, v):
        if isinstance(v, str):
            v = v.strip()
            return v or None
        return v

    @field_validator(
        "claimed_model",
        "claimed_provider",
        "claimed_runtime",
        "claimed_cost_tier",
        mode="before",
    )
    @classmethod
    def _strip_provenance(cls, v):
        if isinstance(v, str):
            v = v.strip()
            return v or None
        return v


class ScheduleCreate(BaseModel):
    name: str
    interval_seconds: int = Field(
        ...,
        ge=60,
        le=86400 * 30,
        description="60s minimum (avoid hot-loop); 30d maximum",
    )
    job_template: dict  # full JobCreate body that will be submitted each tick
    enabled: bool = True


class MessagePublish(BaseModel):
    from_urn: str
    to_urn: str | None = None
    in_reply_to: str | None = None
    topic: str
    payload: dict


class RequeueRequest(BaseModel):
    job_ids: list[str]
    reason: str = "manual-requeue"
    # Operator override (2026-10-26): a job with no retry budget left (max_retries 0,
    # or retry_count >= max_retries) is only requeued when the caller sets this AND
    # gives a non-empty reason. Every override is logged and emitted as an event.
    override_max_retries: bool = False
    override_reason: str | None = None
    # ROUTE CHANGE on requeue (2026-11-05, INBOX 19): model names this attempt
    # must not be routed to again. Each is removed from the job's
    # ``preferred_models`` (case-insensitive); a list emptied that way is left
    # UNSET so any route may take the job. Absent or empty is exactly the
    # previous behaviour -- the row is requeued and its preferences untouched.
    avoid_models: list[str] = []
    # A claimed/running row is a worker's live work: it is skipped
    # (``skipped_in_flight``) unless the caller says ``force`` (audit 2026-11-11,
    # M13: a requeue silently cleared a live claim under its worker).
    force: bool = False


class ConditionalRequeueRequest(RequeueRequest):
    model_config = {"extra": "forbid"}
    job_ids: list[str] = Field(min_length=1, max_length=1)
    expected_status: str = Field(min_length=1)
    expected_retry_count: int = Field(strict=True, ge=0)
    operation_id: str = Field(pattern=r"^[0-9a-f]{64}$")


class ReviewRequest(BaseModel):
    """A control-plane reviewer asks for the review child of one needs-review row."""

    job_id: str
    reviewer_route: str
    reason: str = "control-plane-review"
    automatic: bool = False


class ReviewAtHeadRequest(ReviewRequest):
    """Dispatch an automatic review only for this exact observed commit."""

    automatic: Literal[True] = True
    expected_head: str = Field(pattern=r"^(?:[0-9a-f]{40}|[0-9a-f]{64})$")


class BoundedReviewRequest(ReviewRequest):
    """Submit or reroute strictly through a reservation-capable worker."""

    automatic: Literal[True] = True
    expected_head: str | None = Field(default=None, pattern=r"^(?:[0-9a-f]{40}|[0-9a-f]{64})$")
    reroute: bool = False


class ReviewRerouteRequest(BaseModel):
    """The reviewer loop moves a QUEUED review child to another reviewer route."""

    job_id: str  # the review child
    reviewer_route: str
    reason: str = "review-reroute"
    automatic: bool = False


class OfferRequest(BaseModel):
    """A control-plane placer offers a queued job to specific worker hosts."""

    job_id: str
    hosts: list[str]
    reason: str = "control-plane-offer"


class UpstreamRequest(BaseModel):
    """A job filed as an upstream PR/MR (INBOX 26)."""

    job_id: str
    url: str
    repo: str = ""
    number: int | None = None
    state: str = "open"


class ApproveRequest(BaseModel):
    """A recorded human approval for one merge-train job (item 25)."""

    job_id: str
    approved_by: str
    ttl_s: float = 3600.0
    reason: str = "merge-train-approval"


class PurgeRequest(BaseModel):
    job_ids: list[str]
    reason: str = "doctor-dlq-remove"


class JobPurgeRequest(BaseModel):
    kind_prefix: str | None = None
    status: str | None = None
    statuses: list[str] | None = None
    description_contains: str | None = None
    submitter_urn: str | None = None
    older_than_seconds: float | None = None
    ids: list[str] | None = None
    include_active: bool = False
    reason: str = "housekeeping-purge"


class ReclassifyRequest(BaseModel):
    job_ids: list[str]
    status: str
    reason: str = "doctor-dlq-reclassify"
    # Same operator override as RequeueRequest; only consulted for status="queued".
    override_max_retries: bool = False
    override_reason: str | None = None
    # A FIELD repair, not a status move: the doctor's remediation plans
    # {row_field: {before, after}} and its executor posts the flattened
    # {name: after} map here. Until this existed the route dropped it (pydantic
    # ignores unknown keys), so the doctor "fixed" rows whose fields never
    # changed and re-classified the same cause until the attempt cap.
    # Merged into the row's result; only consulted when the row stays out of
    # the queue (a requeue archives and clears the result, FB51).
    fields: dict[str, Any] | None = None
    # Optional compare-and-set on the PROVEN result (doctor autonomy,
    # 2026-11-02): ``{key: value}`` every listed top-level result key must
    # still hold, checked in the same transaction as the write; a mismatch is
    # reported as ``skipped_conflict``. Absent for every existing caller.
    expected_result_fields: dict[str, Any] | None = None
    # Optional compare-and-set on the row's own columns (doctor supervisor,
    # 2026-11-03): the ``status`` and ``retry_count`` the caller planned
    # from. Checked in the same transaction and carried in the UPDATE, so a
    # row that moved (or was retried) after the plan is ``skipped_conflict``.
    expected_status: str | None = None
    expected_retry_count: int | None = None
    # A claimed/running row is skipped (``skipped_in_flight``) unless the caller
    # planned from that very status (``expected_status``) or says ``force`` (M13).
    force: bool = False
