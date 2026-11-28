"""Additive spend-accounting tables shared by the bus backends."""

TABLES = {
    "hive_budget_alerts": """
        week_start {wide} PRIMARY KEY, raised_at {real} NOT NULL
    """,
    "hive_budget_limits": """
        account VARCHAR(64) NOT NULL, period VARCHAR(16) NOT NULL,
        begins_at {wide} NOT NULL, ends_at {wide} NOT NULL,
        cap_micro {wide} NOT NULL, external_micro {wide} DEFAULT 0 NOT NULL, external_as_of {real}, revision {wide} DEFAULT 0 NOT NULL, PRIMARY KEY (account, period, begins_at)
    """,
    "hive_budget_calls": """
        attempt_id VARCHAR(64) PRIMARY KEY, job_id VARCHAR(64) NOT NULL,
        actor VARCHAR(512) NOT NULL, claim_stamp {real} NOT NULL,
        provider VARCHAR(128) NOT NULL, model VARCHAR(256) NOT NULL, account VARCHAR(64) NOT NULL,
        in_bound {wide} NOT NULL, out_bound {wide} NOT NULL,
        in_price VARCHAR(64) NOT NULL, out_price VARCHAR(64) NOT NULL,
        amount_micro {wide} NOT NULL, state VARCHAR(16) NOT NULL,
        used_in {wide}, used_out {wide}, receipt_sha256 VARCHAR(64),
        created_at {real} NOT NULL, expires_at {real} NOT NULL, dispatched_at {real}, ended_at {real}
    """,
    "hive_spend_snapshots": """
        provider VARCHAR(24) NOT NULL, sampled_at {real} NOT NULL,
        state VARCHAR(16) NOT NULL, balance_usd {real}, daily_report VARCHAR(4000),
        PRIMARY KEY (provider, sampled_at)
    """,
    "hive_spend_calls": """
        event_id VARCHAR(64) PRIMARY KEY, observed_at {real} NOT NULL,
        provider VARCHAR(32) NOT NULL, billing VARCHAR(16) NOT NULL,
        host VARCHAR(128) NOT NULL, job_id VARCHAR(64),
        tokens_in {wide}, tokens_out {wide},
        tokens_total {wide} NOT NULL, estimated_usd {real}
    """,
    "hive_spend_codex_auth": """
        job_id VARCHAR(64) PRIMARY KEY, model VARCHAR(128) NOT NULL,
        authorized_at {real} NOT NULL
    """,
}

INDEXES = {
    "hive_budget_calls_time": "hive_budget_calls (created_at)",
    "hive_budget_calls_account": "hive_budget_calls (account, created_at)",
    "hive_spend_calls_time": "hive_spend_calls (observed_at)",
    "hive_spend_calls_job": "hive_spend_calls (job_id)",
}


def table_ddl(name: str, backend: str) -> str:
    real = {"oracle": "BINARY_DOUBLE", "db2": "DOUBLE", "mysql": "DOUBLE"}.get(backend, "DOUBLE PRECISION")
    columns = TABLES[name].format(real=real, wide="NUMBER(19)" if backend == "oracle" else "BIGINT")
    if backend == "oracle":
        columns = columns.replace("VARCHAR(", "VARCHAR2(")
    guard = " IF NOT EXISTS" if backend in {"sqlite", "postgres", "mysql"} else ""
    return f"CREATE TABLE{guard} {name} ({columns})"


def portable_ddl(backend: str) -> str:
    statements = [table_ddl(name, backend) for name in TABLES]
    if backend == "mysql":
        for name, target in INDEXES.items():
            table = target.split()[0]
            statements.extend([
                f"SET @hive_index_ddl = (SELECT IF(COUNT(*) = 0, 'CREATE INDEX {name} ON {target}', "
                f"'SELECT 1') FROM information_schema.statistics WHERE table_schema = DATABASE() "
                f"AND table_name = '{table}' AND index_name = '{name}')",
                "PREPARE hive_index_stmt FROM @hive_index_ddl",
                "EXECUTE hive_index_stmt",
                "DEALLOCATE PREPARE hive_index_stmt",
            ])
    else:
        statements.extend(f"CREATE INDEX IF NOT EXISTS {name} ON {target}" for name, target in INDEXES.items())
    return "\n" + ";\n".join(statements) + ";\n"
