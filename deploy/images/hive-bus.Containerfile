# hive-bus: the bus API and the dashboard (PRODUCT-RELEASE-PLAN-20261111 2.1). Built by
# deploy/images/build.sh from the staged context (wheel/, dashboard/). No state in the image: the
# jobs backend and the control-plane store are configured by environment (HIVE_BACKEND, the DSN).
ARG PYTHON_IMAGE=docker.io/library/python:3.12-slim
FROM ${PYTHON_IMAGE}

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_CONSTRAINT=/tmp/wheel/constraints.txt
COPY wheel/ /tmp/wheel/
# asyncpg is the Postgres driver the backend imports lazily (hive/persistence/postgres.py);
# the repository files the package reads beside itself land beside it (deploy/images/repo-data.txt)
RUN pip install --no-cache-dir /tmp/wheel/*.whl asyncpg \
 && site=$(python3 -c 'import sysconfig; print(sysconfig.get_paths()["purelib"])') \
 && cp -r /tmp/wheel/repo-data/. "$site/" \
 && install -D -m 0644 /tmp/wheel/repo-data.txt /usr/local/share/hive/repo-data.txt \
 && rm -rf /tmp/wheel
ENV PIP_CONSTRAINT=

# the dashboard and its static bundle at the paths the bus serves them from (hive/bus/routers/system.py,
# hive/bus/app.py); the store directory for a SQLite backend, owned by the service user
COPY dashboard/ /srv/agent-bus/
RUN useradd --create-home --uid 1000 hive \
 && mkdir -p /var/lib/hive \
 && chown -R hive:hive /var/lib/hive /srv/agent-bus
USER hive
WORKDIR /var/lib/hive
ENV HIVE_DASHBOARD_PATH=/srv/agent-bus/dashboard.html
EXPOSE 5005
ENTRYPOINT ["uvicorn", "hive.bus.app:app", "--workers", "1"]
CMD ["--host", "0.0.0.0", "--port", "5005"]
