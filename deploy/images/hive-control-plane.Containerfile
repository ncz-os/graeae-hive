# hive-control-plane: every control-plane loop in one process (PRODUCT-RELEASE-PLAN-20261111 2.2).
# Built by deploy/images/build.sh from the staged context (wheel/). Today's entry is the runner;
# it reads the bus over HTTP only and keeps its state in the control-plane store (HIVE_CP_DB or the
# Postgres schema once S4 lands). Every loop starts ``off``: nothing acts until loop_control says so.
ARG PYTHON_IMAGE=docker.io/library/python:3.12-slim
FROM ${PYTHON_IMAGE}

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_CONSTRAINT=/tmp/wheel/constraints.txt
COPY wheel/ /tmp/wheel/
# the repository files the package reads beside itself land beside it (deploy/images/repo-data.txt)
RUN pip install --no-cache-dir /tmp/wheel/*.whl asyncpg \
 && site=$(python3 -c 'import sysconfig; print(sysconfig.get_paths()["purelib"])') \
 && cp -r /tmp/wheel/repo-data/. "$site/" \
 && install -D -m 0644 /tmp/wheel/repo-data.txt /usr/local/share/hive/repo-data.txt \
 && rm -rf /tmp/wheel
ENV PIP_CONSTRAINT=

RUN useradd --create-home --uid 1000 hive \
 && mkdir -p /var/lib/hive \
 && chown hive:hive /var/lib/hive
USER hive
WORKDIR /var/lib/hive
ENV HIVE_CP_DB=/var/lib/hive/cp.db
ENTRYPOINT ["python3", "-m", "hive.cp.runner"]
CMD ["--interval", "60"]
