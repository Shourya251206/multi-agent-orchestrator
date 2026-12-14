# Offline-friendly image: wheels are pre-downloaded by scripts/build_images.sh into var/wheelhouse
# from requirements.lock (exact pins), so the build needs no network access.
FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PIP_NO_CACHE_DIR=1
WORKDIR /app
COPY requirements.lock /app/requirements.lock
COPY var/wheelhouse /wheels
RUN pip install --no-index --find-links /wheels -r /app/requirements.lock && rm -rf /wheels
COPY src /app/src
COPY fixtures /app/fixtures
COPY configs /app/configs
ENV PYTHONPATH=/app/src
RUN useradd -r -u 10001 mao && chown -R mao /app
USER mao
