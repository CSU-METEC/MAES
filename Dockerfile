FROM python:3.14-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    POETRY_VIRTUALENVS_CREATE=false

WORKDIR /maes

# Dependencies first, from the lock file, so a code change does not reinstall them
COPY pyproject.toml poetry.lock ./
RUN pip install poetry && poetry install --only main --no-interaction --no-ansi

COPY . .

# "docker run <image>" runs the default study; arguments after the image name go to SiteMain2.py.
# Mount a host folder on /maes/output to keep the results.
ENTRYPOINT ["python", "src/SiteMain2.py"]
