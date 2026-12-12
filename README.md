SQLAlchemy dialect for Google Cloud Datastore in Firestore mode
========================
[![Python CI](https://github.com/splasky/Python-datastore-sqlalchemy/actions/workflows/python-ci.yaml/badge.svg)](https://github.com/splasky/Python-datastore-sqlalchemy/actions/workflows/python-ci.yaml)
## Important
If you use this package, please [star the repository on GitHub](https://github.com/splasky/Python-datastore-sqlalchemy). Your star helps me gauge adoption and decide how much time to spend maintaining it.

## Maintenance status

This project is in maintenance mode. Maintenance focuses on bug fixes, security fixes, and compatibility with SQLAlchemy and Apache Superset.

## Installation

Install from PyPI:
```bash
pip install python-datastore-sqlalchemy
```

Install from a local checkout:
```bash
uv pip install -e .
```

Runtime dependencies are declared in `pyproject.toml`. `requirements.txt` is not used by this project.

## Usage

```python
from sqlalchemy import create_engine, text

engine = create_engine(
    "datastore://my-project/?database=my-db",
    credentials="path/to/credentials.json",
)

with engine.connect() as conn:
    result = conn.execute(text("SELECT * FROM test_table"))
    print(result.fetchall())
```

The Datastore URL accepts `database`, `location`, `credentials_path`,
`credentials_base64`, `arraysize`, `list_tables_page_size`, and
`user_supplied_client` as query parameters. It also accepts a project in the
host and an optional dataset in the URL path.

## Preview

<img src="assets/pie.png">

SQL and GQL syntax coverage varies by query. If you encounter a query error, open a GitHub issue with a minimal reproducible query and the package version.

## How to contribute

Feel free to open issues and pull requests on GitHub.

## Development

CI tests Python 3.11 through 3.15. The package requires Python 3.11 or newer. uv defaults to Python 3.15 for local development. The lockfile is tracked so local development and CI use the same dependency resolution.

Install the development environment:
```bash
uv sync --locked
```

Run the test suite:
```bash
uv run pytest
```

The Datastore-backed tests require the Google Cloud SDK with the `beta` and `cloud-datastore-emulator` components installed. If `gcloud` is not on `PATH`, point the test fixture at it explicitly:
```bash
GCLOUD_PATH=/path/to/google-cloud-sdk/bin/gcloud uv run pytest
```

## Development Notes

- [Develop a SQLAlchemy and its dialects](https://hackmd.io/lsBW5GCVR82SORyWZ1cssA?view)
