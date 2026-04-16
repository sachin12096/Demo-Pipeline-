# Insights360 DBT Project

This repository contains the dbt project and orchestration scripts for the Insights360 data platform.  
The project is structured for multi-environment support (dev, prod, local) and is run via a Python runner script.

---

## Project Structure

```
dbt_job/
│
├── dbt_runner.py         # Python script to orchestrate dbt runs
├── README.md             # Project documentation (this file)
├── artifacts/            # Stores dbt run artifacts (timestamped)
├── logs/                 # dbt logs
├── target/               # dbt target directory (compiled SQL, manifest, etc.)
│
└── dbt/
    ├── dbt_project.yml   # Main dbt project configuration
    ├── profiles.yml      # DBT profiles for different environments/adapters
    ├── README.md         # dbt-specific documentation
    ├── analyses/         # dbt analyses (optional)
    ├── macros/           # Custom dbt macros
    ├── models/           # dbt models (organized by layer, e.g., silver, gold)
    ├── seeds/            # dbt seeds (optional)
    ├── snapshots/        # dbt snapshots (optional)
    └── tests/            # dbt tests (optional)
```

---

## How It Works

- **Orchestration:**  
  All dbt commands are run through `dbt_runner.py`, which sets up environment variables and invokes dbt with the correct configuration for your environment (dev, prod, local).
- **Configuration:**  
  - `dbt/dbt_project.yml` defines model paths, schema assignment, and other dbt settings.
  - `dbt/profiles.yml` defines connection profiles for different environments/adapters.
- **Artifacts:**  
  Each dbt run saves its artifacts (manifest, run results, etc.) in a timestamped folder under `artifacts/`.

---

## Running the Project

### 1. **Set Up Your Environment**

- Ensure Python and dbt are installed.
- Install any required Python dependencies.

### 2. **Run dbt via the Runner Script**

From the `dbt_job` directory, run:

```sh
python dbt_runner.py
```

You can specify the environment and models via environment variables or by editing the script:

- `DBT_ENV` (e.g., `dev`, `prod`, `local`)
- `DBT_MODELS` (e.g., `silver.*`, `gold.*`, or both)

Example:

```sh
DBT_ENV=dev DBT_MODELS="silver.*,gold.*" python dbt_runner.py
```

### 3. **Artifacts and Logs**

- Run artifacts are saved in `artifacts/` with a timestamp.
- Logs are available in `logs/dbt.log`.
- dbt's compiled output and manifest are in `target/`.

---

## Environment and Schema Configuration

- **Dynamic schemas** are set via environment variables in the runner and referenced in `dbt_project.yml` and `sources.yml`.
- Example schema config in `dbt/dbt_project.yml`:
  ```yaml
  models:
    your_project_name:
      silver:
        +schema: "{{ env_var('DBT_SILVER_SCHEMA', 'silver_dev') }}"
      gold:
        +schema: "{{ env_var('DBT_GOLD_SCHEMA', 'gold_dev') }}"
  ```
- Example source config in `dbt/models/sources.yml`:
  ```yaml
  sources:
    - name: bronze
      schema: "{{ env_var('DBT_SOURCE_SCHEMA', 'bronze_dev') }}"
      tables:
        - name: your_table_name
  ```

---

## Customization

- Add or modify models in `dbt/models/`.
- Add macros in `dbt/macros/`.
- Adjust environment variables or runner logic in `dbt_runner.py` as needed for your workflow.