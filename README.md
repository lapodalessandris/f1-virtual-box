# F1 Virtual Box

Pipeline settimanale che estrae dati delle gare F1 da FastF1, li carica
su BigQuery e li trasforma con dbt.

## Stack

- Estrazione: FastF1 + pandas
- Storage: Google BigQuery
- Trasformazione: dbt-core (BigQuery adapter)
- Orchestrazione: GitHub Actions (cron settimanale)
- Auth: Workload Identity Federation

## Schedule

Lunedì 08:00 UTC. Una sessione Race per esecuzione.

## Sviluppo locale

    cd scraper
    python -m venv .venv && source .venv/bin/activate
    pip install -r requirements.txt
    gcloud auth application-default login
    python f1_scraper.py
