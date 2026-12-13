# Raccourcis (Linux / macOS / WSL / Git Bash). Sous Windows PowerShell : scripts\*.ps1
.PHONY: up down rebuild test test-unit secrets dagster-test

up:            ## Construire toute la plateforme depuis Git
	./scripts/bootstrap.sh

down:          ## Détruire le cluster
	./scripts/teardown.sh

rebuild: down up   ## Critère 1 : détruire puis reconstruire (le temps est affiché)

test:          ## Suite complète (nécessite WAREHOUSE_URI et DBT_BIN)
	pytest tests -v

test-unit:     ## Sans base de données
	pytest tests -v -m "not integration"

secrets:       ## Afficher les mots de passe
	python3 scripts/seed_secrets.py --show

dagster-test:
	pytest dagster_pipeline/tests -v
