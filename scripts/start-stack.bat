@echo off
cd /d "%~dp0.."
docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d --build
echo.
echo Open Airflow at http://localhost:8080 and trigger the market_daily_prices DAG.
