# Лабораторная работа 10 — облачные data-сервисы

## Запуск тестов

```bash
python start_localstack.py
python -m pytest tests/ -v
```

## Запуск системы

```bash
python cloud_client.py
python cloud_pipeline.py
python run_cloud_system.py
python cloud_monitor.py
```
## Остановка

```bash
docker compose down
```