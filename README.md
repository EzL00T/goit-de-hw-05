# Домашнє завдання 5: Apache Kafka

Проєкт імітує датчики будівлі, передає їхні показники через Kafka та окремо публікує сповіщення про критичну температуру й вологість.

## Вимоги

- Python 3.10 або новіший
- Docker Desktop із Docker Compose

## Підготовка

Відкрийте PowerShell у папці проєкту та виконайте:

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
Copy-Item .env.example .env
docker compose up -d
```

Якщо PowerShell забороняє активацію середовища, викликайте інтерпретатор напряму: `\.venv\Scripts\python.exe -m pip install -r requirements.txt`, а далі запускайте скрипти через `\.venv\Scripts\python.exe`.

Kafka слухає `localhost:9092`. Параметри з'єднання, груп консюмерів та інтервалу датчика можна змінювати у `.env`.

## Запуск

Кожну команду виконуйте в окремому вікні термінала. Послідовність важлива: спочатку створіть топіки, потім запустіть обробник і консюмер, і лише тоді датчики.

```powershell
python create_topics.py
python alert_processor.py
python alerts_consumer.py
python sensor_producer.py
```

Для кількох незалежних датчиків запустіть `sensor_producer.py` у кількох вікнах: кожен процес отримає власний `sensor_id`. Зупинка будь-якого скрипту — `Ctrl+C`.

Обробник публікує показники з температурою вище `40°C` у `temperature_alerts_yurii_kroitor`, а вологість нижче `20%` або вище `80%` — у `humidity_alerts_yurii_kroitor`. Один показник може породити сповіщення в обох топіках.

## Зупинка Kafka

```powershell
docker compose down
```

Щоб також видалити локальні дані Kafka, зокрема повідомлення й топіки:

```powershell
docker compose down -v
```
