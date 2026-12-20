# Hotel Booking Analytics

## Структура проекта

```text
HW3_BD_hotel_analytics/
├── dags/
│   └── hotel_booking_dag.py
├── scripts/
│   ├── read_data.py
│   ├── prepare_data.py
│   ├── enrich_data.py
│   ├── 1_booking_duration.py
│   ├── 2_cancellation.py
│   ├── 3_lead_time.py
│   ├── 4_revenue.py
│   ├── 5_important_guest.py
│   └── 6_occupancy.py
├── data/
├── output/
├── logs/
├── plugins/
├── config/
└── docker-compose.yml
```
## Этапы обработки данных

1. **Подготовка данных:** загрузка и объединение исходных CSV-файлов.
2. **Обогащение данных:** расчёт дат заезда и выезда, количества гостей, выручки и дополнительных признаков.
3. **Аналитика:** выполнение шести аналитических блоков:
4. **Проверка результатов:** проверка наличия выходных файлов.
5. **Завершение:** контроль успешного выполнения всех задач DAG.

Файл с DAG `hotel_booking_dag`лежит в папке dags.

## Результаты

Результаты обработки и аналитики сохраняются в формате Parquet в директории `output/`.
В Airflow картинка с Airflow после успешного запуска Дага
