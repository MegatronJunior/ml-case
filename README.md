# Диагностика причин деградации качества сетевых соединений методами машинного обучения на основе активных сетевых измерений

## Воспроизведение

Блокнот запускается без стенда и использует готовые CSV из `data/`. Используйте Python 3.13.5 и выполняйте команды из корня проекта.

    python -m venv .venv

Активируйте окружение:

- Windows PowerShell – `.\.venv\Scripts\Activate.ps1`
- Linux и macOS – `source .venv/bin/activate`

Установите зависимости и выполните блокнот с чистого ядра:

    python -m pip install -r requirements.txt
    python -m nbconvert --to notebook --execute --inplace --ExecutePreprocessor.timeout=1200 research.ipynb

Команда сохраняет выводы в блокноте и обновляет таблицы в `results/`. Чтобы работать в интерфейсе, запустите `python -m jupyter lab`, откройте `research.ipynb` и выберите **Restart Kernel and Run All Cells**.

## Навигация по проекту

- [research.ipynb](research.ipynb) – постановка задачи, эксперименты, графики и выводы.
- [solution.py](solution.py) – функции предобработки, построения признаков и оценки.
- [data/](data/) – исходные CSV, метаданные и журнал попыток внешней кампании.
- [stand/](stand/README.md) – код стенда, которым собирали данные, и инструкция по запуску.
- [AGENTS.md](AGENTS.md) – промпты, использованные при создании стенда.
- [results/](results/) – оценки моделей, матрицы ошибок и проверка воспроизводимости.
- [requirements.txt](requirements.txt) – закреплённые версии зависимостей.
