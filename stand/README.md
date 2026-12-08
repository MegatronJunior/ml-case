# Стенд активных сетевых измерений

На этом стенде собирали данные для [исследования](../research.ipynb). Клиент отправляет HTTP-запросы через лабораторный Xray. Сервер применяет TBF и NetEm, управляет сценариями и сохраняет сведения для проверки воздействий.

| Файл или папка | Назначение |
|---|---|
| [client/collect.py](client/collect.py) и [client/measure.py](client/measure.py) | Планирование опытов, HTTP-измерения и расчёт 29 признаков |
| [server/](server/) | Управление стендом, сетевые воздействия и HTTP-служба |
| [ops/campaign.json](ops/campaign.json) | Порядок сессий основного сбора и значения seed |
| [external-v2/configs/](external-v2/configs/) | Настройки групп A, B-weak и B-strong |
| [export-v2/export_dataset.py](export-v2/export_dataset.py) | Выгрузка исходных журналов в CSV основного набора |
| [METHODOLOGY_V2.md](METHODOLOGY_V2.md) | Правила подтверждения воздействий, на которых основана разметка |

## Проверка без сбора данных

Выполните команды из папки `stand/`. Первая сохраняет план из четырёх опытов, по одному на класс. Вторая запускает локальные тесты разметки, расчёта признаков и восстановления сбора. Тест Xray на loopback запускается при заданной переменной `NETLAB_XRAY`.

    python3 -B -m client.collect --plan-only --methodology-version 2 --reserve --session demo --split pilot --per-class 1 --seed 42
    python3 -B -m unittest discover -s tests

## Запуск отдельного лабораторного стенда

Серверу нужны Linux с systemd, Docker, Python 3.11+, iproute2 с TBF и NetEm, util-linux, ethtool, OpenSSL и OpenSSH. В клиентской среде нужны Python 3.11+, curl с SOCKS5, OpenSSH и Xray. Версии контейнеров указаны в [Dockerfile](server/Dockerfile).

На отдельном лабораторном VPS разместите содержимое `stand/` в `/opt/ml-netlab`. В примере `lab.example.org` обозначает адрес вашего лабораторного сервера.

    cd /opt/ml-netlab
    sudo bash server/check.sh 18443
    sudo python3 -B server/lab.py deploy --host lab.example.org --port 18443 --subnet 172.30.254.0/28 --budget-gb 300
    sudo python3 -B server/lab.py status

Контроллер формирует клиентский профиль `.lab/client.json` для этого развёртывания. Перенесите его на клиент по защищённому каналу и настройте SSH-доступ к `server/lab.py rpc`. Из папки `stand/` на клиенте выполните первый запуск для плана `demo`.

    python3 -B -m client.collect --session demo --resume --ssh-host lab@lab.example.org --client-config /path/to/client.json

Для основного сбора создайте планы отдельных сессий. Сборщик сохраняет результаты в `stand/data/`. Для внешних сценариев параметры выбираются через `--ranges` и `--method`. Перед основным сбором сборщик проверяет пилотную сессию, указанную в `--pilot`.

Для повторного экспорта нужны журналы семи сессий из `stand/data/method-v2/`. Для повторного построения исторического внешнего плана нужен также архив `export-v2.zip`, контрольную сумму которого планировщик сохраняет вместе с планом. Эти файлы хранятся отдельно. Блокнот работает с готовыми CSV из [папки data](../data/).
