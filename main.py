#!/usr/bin/env python3

import os
import shutil
import re
from datetime import datetime, timedelta

# === Настройки ===
WATCH_CONFIG = {
    "/opt/dotnet/logs/kafka_uni_service/": "kafka_uni_service",
    "/opt/dotnet/logs/loader_3_0_state_sdc/": "loader_3_0_state_sdc",
    "/opt/dotnet/logs/loader_uni_format_uf22/": "loader_uni_format_uf22",
    "/opt/dotnet/logs/loader_uni_format_uf30/": "loader_uni_format_uf30",
     # Добавляй нужные пути и метки
}

GLOBAL_LOG_FILE = "/var/log/all_loader.log"
KNOWN_FILES_DB = "/opt/sh/all_loader.db"

# === Удаление и обработка ===
DELETE_OLDER_THAN_DAYS = 7        # 0 = не удалять старые файлы
DELETE_AFTER_PROCESSING = True    # True = удалять файлы после обработки

# === Ротация лога (в стиле logrotate) ===
MAX_LOG_SIZE_MB = 200              # Максимальный размер текущего лога в МБ
LOG_ROTATION_COUNT = 10            # Сколько ротаций хранить

# === Пояснение ===
# DELETE_OLDER_THAN_DAYS:
#   Удаляет файлы старше указанного количества дней (0 = не удалять)
# DELETE_AFTER_PROCESSING:
#   Удаляет файл после успешной обработки
# Ротация:
#   all_combined.log → .log.1 → .log.2 ... при превышении MAX_LOG_SIZE_MB


def rotate_logs_if_needed():
    """Ротация логов по размеру"""
    if not os.path.isfile(GLOBAL_LOG_FILE):
        return

    size_mb = os.path.getsize(GLOBAL_LOG_FILE) / (1024 * 1024)
    if size_mb < MAX_LOG_SIZE_MB:
        return

    # Удаляем самый старый файл
    oldest = f"{GLOBAL_LOG_FILE}.{LOG_ROTATION_COUNT}"
    if os.path.exists(oldest):
        os.remove(oldest)

    # Сдвигаем предыдущие
    for i in range(LOG_ROTATION_COUNT - 1, 0, -1):
        src = f"{GLOBAL_LOG_FILE}.{i}"
        dst = f"{GLOBAL_LOG_FILE}.{i + 1}"
        if os.path.exists(src):
            os.rename(src, dst)

    # Архивируем текущий
    os.rename(GLOBAL_LOG_FILE, f"{GLOBAL_LOG_FILE}.1")
    open(GLOBAL_LOG_FILE, 'w').close()


def get_label_for_path(watch_dir, custom_label):
    """Получить метку (автоматическую или заданную вручную)"""
    if custom_label is not None:
        return custom_label
    return os.path.basename(os.path.normpath(watch_dir))


def add_label_to_line(line, label):
    """
    Добавить метку в строку после даты/времени (если совпадает формат)
    Или в начало строки, если формат не найден
    """
    pattern = r'^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{3} [+\-]\d{2}:\d{2})(.*)$'
    match = re.match(pattern, line)
    if match:
        datetime_part = match.group(1)
        rest = match.group(2).lstrip()
        return f"{datetime_part} [{label}] {rest}"
    else:
        return f"[{label}] {line}" if label else line


def main():
    os.makedirs(os.path.dirname(GLOBAL_LOG_FILE), exist_ok=True)
    os.makedirs(os.path.dirname(KNOWN_FILES_DB), exist_ok=True)
    open(GLOBAL_LOG_FILE, 'a').close()
    open(KNOWN_FILES_DB, 'a').close()

    # Загружаем обработанные файлы
    with open(KNOWN_FILES_DB, 'r') as db:
        known_files = set(line.strip() for line in db if line.strip())

    now = datetime.now()
    rotate_logs_if_needed()

    for watch_dir, custom_label in WATCH_CONFIG.items():
        if not os.path.isdir(watch_dir):
            continue

        label = get_label_for_path(watch_dir, custom_label)

        for filename in os.listdir(watch_dir):
            filepath = os.path.join(watch_dir, filename)
            if not os.path.isfile(filepath):
                continue

            # Удаление по дате
            if DELETE_OLDER_THAN_DAYS > 0:
                file_mtime = datetime.fromtimestamp(os.path.getmtime(filepath))
                if now - file_mtime > timedelta(days=DELETE_OLDER_THAN_DAYS):
                    os.remove(filepath)
                    continue

            # Уже обработан
            if filepath in known_files:
                continue


            # Обработка
            try:
                with open(filepath, 'r') as src, open(GLOBAL_LOG_FILE, 'a') as dst:
                    for line in src:
                        line = line.rstrip('\n')
                        labeled_line = add_label_to_line(line, label)
                        dst.write(labeled_line + '\n')
            except Exception as e:
                print(f"Ошибка при обработке {filepath}: {e}")
                continue


            # Добавляем в базу
            known_files.add(filepath)
            with open(KNOWN_FILES_DB, 'a') as db:
                db.write(filepath + '\n')

            # Удаляем после обработки
            if DELETE_AFTER_PROCESSING:
                try:
                    os.remove(filepath)
                except Exception as e:
                    print(f"Ошибка при удалении {filepath}: {e}")


if __name__ == "__main__":
    main()
