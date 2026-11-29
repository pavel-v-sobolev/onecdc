# Ручное пересоздание окружения разработчика: удаляет .venv и uv.lock,
# затем устанавливает последние допустимые версии зависимостей. Не используется в CI.

rm -rf .venv 
rm uv.lock
#rm .python-version
uv venv --python 3.15
uv sync --python 3.15 --extra dev --editable --upgrade
