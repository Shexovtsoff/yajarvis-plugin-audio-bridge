@echo off
setlocal
chcp 65001 >nul
cd /d "%~dp0"

set "VENV_DIR=%~dp0.venv"
set "VENV_PY=%VENV_DIR%\Scripts\python.exe"

if exist "%VENV_PY%" goto check_deps

echo [YaJarvis Bridge] Ищу Python 3...
set "SYS_PY="
where py >nul 2>&1
if not errorlevel 1 (
    py -3 -c "import sys" >nul 2>&1
    if not errorlevel 1 set "SYS_PY=py -3"
)
if not defined SYS_PY (
    where python >nul 2>&1
    if not errorlevel 1 (
        python -c "import sys" >nul 2>&1
        if not errorlevel 1 set "SYS_PY=python"
    )
)
if not defined SYS_PY (
    echo [Ошибка] Python 3 не найден. Установите его с https://www.python.org/downloads/
    pause
    exit /b 1
)

echo [YaJarvis Bridge] Создаю виртуальное окружение .venv...
%SYS_PY% -m venv "%VENV_DIR%"
if errorlevel 1 (
    echo [Ошибка] Не удалось создать виртуальное окружение.
    pause
    exit /b 1
)

:check_deps
"%VENV_PY%" -c "import fastapi, uvicorn, websockets, requests, pydantic" >nul 2>&1
if not errorlevel 1 goto run_app

echo [YaJarvis Bridge] Устанавливаю зависимости веб-панели...
"%VENV_PY%" -m pip install --disable-pip-version-check -r "%~dp0requirements-web.txt"
if errorlevel 1 (
    echo [Ошибка] Не удалось установить зависимости. Проверьте интернет и попробуйте снова.
    pause
    exit /b 1
)

:run_app
echo [YaJarvis Bridge] Запускаю веб-панель...
"%VENV_PY%" "%~dp0web_client.py" %*
set "RC=%ERRORLEVEL%"
if not "%RC%"=="0" (
    echo [Ошибка] Веб-панель завершилась с кодом %RC%.
    pause
)
endlocal
exit /b %RC%
