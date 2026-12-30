@echo off
cd /d "%~dp0"
if not exist .env (copy env.example .env & notepad .env)
if not exist venv py -3.12 -m venv venv
if not exist venv\Scripts\activate.bat (echo Install Python 3.12 first & pause & exit /b)
call venv\Scripts\activate
pip install -q -r requirements.txt
if not exist token.json python auth.py
python bot.py
pause
