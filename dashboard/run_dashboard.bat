@echo off
rem Lance le dashboard depuis n'importe quel dossier (Windows).
cd /d "%~dp0.."
if exist ".venv\Scripts\activate.bat" call ".venv\Scripts\activate.bat"
python -m streamlit run dashboard\app.py %*
