#!/usr/bin/env bash
# Lance le dashboard depuis n'importe quel dossier (Linux / macOS).
cd "$(dirname "$0")/.." || exit 1
if [ -d ".venv" ]; then source .venv/bin/activate; fi
python -m streamlit run dashboard/app.py "$@"
