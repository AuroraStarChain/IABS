PYQLDB_LAYER_NAME = pyqldb-layer
LAYER_DIR = layer
PYTHON_DIR = $(LAYER_DIR)/python
VENV = .venv

# =========================
# Comandos principais
# =========================

# Cria o ambiente virtual para testes locais
venv:
	python3 -m venv $(VENV)
	. $(VENV)/bin/activate && pip install --upgrade pip

# Cria o Lambda Layer contendo pyqldb e boto3
build-layer: clean-layer
	mkdir -p $(PYTHON_DIR)
	pip install pyqldb boto3 -t $(PYTHON_DIR)
	cd $(LAYER_DIR) && zip -r ../$(PYQLDB_LAYER_NAME).zip python
	@echo "Layer empacotado: $(PYQLDB_LAYER_NAME).zip"

# Limpa arquivos do layer
clean-layer:
	rm -rf $(LAYER_DIR) $(PYQLDB_LAYER_NAME).zip

# Roda testes com pytest
test:
	pytest -v

# Executa a função via SAM no modo offline
sam-offline:
	sam build
	sam local invoke CreateDBTrackQLDBFunction --env-vars env_offline.json --event create_db_track_qldb/event.json

# Limpa tudo
clean:
	rm -rf __pycache__ .pytest_cache $(VENV) $(LAYER_DIR) $(PYQLDB_LAYER_NAME).zip trace_log_local.json
# Fim do arquivo Makefile
--- a/file:///c%3A/IABS/src/IABS.Core/step_functions%20TOOLS/Tool_traceability/Makefile
+++ b/file:///c%3A/IABS/src/IABS.Core/step_functions%20TOOLS/Tool_traceability/Makefile
PYQLDB_LAYER_NAME = pyqldb-layer	