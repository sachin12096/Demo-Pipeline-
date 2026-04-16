# ---------- Configuration (override via env or make VAR=val) ----------
PACKAGE_NAME ?= insights_core
SRC_DIR      ?= $(PACKAGE_NAME)
PYTHON       ?= python3

DIST_DIR     ?= dist
WHEEL_TEMP   ?= wheel_build_temp

# Tools (installed in CI)
BLACK        ?= black
RUFF         ?= ruff
PYTEST       ?= pytest

# Sonar (placeholder; wire to your scanner of choice)
SONAR_TOKEN  ?=
SONAR_CMD    ?= echo "Run your sonar scanner here"

# ---------- Help ----------
help:
	@echo "Targets:"
	@echo "  wheel         - Build wheel into $(DIST_DIR)/"
	@echo "  lint          - Lint code (ruff) and format check (black --check)"
	@echo "  format        - Auto-format code with black"
	@echo "  test-unit     - Run unit tests with pytest"
	@echo "  run-sonar-analysis - Run sonar analysis (placeholder)"
	@echo "  clean         - Remove build artifacts"
	@echo "  clean-all     - Deep clean incl. __pycache__ and test caches"
	@echo "  info          - Print resolved variables"

# ---------- Info ----------
info:
	@echo PACKAGE_NAME=$(PACKAGE_NAME)
	@echo SRC_DIR=$(SRC_DIR)
	@echo DIST_DIR=$(DIST_DIR)

# ---------- Build ----------
wheel:
	@echo "Building wheel from $(SRC_DIR)…"
	@ls -lah
	rm -rf $(WHEEL_TEMP) $(DIST_DIR)
	mkdir -p $(WHEEL_TEMP)/$(PACKAGE_NAME)
	cp -r $(SRC_DIR)/* $(WHEEL_TEMP)/$(PACKAGE_NAME)/
	$(PYTHON) -m pip install --upgrade build wheel >/dev/null
	$(PYTHON) -m build --wheel --outdir $(DIST_DIR)
	rm -rf $(WHEEL_TEMP)
	@ls -lah $(DIST_DIR)
	@echo "Wheel build complete: $(DIST_DIR)"


# ---------- Quality ----------
lint:
	@echo "Running ruff + black code quality checks…"
	$(RUFF) $(SRC_DIR) || true
	$(BLACK) --check $(SRC_DIR) || (echo "Black suggested changes"; exit 1)

format:
	@echo "Formatting code..."
	$(BLACK) $(SRC_DIR)

test-unit:
	@echo "Running unit tests..."
	$(PYTEST) tests/ -v || (echo "Tests failed"; exit 1)

run-sonar-analysis:
ifneq ($(strip $(SONAR_TOKEN)),)
	@echo "Running sonar analysis…"
	$(SONAR_CMD)
else
	@echo "SONAR_TOKEN not set. Skipping sonar analysis."
endif

# ---------- Clean ----------
clean:
	@echo "Cleaning build artifacts..."
	rm -rf build $(DIST_DIR) *.egg-info

clean-all: clean
	find . -type d -name "__pycache__" -prune -exec rm -rf {} + 2>/dev/null || true
	rm -rf .pytest_cache .coverage .mypy_cache .tox .ruff_cache

.PHONY: help info wheel lint format test-unit run-sonar-analysis clean clean-all
