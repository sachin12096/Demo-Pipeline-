PACKAGE_NAME := insights_core
VERSION := $(shell python3 setup.py --version)
DIST_DIR := dist
WHEEL := $(DIST_DIR)/$(PACKAGE_NAME)-$(VERSION)-py3-none-any.whl
WHEEL_TEMP_DIR=wheel_build_temp


# Python and build settings
PYTHON := python3
PIP := pip3
SRC_DIR := insights_core

# Environment configurations
# Test environment
TEST_WORKSPACE := Fabric-poc-1
TEST_LAKEHOUSE := test_lakehouse
TEST_DEST_PATH := Files/source/
TEST_AZCOPY_URL := https://onelake.blob.fabric.microsoft.com/$(TEST_WORKSPACE)/$(TEST_LAKEHOUSE).Lakehouse/$(TEST_DEST_PATH)

# Dev environment
DEV_WORKSPACE := insights360-dev
DEV_LAKEHOUSE := bronze
DEV_DEST_PATH := Files/source/
DEV_AZCOPY_URL := https://onelake.blob.fabric.microsoft.com/$(DEV_WORKSPACE)/$(DEV_LAKEHOUSE).Lakehouse/$(DEV_DEST_PATH)

# Prod environment
PROD_WORKSPACE := insights360-prod
PROD_LAKEHOUSE := bronze
PROD_DEST_PATH := Files/source/
PROD_AZCOPY_URL := https://onelake.blob.fabric.microsoft.com/$(PROD_WORKSPACE)/$(PROD_LAKEHOUSE).Lakehouse/$(PROD_DEST_PATH)


# Default target
all: wheel upload-dev

# Setup targets
setup:
	@echo "Setting up development environment..."
	$(PIP) install --upgrade pip
	$(PIP) install build twine wheel
	$(PIP) install -e .

setup-test: setup
	@echo "Setting up test environment dependencies..."
	$(PIP) install -r requirements.txt

setup-dev: setup-test
	@echo "Setting up development environment dependencies..."
	$(PIP) install -r requirements.txt

setup-prod: setup
	@echo "Setting up production environment dependencies..."
	$(PIP) install -r requirements.txt

# Wheel building target


wheel:
	@echo "Building wheel from $(SRC_DIR) directory..."
	@echo "Preparing temp structure..."
	rm -rf $(WHEEL_TEMP_DIR) $(DIST_DIR)
	mkdir -p $(WHEEL_TEMP_DIR)/$(PACKAGE_NAME)
	cp -r $(SRC_DIR)/* $(WHEEL_TEMP_DIR)/$(PACKAGE_NAME)/
	@echo "Building wheel..."
	$(PYTHON) -m build --wheel --outdir $(DIST_DIR)
	@echo "Cleaning up temp structure..."
	rm -rf $(WHEEL_TEMP_DIR)
	@echo "Wheel build complete: $(DIST_DIR)"

wheel-clean: clean wheel

# Environment-specific upload targets
upload-test: $(WHEEL)
	@echo "Uploading $(WHEEL) to TEST Fabric Lakehouse..."
	@echo "Target: $(TEST_AZCOPY_URL)"
	azcopy copy "$(WHEEL)" "$(TEST_AZCOPY_URL)" --trusted-microsoft-suffixes onelake.blob.fabric.microsoft.com

upload-dev: $(WHEEL)
	@echo "Uploading $(WHEEL) to DEV Fabric Lakehouse..."
	@echo "Target: $(DEV_AZCOPY_URL)"
	azcopy copy "$(WHEEL)" "$(DEV_AZCOPY_URL)" --trusted-microsoft-suffixes onelake.blob.fabric.microsoft.com

upload-prod: $(WHEEL)
	@echo "Uploading $(WHEEL) to PROD Fabric Lakehouse..."
	@echo "Target: $(PROD_AZCOPY_URL)"
	@echo "WARNING: Deploying to PRODUCTION environment!"
	azcopy copy "$(WHEEL)" "$(PROD_AZCOPY_URL)" --trusted-microsoft-suffixes onelake.blob.fabric.microsoft.com;

# Environment-specific targets
test: wheel upload-test
	@echo "Deployed to TEST environment successfully!"

dev: wheel upload-dev
	@echo "Deployed to DEV environment successfully!"

prod: wheel upload-prod
	@echo "Deployed to PROD environment successfully!"

# Deploy targets with setup
deploy-test: setup wheel upload-test
	@echo "Setup and deployed to TEST environment!"

deploy-dev: setup-dev wheel upload-dev
	@echo "Setup and deployed to DEV environment!"

deploy-prod: setup-prod wheel upload-prod
	@echo "Setup and deployed to PROD environment!"

# Testing and quality targets
lint:
	@echo "Running code quality checks..."
	black --check $(SRC_DIR)

format:
	@echo "Formatting code..."
	black $(SRC_DIR)

test-unit:
	@echo "Running unit tests..."
	pytest tests/ -v --cov=$(SRC_DIR)

run-sonar-analysis:
	pysonar --sonar-token=64d11253fe31e6d0aba8c17a7611df8ba0dcf2ac --sonar-project-key=particle41_conexiant-insights360-source --sonar-organization=particle41

# Utility targets
clean:
	@echo "Cleaning build artifacts..."
	rm -rf build $(DIST_DIR) *.egg-info

clean-cache:
	@echo "Cleaning Python cache files..."
	find . -type d -name "__pycache__" -exec rm -rf {} + 2>/dev/null || true
	find . -type f -name "*.pyc" -delete
	find . -type f -name "*.pyo" -delete

clean-local:
	@echo "Cleaning local directories..."
	rm -rf metastore_db
	rm -rf bronze
	rm -rf spark-warehouse
	rm -rf derby.log
	rm -rf artifacts
	rm -rf .sonar

clean-all: clean clean-cache clean-local
	@echo "Deep cleaning..."
	rm -rf .pytest_cache .coverage .mypy_cache .tox

info:
	@echo "Package: $(PACKAGE_NAME)"
	@echo "Version: $(VERSION)"
	@echo "Wheel: $(WHEEL)"
	@echo ""
	@echo "Environment URLs:"
	@echo "  TEST: $(TEST_AZCOPY_URL)"
	@echo "  DEV:  $(DEV_AZCOPY_URL)"
	@echo "  PROD: $(PROD_AZCOPY_URL)"

help:
	@echo "Available targets:"
	@echo ""
	@echo "Setup targets:"
	@echo "  setup          - Basic setup for any environment"
	@echo "  setup-test     - Setup with testing dependencies"
	@echo "  setup-dev      - Setup with development dependencies"
	@echo "  setup-prod     - Setup for production (minimal deps)"
	@echo ""
	@echo "Build targets:"
	@echo "  wheel          - Build wheel from src directory"
	@echo "  wheel-clean    - Clean and build wheel"
	@echo ""
	@echo "Environment targets:"
	@echo "  test           - Build and deploy to TEST"
	@echo "  dev            - Build and deploy to DEV"
	@echo "  prod           - Build and deploy to PROD (with confirmation)"
	@echo ""
	@echo "Deploy targets (with setup):"
	@echo "  deploy-test    - Setup and deploy to TEST"
	@echo "  deploy-dev     - Setup and deploy to DEV"
	@echo "  deploy-prod    - Setup and deploy to PROD"
	@echo ""
	@echo "Quality targets:"
	@echo "  lint           - Run code quality checks"
	@echo "  format         - Format code with black"
	@echo "  test-unit      - Run unit tests"
	@echo ""
	@echo "Utility targets:"
	@echo "  clean          - Clean build artifacts"
	@echo "  clean-all      - Deep clean including cache"
	@echo "  info           - Show package and environment info"
	@echo "  help           - Show this help message"

.PHONY: all setup setup-test setup-dev setup-prod wheel wheel-clean \
        upload-test upload-dev upload-prod test dev prod \
        deploy-test deploy-dev deploy-prod lint format test-unit \
        clean clean-all info help